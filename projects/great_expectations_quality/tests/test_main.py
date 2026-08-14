"""Tests for Great Expectations safeguards around the Spark pipeline."""

from __future__ import annotations

import csv
import datetime as dt
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

import great_expectations_quality.main as quality


def make_trip(
    ride_number: int,
    start: dt.datetime,
    end: dt.datetime,
) -> tuple[object, ...]:
    """Build one row matching the raw Spark schema."""

    return (
        f"RIDE{ride_number:05d}",
        "classic_bike",
        start.strftime("%Y-%m-%d %H:%M:%S"),
        end.strftime("%Y-%m-%d %H:%M:%S"),
        "Start",
        "S1",
        "End",
        "E1",
        41.9,
        -87.7,
        41.91,
        -87.69,
        "member",
    )


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Provide one local Spark session for all GX tests."""

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("DivvyDataQualityTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def good_trips(spark: SparkSession):
    """Create a small conforming enriched DataFrame."""

    base = dt.datetime(2023, 6, 1, 8)
    rows = [
        make_trip(
            index,
            base + dt.timedelta(days=index % 5),
            base + dt.timedelta(days=index % 5, minutes=15),
        )
        for index in range(1, 21)
    ]
    return quality.add_duration_quality_columns(
        spark.createDataFrame(rows, quality.SOURCE_SCHEMA)
    ).cache()


@pytest.fixture(scope="module")
def bad_trips(spark: SparkSession):
    """Create 200 valid rows and two 2099 duration anomalies."""

    base = dt.datetime(2023, 6, 1, 8)
    rows = [
        make_trip(
            index,
            base + dt.timedelta(minutes=index),
            base + dt.timedelta(minutes=index + 20),
        )
        for index in range(1, 201)
    ]
    rows.extend(
        [
            make_trip(
                201,
                dt.datetime(2023, 6, 8, 18, 36, 20),
                dt.datetime(2099, 6, 8, 18, 41, 23),
            ),
            make_trip(
                202,
                dt.datetime(2023, 6, 25, 1, 15, 27),
                dt.datetime(2099, 6, 25, 1, 18, 6),
            ),
        ]
    )
    return quality.add_duration_quality_columns(
        spark.createDataFrame(rows, quality.SOURCE_SCHEMA)
    ).cache()


@pytest.fixture(scope="module")
def good_report(good_trips) -> quality.QualityReport:
    return quality.validate_trip_quality(good_trips)


@pytest.fixture(scope="module")
def bad_report(bad_trips) -> quality.QualityReport:
    return quality.validate_trip_quality(bad_trips)


def write_trip_csv(path: Path, rows: list[tuple[object, ...]]) -> None:
    """Write an exact source-schema CSV fixture."""

    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(quality.SOURCE_COLUMNS)
        writer.writerows(rows)


def test_discover_csv_requires_exactly_one_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="found 0"):
        quality.discover_csv(tmp_path)
    (tmp_path / "one.csv").write_text("a\n1\n", encoding="utf-8")
    (tmp_path / "two.csv").write_text("a\n2\n", encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="found 2"):
        quality.discover_csv(tmp_path)


def test_read_trip_data_rejects_wrong_header(
    spark: SparkSession, tmp_path: Path
) -> None:
    invalid = tmp_path / "invalid.csv"
    invalid.write_text("ride_id,wrong\nR1,value\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Unexpected CSV header"):
        quality.read_trip_data(spark, invalid)


def test_duration_columns_are_typed_and_correct(good_trips) -> None:
    row = good_trips.first()
    assert row.duration_seconds == 900
    assert isinstance(row.started_at, dt.datetime)
    assert isinstance(row.start_date, dt.date)
    assert tuple(good_trips.columns) == quality.QUALITY_COLUMNS


def test_expectation_suite_contains_duration_and_same_day_rules() -> None:
    expectations = quality.build_expectations()
    expectation_names = {
        expectation.__class__.__name__
        for expectation in expectations
    }
    assert len(expectations) == 9
    assert "ExpectColumnValuesToBeBetween" in expectation_names
    assert "ExpectColumnPairValuesToBeEqual" in expectation_names
    assert "ExpectColumnPairValuesAToBeGreaterThanB" in expectation_names


def test_conforming_data_passes_all_gx_expectations(
    good_report: quality.QualityReport,
) -> None:
    assert good_report.success
    assert good_report.evaluated_expectations == 9
    assert good_report.failures == ()


def test_2099_anomalies_fail_the_duration_expectation(
    bad_report: quality.QualityReport,
) -> None:
    assert not bad_report.success
    assert len(bad_report.failures) == 1
    failure = bad_report.failures[0]
    assert "column_values_to_be_between" in failure.expectation_type
    assert failure.unexpected_count == 2


def test_invalid_duration_details_are_bounded_and_actionable(
    bad_trips,
) -> None:
    invalid = quality.find_invalid_duration_rides(bad_trips, limit=1)
    assert len(invalid) == 1
    assert invalid[0].ride_id in {"RIDE00201", "RIDE00202"}
    assert invalid[0].ended_at.startswith("2099-")
    assert invalid[0].duration_seconds > 2_000_000_000


def test_enforcement_raises_data_quality_error(
    bad_trips,
    bad_report: quality.QualityReport,
) -> None:
    with pytest.raises(quality.DataQualityError) as exc_info:
        quality.enforce_trip_quality(bad_trips, bad_report)
    assert len(exc_info.value.invalid_rides) == 2
    assert exc_info.value.report is bad_report


def test_daily_analytics_include_total_maximum_and_count(
    good_trips,
) -> None:
    daily = quality.calculate_daily_durations(good_trips)
    assert {
        "date",
        "total_duration_seconds",
        "maximum_duration_seconds",
        "ride_count",
    } == set(daily.columns)
    assert daily.agg({"ride_count": "sum"}).first()[0] == 20


def test_pipeline_does_not_publish_when_quality_fails(
    spark: SparkSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    csv_path = tmp_path / "bad.csv"
    base = dt.datetime(2023, 6, 1, 8)
    write_trip_csv(
        csv_path,
        [make_trip(1, base, dt.datetime(2099, 6, 1, 8))],
    )
    output = tmp_path / "output.parquet"
    report = quality.QualityReport(
        success=False,
        evaluated_expectations=1,
        failures=(
            quality.ExpectationFailure(
                "expect_column_values_to_be_between", 1, 100.0
            ),
        ),
        validation_result=None,
    )
    monkeypatch.setattr(
        quality, "validate_trip_quality", lambda _: report
    )

    with pytest.raises(quality.DataQualityError):
        quality.run_pipeline(spark, csv_path, output)
    assert not output.exists()


def test_pipeline_publishes_only_after_quality_passes(
    spark: SparkSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    csv_path = tmp_path / "good.csv"
    base = dt.datetime(2023, 6, 1, 8)
    write_trip_csv(
        csv_path,
        [make_trip(1, base, base + dt.timedelta(minutes=10))],
    )
    output = tmp_path / "output.parquet"
    report = quality.QualityReport(
        success=True,
        evaluated_expectations=9,
        failures=(),
        validation_result=None,
    )
    monkeypatch.setattr(
        quality, "validate_trip_quality", lambda _: report
    )

    actual_report, _ = quality.run_pipeline(
        spark, csv_path, output
    )
    assert actual_report is report
    assert output.exists()
    assert spark.read.parquet(str(output)).count() == 1


def test_cli_converts_quality_error_to_nonzero_alert(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "rides.csv").write_text(
        ",".join(quality.SOURCE_COLUMNS) + "\n", encoding="utf-8"
    )

    class FakeSpark:
        def stop(self) -> None:
            pass

    report = quality.QualityReport(
        success=False,
        evaluated_expectations=9,
        failures=(
            quality.ExpectationFailure(
                "expect_column_values_to_be_between", 2, 0.2
            ),
        ),
        validation_result=None,
    )
    error = quality.DataQualityError(
        report,
        [
            quality.InvalidRide(
                "BAD", "2023-01-01", "2099-01-01", 2_000_000_000
            )
        ],
    )
    monkeypatch.setattr(
        quality, "create_spark_session", lambda **_: FakeSpark()
    )
    monkeypatch.setattr(
        quality,
        "run_pipeline",
        lambda *_: (_ for _ in ()).throw(error),
    )

    assert quality.cli(["--data-dir", str(tmp_path)]) == 1
    alert = capsys.readouterr().err
    assert "DATA QUALITY FAILURE" in alert
    assert "publication was blocked" in alert
    assert "ride_id=BAD" in alert


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
