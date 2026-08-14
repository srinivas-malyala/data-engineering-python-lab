"""Unit and local integration tests for the Divvy PySpark reports."""

from __future__ import annotations

import csv
import sys
import zipfile
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

import pyspark_aggregations.main as reports


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Provide one small local Spark session for the test suite."""

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("DivvyTripReportsTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def source_row(
    trip_id: str,
    start_time: str,
    duration: str | None,
    station_id: str,
    station_name: str,
    gender: str | None = None,
    birth_year: str | None = None,
    end_time: str | None = None,
) -> tuple[str | None, ...]:
    """Build a row matching the normalized source-string schema."""

    return (
        trip_id,
        start_time,
        end_time or start_time,
        "bike",
        duration,
        station_id,
        station_name,
        "999",
        "Destination",
        "Subscriber",
        gender,
        birth_year,
    )


@pytest.fixture()
def trips(spark: SparkSession):
    """Create a compact DataFrame that exercises all report dimensions."""

    rows = [
        source_row("1", "2020-01-01 08:00:00", "100", "1", "Alpha", "Male", "1980"),
        source_row("2", "2020-01-01 09:00:00", "200", "1", "Alpha", "Female", "1990"),
        source_row("3", "2020-01-02 08:00:00", "300", "2", "Beta", "Male", "1980"),
        source_row("4", "2020-02-01 08:00:00", "400", "3", "Gamma", "Female", "1990"),
        source_row("5", "2020-02-07 08:00:00", "500", "1", "Alpha", "Male", "1980"),
        source_row("6", "2020-02-07 09:00:00", "600", "1", "Alpha", "Female", "1990"),
        source_row("7", "2020-02-07 10:00:00", "700", "2", "Beta", "Male", "1980"),
        source_row("8", "2020-02-20 08:00:00", "800", "3", "Gamma", "Female", "1990"),
    ]
    raw = spark.createDataFrame(rows, reports.SOURCE_SCHEMA)
    return reports.normalize_trips(raw)


def write_zip(path: Path, member_name: str, contents: str) -> None:
    """Create a ZIP fixture while keeping all test inputs in memory."""

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member_name, contents)
        archive.writestr("__MACOSX/._ignored.csv", "metadata")


def test_discover_zip_archives_requires_an_archive(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="No ZIP files"):
        reports.discover_zip_archives(tmp_path)


def test_read_zipped_trip_csvs_supports_both_divvy_schemas(
    spark: SparkSession, tmp_path: Path
) -> None:
    old_archive = tmp_path / "old.zip"
    new_archive = tmp_path / "new.zip"
    write_zip(
        old_archive,
        "old.csv",
        "trip_id,start_time,end_time,bikeid,tripduration,"
        "from_station_id,from_station_name,to_station_id,to_station_name,"
        "usertype,gender,birthyear\n"
        "1,2019-10-01 00:00:00,2019-10-01 00:01:00,10,60,"
        "1,Alpha,2,Beta,Subscriber,Male,1980\n",
    )
    write_zip(
        new_archive,
        "new.csv",
        "ride_id,rideable_type,started_at,ended_at,start_station_name,"
        "start_station_id,end_station_name,end_station_id,member_casual\n"
        "R2,docked_bike,2020-01-01 00:00:00,2020-01-01 00:02:00,"
        "Gamma,3,Delta,4,member\n",
    )

    loaded = reports.read_zipped_trip_csvs(spark, tmp_path)
    rows = {row.trip_id: row for row in loaded.collect()}

    assert rows["1"].trip_duration_seconds == 60
    assert rows["1"].gender == "Male"
    assert rows["R2"].trip_duration_seconds == 120
    assert rows["R2"].gender is None
    assert old_archive.exists() and new_archive.exists()
    assert list(tmp_path.glob("*.csv")) == []


def test_average_trip_duration_per_day(trips) -> None:
    rows = reports.average_trip_duration_per_day(trips).collect()
    assert str(rows[0].trip_date) == "2020-01-01"
    assert rows[0].average_trip_duration_seconds == 150


def test_trips_per_day(trips) -> None:
    counts = {
        str(row.trip_date): row.trip_count
        for row in reports.trips_per_day(trips).collect()
    }
    assert counts["2020-01-01"] == 2
    assert counts["2020-02-07"] == 3


def test_most_popular_start_station_per_month(trips) -> None:
    rows = reports.most_popular_start_station_per_month(trips).collect()
    by_month = {row.month: row for row in rows}
    assert by_month["2020-01"].from_station_name == "Alpha"
    assert by_month["2020-02"].from_station_name == "Alpha"


def test_top_three_stations_uses_dataset_final_fourteen_days(trips) -> None:
    rows = reports.top_3_start_stations_last_two_weeks(trips).collect()
    dates = {str(row.trip_date) for row in rows}
    assert dates == {"2020-02-07", "2020-02-20"}
    february_seventh = [row for row in rows if str(row.trip_date) == "2020-02-07"]
    assert [(row.rank, row.from_station_name) for row in february_seventh] == [
        (1, "Alpha"),
        (2, "Beta"),
    ]


def test_gender_report_ranks_longer_average_first(trips) -> None:
    rows = reports.average_trip_duration_by_gender(trips).collect()
    assert rows[0].gender == "Female"
    assert rows[0].duration_rank == 1
    assert rows[1].gender == "Male"


def test_age_report_has_longest_and_shortest_rankings(trips) -> None:
    rows = reports.trip_duration_by_age_extremes(trips, limit=1).collect()
    by_category = {row.category: row for row in rows}
    assert by_category["longest"].age == 30
    assert by_category["shortest"].age == 40
    assert all(row.rank == 1 for row in rows)


def test_age_report_rejects_invalid_limit(trips) -> None:
    with pytest.raises(ValueError, match="at least 1"):
        reports.trip_duration_by_age_extremes(trips, limit=0)


def test_build_reports_returns_all_requested_outputs(trips) -> None:
    assert set(reports.build_reports(trips)) == set(reports.REPORT_FILENAMES)


def test_write_csv_report_creates_one_header_bearing_file(
    trips, tmp_path: Path
) -> None:
    destination = tmp_path / "reports" / "daily.csv"
    destination.mkdir(parents=True)
    result = reports.write_csv_report(reports.trips_per_day(trips), destination)

    assert result == destination.resolve()
    with destination.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0] == {"trip_date": "2020-01-01", "trip_count": "2"}
    assert not list(destination.parent.glob("*.spark-output"))


def test_cli_help_does_not_start_spark(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        reports.build_parser().parse_args(["--help"])
    assert exc_info.value.code == 0
    assert "Create Divvy trip reports" in capsys.readouterr().out


def test_cli_returns_nonzero_for_missing_data(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys
) -> None:
    class FakeSpark:
        def stop(self) -> None:
            pass

    monkeypatch.setattr(reports, "create_spark_session", lambda **_: FakeSpark())
    status = reports.cli(
        ["--data-dir", str(tmp_path), "--reports-dir", str(tmp_path / "reports")]
    )
    assert status == 1
    assert "No ZIP files" in capsys.readouterr().err


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
