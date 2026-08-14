"""Tests for the lazy Polars Divvy analytics."""

from __future__ import annotations

import csv
import datetime as dt
import sys
from pathlib import Path

import polars as pl
import pytest

import polars_analytics.main as trip_analytics


def make_ride(
    ride_number: int,
    started_at: dt.datetime,
) -> dict[str, object]:
    """Build one complete source-schema ride."""

    return {
        "ride_id": f"RIDE{ride_number:05d}",
        "rideable_type": "classic_bike",
        "started_at": started_at.strftime("%Y-%m-%d %H:%M:%S"),
        "ended_at": (
            started_at + dt.timedelta(minutes=15)
        ).strftime("%Y-%m-%d %H:%M:%S"),
        "start_station_name": "Start",
        "start_station_id": "S1",
        "end_station_name": "End",
        "end_station_id": "E1",
        "start_lat": 41.9,
        "start_lng": -87.7,
        "end_lat": 41.91,
        "end_lng": -87.69,
        "member_casual": "member",
    }


def write_trip_csv(path: Path, rows: list[dict[str, object]]) -> None:
    """Write an exact-schema CSV fixture."""

    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=trip_analytics.EXPECTED_COLUMNS
        )
        writer.writeheader()
        writer.writerows(rows)


@pytest.fixture()
def source_rows() -> list[dict[str, object]]:
    """Create two complete Monday-start weeks with totals of 7 and 14."""

    rows: list[dict[str, object]] = []
    ride_number = 0
    first_monday = dt.datetime(2023, 6, 5, 8)
    for day_offset in range(14):
        rides_that_day = 1 if day_offset < 7 else 2
        for ride_offset in range(rides_that_day):
            ride_number += 1
            rows.append(
                make_ride(
                    ride_number,
                    first_monday
                    + dt.timedelta(
                        days=day_offset, hours=ride_offset
                    ),
                )
            )
    return rows


@pytest.fixture()
def csv_path(
    tmp_path: Path, source_rows: list[dict[str, object]]
) -> Path:
    path = tmp_path / "202306-divvy-tripdata.csv"
    write_trip_csv(path, source_rows)
    return path


@pytest.fixture()
def typed_trips(csv_path: Path) -> pl.LazyFrame:
    return trip_analytics.cast_trip_types(
        trip_analytics.scan_trip_csv(csv_path)
    )


def test_discover_csv_requires_exactly_one_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="found 0"):
        trip_analytics.discover_csv(tmp_path)
    (tmp_path / "one.csv").write_text("a\n1\n", encoding="utf-8")
    (tmp_path / "two.csv").write_text("a\n2\n", encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="found 2"):
        trip_analytics.discover_csv(tmp_path)


def test_scan_trip_csv_returns_lazy_csv_plan(csv_path: Path) -> None:
    trips = trip_analytics.scan_trip_csv(csv_path)
    assert isinstance(trips, pl.LazyFrame)
    assert "Csv SCAN" in trips.explain()


def test_cast_trip_types_uses_semantic_dtypes(
    typed_trips: pl.LazyFrame,
) -> None:
    schema = typed_trips.collect_schema()
    assert schema["ride_id"] == pl.String
    assert schema["rideable_type"] == pl.Categorical
    assert schema["started_at"] == pl.Datetime("us")
    assert schema["ended_at"] == pl.Datetime("us")
    assert schema["start_lat"] == pl.Float64
    assert schema["member_casual"] == pl.Categorical


def test_count_rides_per_day(typed_trips: pl.LazyFrame) -> None:
    daily = trip_analytics.count_rides_per_day(
        typed_trips
    ).collect()
    assert daily.height == 14
    assert daily["ride_count"].to_list()[:7] == [1] * 7
    assert daily["ride_count"].to_list()[7:] == [2] * 7
    assert daily.schema["trip_date"] == pl.Date


def test_weekly_counts_use_monday_calendar_boundaries(
    typed_trips: pl.LazyFrame,
) -> None:
    daily = trip_analytics.count_rides_per_day(typed_trips)
    weekly = trip_analytics.count_rides_per_week(daily).collect()
    assert weekly.to_dicts() == [
        {
            "week_start": dt.date(2023, 6, 5),
            "weekly_ride_count": 7,
        },
        {
            "week_start": dt.date(2023, 6, 12),
            "weekly_ride_count": 14,
        },
    ]


def test_weekly_average_maximum_and_minimum(
    typed_trips: pl.LazyFrame,
) -> None:
    weekly = trip_analytics.count_rides_per_week(
        trip_analytics.count_rides_per_day(typed_trips)
    )
    statistics = trip_analytics.summarize_weekly_rides(
        weekly
    ).collect().row(0, named=True)
    assert statistics == {
        "average_rides_per_week": 10.5,
        "maximum_rides_per_week": 14,
        "minimum_rides_per_week": 7,
    }


def test_same_day_last_week_returns_signed_difference(
    typed_trips: pl.LazyFrame,
) -> None:
    comparison = trip_analytics.compare_with_same_day_last_week(
        trip_analytics.count_rides_per_day(typed_trips)
    ).collect()
    first_week = comparison.filter(
        pl.col("trip_date") == dt.date(2023, 6, 5)
    ).row(0, named=True)
    second_week = comparison.filter(
        pl.col("trip_date") == dt.date(2023, 6, 12)
    ).row(0, named=True)
    assert first_week["previous_week_ride_count"] is None
    assert first_week["ride_difference_from_previous_week"] is None
    assert second_week["previous_week_ride_count"] == 1
    assert second_week["ride_difference_from_previous_week"] == 1


def test_same_day_comparison_does_not_depend_on_row_shift() -> None:
    daily = pl.DataFrame(
        {
            "trip_date": [
                dt.date(2023, 6, 5),
                dt.date(2023, 6, 7),
                dt.date(2023, 6, 12),
            ],
            "ride_count": [10, 99, 7],
        }
    ).lazy()
    comparison = trip_analytics.compare_with_same_day_last_week(
        daily
    ).collect()
    june_twelfth = comparison.filter(
        pl.col("trip_date") == dt.date(2023, 6, 12)
    ).row(0, named=True)
    assert june_twelfth["previous_week_ride_count"] == 10
    assert june_twelfth["ride_difference_from_previous_week"] == -3
    assert (
        comparison.schema["ride_difference_from_previous_week"]
        == pl.Int64
    )


def test_build_lazy_analytics_does_not_materialize_results(
    csv_path: Path,
) -> None:
    plans = trip_analytics.build_lazy_analytics(
        trip_analytics.scan_trip_csv(csv_path)
    )
    assert all(
        isinstance(plan, pl.LazyFrame)
        for plan in (
            plans.typed_trips,
            plans.daily_counts,
            plans.weekly_counts,
            plans.weekly_statistics,
            plans.week_over_week,
        )
    )


def test_collect_analytics_reconciles_source_and_daily_totals(
    csv_path: Path,
) -> None:
    plans = trip_analytics.build_lazy_analytics(
        trip_analytics.scan_trip_csv(csv_path)
    )
    results = trip_analytics.collect_analytics(plans)
    assert results.source_summary["ride_count"][0] == 21
    assert results.daily_counts["ride_count"].sum() == 21
    assert results.weekly_counts["weekly_ride_count"].sum() == 21


def test_invalid_header_is_rejected(tmp_path: Path) -> None:
    invalid = tmp_path / "invalid.csv"
    invalid.write_text("ride_id,wrong\n1,value\n", encoding="utf-8")
    with pytest.raises(Exception):
        trip_analytics.scan_trip_csv(invalid)


def test_cli_reports_missing_data(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert trip_analytics.cli(["--data-dir", str(tmp_path)]) == 1
    assert "Expected exactly one CSV" in capsys.readouterr().err


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
