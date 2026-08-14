"""Analyze Divvy bike trips efficiently with Polars LazyFrames."""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

import polars as pl


PROJECT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_DATA_DIR = PROJECT_DIR / "data"
EXPECTED_COLUMNS = (
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
)
DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"

RAW_SCHEMA = {
    "ride_id": pl.String,
    "rideable_type": pl.String,
    "started_at": pl.String,
    "ended_at": pl.String,
    "start_station_name": pl.String,
    "start_station_id": pl.String,
    "end_station_name": pl.String,
    "end_station_id": pl.String,
    "start_lat": pl.Float64,
    "start_lng": pl.Float64,
    "end_lat": pl.Float64,
    "end_lng": pl.Float64,
    "member_casual": pl.String,
}


@dataclass(frozen=True)
class LazyAnalytics:
    """Lazy query plans for every requested result."""

    typed_trips: pl.LazyFrame
    daily_counts: pl.LazyFrame
    weekly_counts: pl.LazyFrame
    weekly_statistics: pl.LazyFrame
    week_over_week: pl.LazyFrame


@dataclass(frozen=True)
class AnalyticsResults:
    """Materialized results collected together by the CLI."""

    source_summary: pl.DataFrame
    daily_counts: pl.DataFrame
    weekly_counts: pl.DataFrame
    weekly_statistics: pl.DataFrame
    week_over_week: pl.DataFrame


def discover_csv(data_dir: Path) -> Path:
    """Require exactly one top-level, non-metadata CSV source."""

    csv_files = sorted(
        path.resolve()
        for path in data_dir.glob("*.csv")
        if path.is_file() and not path.name.startswith("._")
    )
    if len(csv_files) != 1:
        raise FileNotFoundError(
            f"Expected exactly one CSV in {data_dir.resolve()}; "
            f"found {len(csv_files)}"
        )
    return csv_files[0]


def scan_trip_csv(csv_path: Path) -> pl.LazyFrame:
    """Create a lazy CSV scan and validate its documented header."""

    trips = pl.scan_csv(
        csv_path,
        schema_overrides=RAW_SCHEMA,
        null_values="",
        try_parse_dates=False,
    )
    actual_columns = tuple(trips.collect_schema().names())
    if actual_columns != EXPECTED_COLUMNS:
        raise ValueError(
            f"Unexpected CSV header in {csv_path.name}; expected "
            f"{len(EXPECTED_COLUMNS)} columns in the documented order"
        )
    return trips


def cast_trip_types(trips: pl.LazyFrame) -> pl.LazyFrame:
    """Convert source strings and categories to their semantic Polars types."""

    return trips.with_columns(
        pl.col("ride_id").cast(pl.String),
        pl.col("rideable_type").cast(pl.Categorical),
        pl.col("started_at").str.strptime(
            pl.Datetime("us"), format=DATETIME_FORMAT, strict=True
        ),
        pl.col("ended_at").str.strptime(
            pl.Datetime("us"), format=DATETIME_FORMAT, strict=True
        ),
        pl.col("start_station_name").cast(pl.String),
        pl.col("start_station_id").cast(pl.String),
        pl.col("end_station_name").cast(pl.String),
        pl.col("end_station_id").cast(pl.String),
        pl.col("start_lat").cast(pl.Float64, strict=True),
        pl.col("start_lng").cast(pl.Float64, strict=True),
        pl.col("end_lat").cast(pl.Float64, strict=True),
        pl.col("end_lng").cast(pl.Float64, strict=True),
        pl.col("member_casual").cast(pl.Categorical),
    )


def count_rides_per_day(trips: pl.LazyFrame) -> pl.LazyFrame:
    """Count rides by the calendar date on which each ride started."""

    return (
        trips.group_by(
            pl.col("started_at").dt.date().alias("trip_date")
        )
        .agg(pl.len().alias("ride_count"))
        .sort("trip_date")
    )


def count_rides_per_week(
    daily_counts: pl.LazyFrame,
) -> pl.LazyFrame:
    """Count rides in Monday-start calendar weeks, including partial weeks."""

    return (
        daily_counts.with_columns(
            pl.col("trip_date").dt.truncate("1w").alias("week_start")
        )
        .group_by("week_start")
        .agg(pl.col("ride_count").sum().alias("weekly_ride_count"))
        .sort("week_start")
    )


def summarize_weekly_rides(
    weekly_counts: pl.LazyFrame,
) -> pl.LazyFrame:
    """Calculate average, maximum, and minimum weekly ride totals."""

    return weekly_counts.select(
        pl.col("weekly_ride_count")
        .mean()
        .alias("average_rides_per_week"),
        pl.col("weekly_ride_count")
        .max()
        .alias("maximum_rides_per_week"),
        pl.col("weekly_ride_count")
        .min()
        .alias("minimum_rides_per_week"),
    )


def compare_with_same_day_last_week(
    daily_counts: pl.LazyFrame,
) -> pl.LazyFrame:
    """Join each date to seven days earlier and calculate a signed difference."""

    previous_week = daily_counts.select(
        (pl.col("trip_date") + pl.duration(days=7)).alias("trip_date"),
        pl.col("ride_count").alias("previous_week_ride_count"),
    )
    return (
        daily_counts.join(previous_week, on="trip_date", how="left")
        .with_columns(
            (
                pl.col("ride_count").cast(pl.Int64)
                - pl.col("previous_week_ride_count").cast(pl.Int64)
            ).alias("ride_difference_from_previous_week")
        )
        .sort("trip_date")
    )


def build_lazy_analytics(trips: pl.LazyFrame) -> LazyAnalytics:
    """Build all analytics without executing any data query."""

    typed = cast_trip_types(trips)
    daily = count_rides_per_day(typed)
    weekly = count_rides_per_week(daily)
    return LazyAnalytics(
        typed_trips=typed,
        daily_counts=daily,
        weekly_counts=weekly,
        weekly_statistics=summarize_weekly_rides(weekly),
        week_over_week=compare_with_same_day_last_week(daily),
    )


def collect_analytics(plans: LazyAnalytics) -> AnalyticsResults:
    """Execute optimized lazy plans together and return eager results."""

    source_summary_plan = plans.typed_trips.select(
        pl.len().alias("ride_count"),
        pl.col("started_at").min().alias("minimum_started_at"),
        pl.col("started_at").max().alias("maximum_started_at"),
    )
    (
        source_summary,
        daily_counts,
        weekly_counts,
        weekly_statistics,
        week_over_week,
    ) = pl.collect_all(
        [
            source_summary_plan,
            plans.daily_counts,
            plans.weekly_counts,
            plans.weekly_statistics,
            plans.week_over_week,
        ],
        engine="streaming",
    )
    return AnalyticsResults(
        source_summary=source_summary,
        daily_counts=daily_counts,
        weekly_counts=weekly_counts,
        weekly_statistics=weekly_statistics,
        week_over_week=week_over_week,
    )


def run_pipeline(csv_path: Path) -> tuple[LazyAnalytics, AnalyticsResults]:
    """Scan the source, build lazy plans, and collect requested analytics."""

    plans = build_lazy_analytics(scan_trip_csv(csv_path))
    return plans, collect_analytics(plans)


def build_parser() -> argparse.ArgumentParser:
    """Create the command-line parser."""

    parser = argparse.ArgumentParser(
        description="Analyze Divvy trips with Polars LazyFrames."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory containing exactly one CSV (default: ./data).",
    )
    return parser


def cli(argv: Sequence[str] | None = None) -> int:
    """Execute the analytics and return a conventional process status."""

    args = build_parser().parse_args(argv)
    try:
        csv_path = discover_csv(args.data_dir)
        plans, results = run_pipeline(csv_path)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    print(f"Source: {csv_path.name}")
    print("\nTyped schema")
    print(plans.typed_trips.collect_schema())
    print("\nSource summary")
    print(results.source_summary)
    print("\nRides per day")
    print(results.daily_counts)
    print("\nRides per week")
    print(results.weekly_counts)
    print("\nWeekly ride statistics")
    print(results.weekly_statistics)
    print("\nDaily comparison with the same day last week")
    print(results.week_over_week)
    return 0


def main() -> None:
    """CLI entry point."""

    raise SystemExit(cli())


if __name__ == "__main__":
    main()
