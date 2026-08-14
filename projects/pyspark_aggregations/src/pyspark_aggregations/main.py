"""Build Divvy trip reports directly from ZIP archives with PySpark.

The source archives are read through ``SparkContext.binaryFiles`` and expanded
inside Python workers.  Nothing is extracted into the data directory.
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import shutil
import sys
import uuid
import zipfile
from pathlib import Path, PurePosixPath
from typing import Iterable, Iterator, Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


SOURCE_FIELDS = (
    "trip_id",
    "start_time",
    "end_time",
    "bike_id",
    "trip_duration_seconds",
    "from_station_id",
    "from_station_name",
    "to_station_id",
    "to_station_name",
    "user_type",
    "gender",
    "birth_year",
)

SOURCE_SCHEMA = StructType(
    [StructField(field_name, StringType(), True) for field_name in SOURCE_FIELDS]
)

REPORT_FILENAMES = {
    "average_trip_duration_per_day": "average_trip_duration_per_day.csv",
    "trips_per_day": "trips_per_day.csv",
    "most_popular_start_station_per_month": (
        "most_popular_start_station_per_month.csv"
    ),
    "top_3_start_stations_last_two_weeks": (
        "top_3_start_stations_last_two_weeks.csv"
    ),
    "average_trip_duration_by_gender": "average_trip_duration_by_gender.csv",
    "trip_duration_by_age_extremes": "trip_duration_by_age_extremes.csv",
}


def create_spark_session(
    app_name: str = "DivvyTripReports", master: str | None = None
) -> SparkSession:
    """Create the Spark session used by the CLI and integration tests."""

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
    )
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def discover_zip_archives(data_dir: Path) -> list[Path]:
    """Return source ZIP files in deterministic order.

    Only archives immediately inside ``data_dir`` are inputs.  Existing CSV
    files and nested folders are intentionally ignored.
    """

    archives = sorted(
        path.resolve()
        for path in data_dir.glob("*.zip")
        if path.is_file() and not path.name.startswith("._")
    )
    if not archives:
        raise FileNotFoundError(f"No ZIP files found in {data_dir.resolve()}")
    return archives


def _is_source_csv(member_name: str) -> bool:
    """Return whether an archive member is a real CSV rather than macOS metadata."""

    member_path = PurePosixPath(member_name)
    return (
        member_path.suffix.lower() == ".csv"
        and "__MACOSX" not in member_path.parts
        and not member_path.name.startswith("._")
    )


def _first_value(row: dict[str, str | None], names: Iterable[str]) -> str | None:
    for name in names:
        value = row.get(name)
        if value is not None and value.strip():
            return value.strip()
    return None


def _normalize_source_row(row: dict[str, str | None]) -> tuple[str | None, ...]:
    """Map either supported Divvy source schema to the common string schema."""

    return (
        _first_value(row, ("trip_id", "ride_id")),
        _first_value(row, ("start_time", "started_at")),
        _first_value(row, ("end_time", "ended_at")),
        _first_value(row, ("bikeid", "rideable_type")),
        _first_value(row, ("tripduration",)),
        _first_value(row, ("from_station_id", "start_station_id")),
        _first_value(row, ("from_station_name", "start_station_name")),
        _first_value(row, ("to_station_id", "end_station_id")),
        _first_value(row, ("to_station_name", "end_station_name")),
        _first_value(row, ("usertype", "member_casual")),
        _first_value(row, ("gender",)),
        _first_value(row, ("birthyear",)),
    )


def _rows_from_zip(
    binary_file: tuple[str, object],
) -> Iterator[tuple[str | None, ...]]:
    """Expand one Spark binary-file record and yield normalized CSV rows."""

    archive_uri, portable_stream = binary_file
    # PySpark 3.5 materializes binaryFiles values as ``bytes``.  Older Spark
    # releases expose PortableDataStream instead, so accept both forms.
    payload = (
        portable_stream.read()
        if hasattr(portable_stream, "read")
        else bytes(portable_stream)
    )
    csv_members_found = 0

    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            for member_name in archive.namelist():
                if not _is_source_csv(member_name):
                    continue
                csv_members_found += 1
                with archive.open(member_name) as raw_member:
                    with io.TextIOWrapper(
                        raw_member, encoding="utf-8-sig", newline=""
                    ) as text_member:
                        reader = csv.DictReader(text_member)
                        if reader.fieldnames is None:
                            raise ValueError(
                                f"{archive_uri}!{member_name} has no CSV header"
                            )
                        for row in reader:
                            normalized = _normalize_source_row(row)
                            if normalized[0] is not None:
                                yield normalized
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Invalid ZIP archive: {archive_uri}") from exc

    if csv_members_found == 0:
        raise ValueError(f"No CSV member found in {archive_uri}")


def read_zipped_trip_csvs(spark: SparkSession, data_dir: Path) -> DataFrame:
    """Read all ZIP archives in ``data_dir`` without extracting them to disk."""

    archives = discover_zip_archives(data_dir)
    archive_uris = ",".join(path.as_uri() for path in archives)
    binary_files = spark.sparkContext.binaryFiles(
        archive_uris, minPartitions=min(len(archives), 8)
    )
    source_rows = binary_files.flatMap(_rows_from_zip)
    raw_trips = spark.createDataFrame(source_rows, schema=SOURCE_SCHEMA)
    return normalize_trips(raw_trips)


def normalize_trips(raw_trips: DataFrame) -> DataFrame:
    """Cast source strings, derive missing duration, and reject unusable rows."""

    start_timestamp = F.to_timestamp("start_time")
    end_timestamp = F.to_timestamp("end_time")
    supplied_duration = F.regexp_replace(
        F.col("trip_duration_seconds"), ",", ""
    ).cast("double")
    derived_duration = (
        end_timestamp.cast("long") - start_timestamp.cast("long")
    ).cast("double")

    normalized = raw_trips.select(
        F.col("trip_id"),
        start_timestamp.alias("start_timestamp"),
        end_timestamp.alias("end_timestamp"),
        F.col("bike_id"),
        F.coalesce(supplied_duration, derived_duration).alias(
            "trip_duration_seconds"
        ),
        F.col("from_station_id"),
        F.col("from_station_name"),
        F.col("to_station_id"),
        F.col("to_station_name"),
        F.col("user_type"),
        F.when(
            F.lower(F.trim("gender")).isin("male", "female"),
            F.initcap(F.lower(F.trim("gender"))),
        ).alias("gender"),
        F.regexp_replace(F.col("birth_year"), r"\.0$", "")
        .cast("integer")
        .alias("birth_year"),
    )

    return normalized.filter(
        F.col("trip_id").isNotNull()
        & F.col("start_timestamp").isNotNull()
        & F.col("trip_duration_seconds").isNotNull()
        & (F.col("trip_duration_seconds") >= 0)
        & F.col("from_station_name").isNotNull()
    )


def average_trip_duration_per_day(trips: DataFrame) -> DataFrame:
    """Calculate average trip duration in seconds for every trip date."""

    return (
        trips.groupBy(F.to_date("start_timestamp").alias("trip_date"))
        .agg(
            F.round(F.avg("trip_duration_seconds"), 2).alias(
                "average_trip_duration_seconds"
            )
        )
        .orderBy("trip_date")
    )


def trips_per_day(trips: DataFrame) -> DataFrame:
    """Count trips for every trip date."""

    return (
        trips.groupBy(F.to_date("start_timestamp").alias("trip_date"))
        .agg(F.count("*").alias("trip_count"))
        .orderBy("trip_date")
    )


def most_popular_start_station_per_month(trips: DataFrame) -> DataFrame:
    """Return one deterministic most-popular starting station per month."""

    station_counts = trips.groupBy(
        F.date_format("start_timestamp", "yyyy-MM").alias("month"),
        "from_station_id",
        "from_station_name",
    ).agg(F.count("*").alias("trip_count"))
    popularity = Window.partitionBy("month").orderBy(
        F.desc("trip_count"),
        F.asc_nulls_last("from_station_id"),
        F.asc("from_station_name"),
    )
    return (
        station_counts.withColumn("rank", F.row_number().over(popularity))
        .filter(F.col("rank") == 1)
        .select(
            "month",
            "from_station_id",
            "from_station_name",
            "trip_count",
        )
        .orderBy("month")
    )


def top_3_start_stations_last_two_weeks(trips: DataFrame) -> DataFrame:
    """Rank the three busiest start stations per day in the final 14 days."""

    max_trip_date = trips.select(
        F.max(F.to_date("start_timestamp")).alias("max_trip_date")
    ).first()["max_trip_date"]

    dated_trips = trips.withColumn("trip_date", F.to_date("start_timestamp"))
    if max_trip_date is None:
        dated_trips = dated_trips.filter(F.lit(False))
    else:
        dated_trips = dated_trips.filter(
            F.col("trip_date").between(
                F.date_sub(F.lit(max_trip_date), 13), F.lit(max_trip_date)
            )
        )

    station_counts = dated_trips.groupBy(
        "trip_date", "from_station_id", "from_station_name"
    ).agg(F.count("*").alias("trip_count"))
    popularity = Window.partitionBy("trip_date").orderBy(
        F.desc("trip_count"),
        F.asc_nulls_last("from_station_id"),
        F.asc("from_station_name"),
    )
    return (
        station_counts.withColumn("rank", F.row_number().over(popularity))
        .filter(F.col("rank") <= 3)
        .select(
            "trip_date",
            "rank",
            "from_station_id",
            "from_station_name",
            "trip_count",
        )
        .orderBy("trip_date", "rank")
    )


def average_trip_duration_by_gender(trips: DataFrame) -> DataFrame:
    """Compare average duration for source rows identified as Male or Female."""

    averages = (
        trips.filter(F.col("gender").isin("Male", "Female"))
        .groupBy("gender")
        .agg(
            F.round(F.avg("trip_duration_seconds"), 2).alias(
                "average_trip_duration_seconds"
            ),
            F.count("*").alias("trip_count"),
        )
    )
    ranking = Window.orderBy(F.desc("average_trip_duration_seconds"), "gender")
    return (
        averages.withColumn("duration_rank", F.row_number().over(ranking))
        .select(
            "duration_rank",
            "gender",
            "average_trip_duration_seconds",
            "trip_count",
        )
        .orderBy("duration_rank")
    )


def trip_duration_by_age_extremes(trips: DataFrame, limit: int = 10) -> DataFrame:
    """Return ages with the longest and shortest average trip durations.

    Age is calculated for the trip year.  Implausible values outside 0–100 and
    rows without a source birth year are excluded.
    """

    if limit < 1:
        raise ValueError("limit must be at least 1")

    by_age = (
        trips.withColumn(
            "age", F.year("start_timestamp") - F.col("birth_year")
        )
        .filter(F.col("age").between(0, 100))
        .groupBy("age")
        .agg(
            F.round(F.avg("trip_duration_seconds"), 2).alias(
                "average_trip_duration_seconds"
            ),
            F.count("*").alias("trip_count"),
        )
    )

    longest_window = Window.orderBy(
        F.desc("average_trip_duration_seconds"), F.asc("age")
    )
    shortest_window = Window.orderBy(
        F.asc("average_trip_duration_seconds"), F.asc("age")
    )
    longest = (
        by_age.withColumn("rank", F.row_number().over(longest_window))
        .filter(F.col("rank") <= limit)
        .withColumn("category", F.lit("longest"))
    )
    shortest = (
        by_age.withColumn("rank", F.row_number().over(shortest_window))
        .filter(F.col("rank") <= limit)
        .withColumn("category", F.lit("shortest"))
    )

    return (
        longest.unionByName(shortest)
        .select(
            "category",
            "rank",
            "age",
            "average_trip_duration_seconds",
            "trip_count",
        )
        .orderBy("category", "rank")
    )


def build_reports(trips: DataFrame) -> dict[str, DataFrame]:
    """Build all six requested report DataFrames."""

    return {
        "average_trip_duration_per_day": average_trip_duration_per_day(trips),
        "trips_per_day": trips_per_day(trips),
        "most_popular_start_station_per_month": (
            most_popular_start_station_per_month(trips)
        ),
        "top_3_start_stations_last_two_weeks": (
            top_3_start_stations_last_two_weeks(trips)
        ),
        "average_trip_duration_by_gender": average_trip_duration_by_gender(
            trips
        ),
        "trip_duration_by_age_extremes": trip_duration_by_age_extremes(trips),
    }


def write_csv_report(report: DataFrame, destination: Path) -> Path:
    """Publish a Spark DataFrame as one header-bearing local CSV file."""

    destination = destination.resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_dir = destination.parent / (
        f".{destination.stem}-{uuid.uuid4().hex}.spark-output"
    )

    try:
        report.coalesce(1).write.mode("overwrite").option(
            "header", True
        ).csv(str(temporary_dir))
        part_files = list(temporary_dir.glob("part-*.csv"))
        if len(part_files) != 1:
            raise RuntimeError(
                f"Expected one Spark CSV part for {destination.name}, "
                f"found {len(part_files)}"
            )
        if destination.is_dir():
            # Replace legacy Spark-style report directories only after the new
            # report has been produced successfully.
            shutil.rmtree(destination)
        os.replace(part_files[0], destination)
    finally:
        shutil.rmtree(temporary_dir, ignore_errors=True)
    return destination


def run_pipeline(
    spark: SparkSession, data_dir: Path, reports_dir: Path
) -> list[Path]:
    """Read zipped data, build all reports, and return published CSV paths."""

    trips = read_zipped_trip_csvs(spark, data_dir).cache()
    try:
        reports = build_reports(trips)
        return [
            write_csv_report(reports[name], reports_dir / filename)
            for name, filename in REPORT_FILENAMES.items()
        ]
    finally:
        trips.unpersist()


def build_parser() -> argparse.ArgumentParser:
    """Create the command-line parser."""

    parser = argparse.ArgumentParser(
        description="Create Divvy trip reports directly from zipped CSV data."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "data",
        help="Directory containing Divvy ZIP files (default: ./data).",
    )
    parser.add_argument(
        "--reports-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "reports",
        help="Directory for generated CSV reports (default: ./reports).",
    )
    parser.add_argument(
        "--master",
        help="Optional Spark master, for example local[2].",
    )
    return parser


def cli(argv: Sequence[str] | None = None) -> int:
    """Run the report pipeline and return a conventional process status."""

    args = build_parser().parse_args(argv)
    spark: SparkSession | None = None
    try:
        spark = create_spark_session(master=args.master)
        written_reports = run_pipeline(spark, args.data_dir, args.reports_dir)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()

    print(f"Created {len(written_reports)} reports:")
    for report_path in written_reports:
        print(f"  {report_path}")
    return 0


def main() -> None:
    """CLI entry point."""

    raise SystemExit(cli())


if __name__ == "__main__":
    main()
