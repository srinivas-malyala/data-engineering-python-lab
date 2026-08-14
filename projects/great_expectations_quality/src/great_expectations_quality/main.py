"""Validate Divvy ride durations with Great Expectations before publication."""

from __future__ import annotations

import argparse
import csv
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

import great_expectations as gx
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)


PROJECT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_DATA_DIR = PROJECT_DIR / "data"
DEFAULT_OUTPUT_PATH = PROJECT_DIR / "results" / "output_file.parquet"
MAX_RIDE_DURATION_SECONDS = 24 * 60 * 60
MINIMUM_SAME_DAY_PROPORTION = 0.99

SOURCE_COLUMNS = (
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

SOURCE_SCHEMA = StructType(
    [
        StructField("ride_id", StringType(), True),
        StructField("rideable_type", StringType(), True),
        StructField("started_at", StringType(), True),
        StructField("ended_at", StringType(), True),
        StructField("start_station_name", StringType(), True),
        StructField("start_station_id", StringType(), True),
        StructField("end_station_name", StringType(), True),
        StructField("end_station_id", StringType(), True),
        StructField("start_lat", DoubleType(), True),
        StructField("start_lng", DoubleType(), True),
        StructField("end_lat", DoubleType(), True),
        StructField("end_lng", DoubleType(), True),
        StructField("member_casual", StringType(), True),
    ]
)

QUALITY_COLUMNS = SOURCE_COLUMNS + (
    "duration_seconds",
    "start_date",
    "end_date",
)


@dataclass(frozen=True)
class ExpectationFailure:
    """Concise details extracted from a failed GX expectation."""

    expectation_type: str
    unexpected_count: int | None
    unexpected_percent: float | None


@dataclass(frozen=True)
class InvalidRide:
    """Actionable identity and timing details for an invalid duration."""

    ride_id: str
    started_at: str
    ended_at: str
    duration_seconds: int


@dataclass(frozen=True)
class QualityReport:
    """Application-facing summary that retains the native GX result."""

    success: bool
    evaluated_expectations: int
    failures: tuple[ExpectationFailure, ...]
    validation_result: Any


class DataQualityError(RuntimeError):
    """Raised when Great Expectations prevents downstream publication."""

    def __init__(
        self,
        report: QualityReport,
        invalid_rides: Sequence[InvalidRide],
    ) -> None:
        self.report = report
        self.invalid_rides = tuple(invalid_rides)
        super().__init__(
            f"{len(report.failures)} Great Expectations check(s) failed"
        )


def create_spark_session(
    app_name: str = "DivvyRideDataQuality",
    master: str | None = None,
) -> SparkSession:
    """Create a consistently configured Spark session."""

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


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


def read_trip_data(
    spark: SparkSession,
    csv_path: Path,
) -> DataFrame:
    """Read the source with an explicit schema and fail on malformed rows."""

    with csv_path.open(newline="", encoding="utf-8-sig") as handle:
        header = tuple(next(csv.reader(handle), ()))
    if header != SOURCE_COLUMNS:
        raise ValueError(
            f"Unexpected CSV header in {csv_path.name}; expected "
            f"{len(SOURCE_COLUMNS)} columns in the documented order"
        )

    trips = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(SOURCE_SCHEMA)
        .csv(str(csv_path.resolve()))
    )
    return trips


def add_duration_quality_columns(trips: DataFrame) -> DataFrame:
    """Parse timestamps and add duration and date fields used by GX."""

    start_timestamp = F.to_timestamp(
        "started_at", "yyyy-MM-dd HH:mm:ss"
    )
    end_timestamp = F.to_timestamp(
        "ended_at", "yyyy-MM-dd HH:mm:ss"
    )
    return (
        trips.withColumn("started_at", start_timestamp)
        .withColumn("ended_at", end_timestamp)
        .withColumn(
            "duration_seconds",
            (
                F.col("ended_at").cast("long")
                - F.col("started_at").cast("long")
            ).cast("long"),
        )
        .withColumn("start_date", F.to_date("started_at"))
        .withColumn("end_date", F.to_date("ended_at"))
    )


def build_expectations() -> tuple[Any, ...]:
    """Define the complete declarative data-quality contract."""

    return (
        gx.expectations.ExpectTableColumnsToMatchOrderedList(
            column_list=list(QUALITY_COLUMNS)
        ),
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="ride_id"
        ),
        gx.expectations.ExpectColumnValuesToBeUnique(column="ride_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="started_at"
        ),
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="ended_at"
        ),
        gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A="ended_at",
            column_B="started_at",
            or_equal=False,
        ),
        gx.expectations.ExpectColumnPairValuesToBeEqual(
            column_A="start_date",
            column_B="end_date",
            mostly=MINIMUM_SAME_DAY_PROPORTION,
            severity="warning",
        ),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="duration_seconds",
            min_value=0,
            max_value=MAX_RIDE_DURATION_SECONDS,
            severity="critical",
            meta={
                "business_rule": (
                    "A Divvy ride must last between zero and 24 hours."
                )
            },
        ),
    )


def _expectation_type(validation: Any) -> str:
    expectation_config = validation.expectation_config
    return str(
        getattr(
            expectation_config,
            "type",
            getattr(expectation_config, "expectation_type", "unknown"),
        )
    )


def validate_trip_quality(trips: DataFrame) -> QualityReport:
    """Run a GX expectation suite against the enriched Spark DataFrame."""

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_spark(
        name="divvy_spark_dataframe"
    )
    data_asset = data_source.add_dataframe_asset(
        name="divvy_rides"
    )
    batch_definition = data_asset.add_batch_definition_whole_dataframe(
        "whole_divvy_batch"
    )

    suite = context.suites.add(
        gx.ExpectationSuite(name="divvy_ride_duration_quality")
    )
    for expectation in build_expectations():
        suite.add_expectation(expectation)

    validation_definition = context.validation_definitions.add(
        gx.ValidationDefinition(
            name="divvy_ride_duration_validation",
            data=batch_definition,
            suite=suite,
        )
    )
    validation_result = validation_definition.run(
        batch_parameters={"dataframe": trips}
    )

    failures = tuple(
        ExpectationFailure(
            expectation_type=_expectation_type(result),
            unexpected_count=result.result.get("unexpected_count"),
            unexpected_percent=result.result.get("unexpected_percent"),
        )
        for result in validation_result.results
        if not result.success
    )
    return QualityReport(
        success=bool(validation_result.success),
        evaluated_expectations=len(validation_result.results),
        failures=failures,
        validation_result=validation_result,
    )


def find_invalid_duration_rides(
    trips: DataFrame,
    limit: int = 10,
) -> list[InvalidRide]:
    """Return bounded ride details that violate the duration contract."""

    invalid = trips.filter(
        F.col("duration_seconds").isNull()
        | (F.col("duration_seconds") < 0)
        | (
            F.col("duration_seconds")
            > MAX_RIDE_DURATION_SECONDS
        )
    )
    return [
        InvalidRide(
            ride_id=row["ride_id"],
            started_at=str(row["started_at"]),
            ended_at=str(row["ended_at"]),
            duration_seconds=row["duration_seconds"],
        )
        for row in invalid.select(
            "ride_id",
            "started_at",
            "ended_at",
            "duration_seconds",
        )
        .orderBy(F.desc("duration_seconds"))
        .limit(limit)
        .collect()
    ]


def enforce_trip_quality(
    trips: DataFrame,
    report: QualityReport | None = None,
) -> QualityReport:
    """Raise an actionable error when the GX suite does not pass."""

    result = report or validate_trip_quality(trips)
    if not result.success:
        raise DataQualityError(
            result, find_invalid_duration_rides(trips)
        )
    return result


def calculate_daily_durations(trips: DataFrame) -> DataFrame:
    """Calculate daily total and maximum durations after validation."""

    return (
        trips.groupBy(F.col("start_date").alias("date"))
        .agg(
            F.sum("duration_seconds").alias(
                "total_duration_seconds"
            ),
            F.max("duration_seconds").alias(
                "maximum_duration_seconds"
            ),
            F.count("*").alias("ride_count"),
        )
        .orderBy("date")
    )


def run_pipeline(
    spark: SparkSession,
    csv_path: Path,
    output_path: Path,
) -> tuple[QualityReport, DataFrame]:
    """Validate before calculating and publishing downstream analytics."""

    trips = add_duration_quality_columns(
        read_trip_data(spark, csv_path)
    ).cache()
    try:
        report = enforce_trip_quality(trips)
        daily_durations = calculate_daily_durations(trips)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        daily_durations.write.mode("overwrite").parquet(
            str(output_path.resolve())
        )
        return report, daily_durations
    finally:
        trips.unpersist()


def build_parser() -> argparse.ArgumentParser:
    """Create the command-line parser."""

    parser = argparse.ArgumentParser(
        description=(
            "Validate Divvy ride durations with Great Expectations "
            "before publishing Spark analytics."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory containing exactly one CSV (default: ./data).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help="Parquet output path used only after validation passes.",
    )
    parser.add_argument(
        "--master",
        help="Optional Spark master, for example local[2].",
    )
    return parser


def _print_quality_error(error: DataQualityError) -> None:
    """Write an actionable, bounded alert to standard error."""

    print(
        "DATA QUALITY FAILURE: downstream publication was blocked.",
        file=sys.stderr,
    )
    print(
        f"Evaluated {error.report.evaluated_expectations} "
        f"Great Expectations checks; "
        f"{len(error.report.failures)} failed.",
        file=sys.stderr,
    )
    for failure in error.report.failures:
        print(
            f"- {failure.expectation_type}: "
            f"unexpected_count={failure.unexpected_count}, "
            f"unexpected_percent={failure.unexpected_percent}",
            file=sys.stderr,
        )
    if error.invalid_rides:
        print("Invalid ride samples:", file=sys.stderr)
        for ride in error.invalid_rides:
            print(
                f"- ride_id={ride.ride_id}, "
                f"started_at={ride.started_at}, "
                f"ended_at={ride.ended_at}, "
                f"duration_seconds={ride.duration_seconds}",
                file=sys.stderr,
            )


def cli(argv: Sequence[str] | None = None) -> int:
    """Run the guarded pipeline and return a conventional status."""

    args = build_parser().parse_args(argv)
    spark: SparkSession | None = None
    try:
        csv_path = discover_csv(args.data_dir)
        spark = create_spark_session(master=args.master)
        report, daily_durations = run_pipeline(
            spark, csv_path, args.output
        )
    except DataQualityError as exc:
        _print_quality_error(exc)
        return 1
    except Exception as exc:
        print(f"Pipeline error: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()

    print(
        f"Data quality passed: "
        f"{report.evaluated_expectations} expectations succeeded."
    )
    print(f"Published {daily_durations.count()} daily rows.")
    print(f"Output: {args.output.resolve()}")
    return 0


def main() -> None:
    """CLI entry point."""

    raise SystemExit(cli())


if __name__ == "__main__":
    main()
