"""Enrich zipped Backblaze drive-failure data with built-in PySpark functions.

The ZIP reader is ingestion plumbing required because Spark's CSV reader does
not support the ZIP container format. All requested column transformations use
only expressions from :mod:`pyspark.sql.functions`; no UDFs are used.
"""

from __future__ import annotations

import argparse
import csv
import io
import sys
import zipfile
from pathlib import Path, PurePosixPath
from typing import Iterator, Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


PROJECT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_DATA_DIR = PROJECT_DIR / "data"
UNIQUE_RECORD_COLUMNS = ("date", "serial_number")


def create_spark_session(
    app_name: str = "BackblazePySparkFunctions",
    master: str | None = None,
) -> SparkSession:
    """Create a consistently configured Spark session."""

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
    """Find top-level ZIP inputs in deterministic order."""

    archives = sorted(
        path.resolve()
        for path in data_dir.glob("*.zip")
        if path.is_file() and not path.name.startswith("._")
    )
    if not archives:
        raise FileNotFoundError(f"No ZIP files found in {data_dir.resolve()}")
    return archives


def _is_data_csv(member_name: str) -> bool:
    """Reject directories and macOS metadata members."""

    member_path = PurePosixPath(member_name)
    return (
        member_path.suffix.lower() == ".csv"
        and "__MACOSX" not in member_path.parts
        and not member_path.name.startswith("._")
    )


def _read_archive_header(archive_path: Path) -> tuple[str, ...]:
    """Read and validate the sole data CSV header in one archive."""

    try:
        with zipfile.ZipFile(archive_path) as archive:
            members = [
                name for name in archive.namelist() if _is_data_csv(name)
            ]
            if len(members) != 1:
                raise ValueError(
                    f"{archive_path.name} must contain exactly one data CSV; "
                    f"found {len(members)}"
                )
            with archive.open(members[0]) as raw_member:
                with io.TextIOWrapper(
                    raw_member, encoding="utf-8-sig", newline=""
                ) as text_member:
                    header = next(csv.reader(text_member), None)
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Invalid ZIP archive: {archive_path}") from exc

    if not header or any(not column.strip() for column in header):
        raise ValueError(f"{archive_path.name} has an invalid CSV header")
    if len(header) != len(set(header)):
        raise ValueError(f"{archive_path.name} has duplicate CSV columns")
    return tuple(header)


def _common_source_header(archives: Sequence[Path]) -> tuple[str, ...]:
    """Require all ZIP inputs to expose an identical CSV schema."""

    expected = _read_archive_header(archives[0])
    for archive in archives[1:]:
        actual = _read_archive_header(archive)
        if actual != expected:
            raise ValueError(
                f"CSV schema in {archive.name} does not match "
                f"{archives[0].name}"
            )

    required = {"date", "serial_number", "model", "capacity_bytes"}
    missing = sorted(required.difference(expected))
    if missing:
        raise ValueError(
            "Source CSV is missing required columns: " + ", ".join(missing)
        )
    return expected


def _rows_from_zip(
    binary_file: tuple[str, object],
    expected_header: tuple[str, ...],
) -> Iterator[tuple[str | None, ...]]:
    """Yield source rows and their archive URI from one Spark binary record."""

    archive_uri, binary_payload = binary_file
    payload = (
        binary_payload.read()
        if hasattr(binary_payload, "read")
        else bytes(binary_payload)
    )
    csv_members_found = 0

    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            for member_name in archive.namelist():
                if not _is_data_csv(member_name):
                    continue
                csv_members_found += 1
                with archive.open(member_name) as raw_member:
                    with io.TextIOWrapper(
                        raw_member, encoding="utf-8-sig", newline=""
                    ) as text_member:
                        reader = csv.DictReader(text_member)
                        if tuple(reader.fieldnames or ()) != expected_header:
                            raise ValueError(
                                f"Unexpected CSV schema in "
                                f"{archive_uri}!{member_name}"
                            )
                        for row in reader:
                            yield tuple(
                                row.get(column) for column in expected_header
                            ) + (archive_uri,)
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Invalid ZIP archive: {archive_uri}") from exc

    if csv_members_found != 1:
        raise ValueError(
            f"{archive_uri} must contain exactly one data CSV; "
            f"found {csv_members_found}"
        )


def read_zipped_csvs(spark: SparkSession, data_dir: Path) -> DataFrame:
    """Read ZIP-contained CSV rows into Spark without extracting to disk."""

    archives = discover_zip_archives(data_dir)
    header = _common_source_header(archives)
    schema = StructType(
        [StructField(column, StringType(), True) for column in header]
        + [StructField("_source_file", StringType(), False)]
    )
    archive_uris = ",".join(archive.as_uri() for archive in archives)
    binary_files = spark.sparkContext.binaryFiles(
        archive_uris, minPartitions=min(len(archives), 8)
    )
    rows = binary_files.flatMap(
        lambda binary_file: _rows_from_zip(binary_file, header)
    )
    return spark.createDataFrame(rows, schema=schema)


def add_source_file(drives: DataFrame) -> DataFrame:
    """Add ``source_file`` using archive metadata or Spark input metadata."""

    source_expression = (
        F.col("_source_file")
        if "_source_file" in drives.columns
        else F.input_file_name()
    )
    enriched = drives.withColumn("source_file", source_expression)
    if "_source_file" in enriched.columns:
        enriched = enriched.drop("_source_file")
    return enriched


def add_file_date(drives: DataFrame) -> DataFrame:
    """Extract a typed ISO date embedded in ``source_file``."""

    date_text = F.regexp_extract(
        F.col("source_file"), r"(\d{4}-\d{2}-\d{2})", 1
    )
    return drives.withColumn(
        "file_date", F.to_date(date_text, "yyyy-MM-dd")
    )


def add_brand(drives: DataFrame) -> DataFrame:
    """Use the first space-delimited model token, or ``unknown``."""

    brand = F.when(
        F.instr(F.col("model"), " ") > 0,
        F.element_at(F.split(F.trim(F.col("model")), r"\s+"), 1),
    ).otherwise(F.lit("unknown"))
    return drives.withColumn("brand", brand)


def build_model_storage_rankings(drives: DataFrame) -> DataFrame:
    """Create the secondary model/capacity ranking DataFrame.

    A model's capacity is its maximum observed non-null ``capacity_bytes``.
    Equal capacities receive the same dense rank, and the next distinct
    capacity receives the next consecutive rank.
    """

    model_capacity = (
        drives.withColumn(
            "_capacity_bytes_long", F.col("capacity_bytes").cast("long")
        )
        .filter(
            F.col("model").isNotNull()
            & F.col("_capacity_bytes_long").isNotNull()
        )
        .groupBy("model")
        .agg(F.max("_capacity_bytes_long").alias("model_capacity_bytes"))
    )
    ranking_window = Window.orderBy(F.desc("model_capacity_bytes"))
    return model_capacity.withColumn(
        "storage_ranking", F.dense_rank().over(ranking_window)
    )


def add_storage_ranking(drives: DataFrame) -> DataFrame:
    """Join model-level storage rankings back to every source row."""

    typed_drives = drives.withColumn(
        "capacity_bytes", F.col("capacity_bytes").cast("long")
    )
    rankings = build_model_storage_rankings(typed_drives).select(
        "model", "storage_ranking"
    )
    return typed_drives.join(rankings, on="model", how="left")


def add_primary_key(drives: DataFrame) -> DataFrame:
    """Hash the snapshot date and serial number into a stable primary key."""

    key_parts = [
        F.coalesce(F.col(column).cast("string"), F.lit("<null>"))
        for column in UNIQUE_RECORD_COLUMNS
    ]
    return drives.withColumn(
        "primary_key", F.sha2(F.concat_ws("||", *key_parts), 256)
    )


def transform_drive_failures(drives: DataFrame) -> DataFrame:
    """Apply all five requested enrichments to the source DataFrame."""

    return add_primary_key(
        add_storage_ranking(
            add_brand(add_file_date(add_source_file(drives)))
        )
    )


def run_pipeline(spark: SparkSession, data_dir: Path) -> DataFrame:
    """Read the ZIP inputs and return the lazily transformed DataFrame."""

    source = read_zipped_csvs(spark, data_dir)
    return transform_drive_failures(source)


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line interface."""

    parser = argparse.ArgumentParser(
        description=(
            "Enrich zipped Backblaze drive-failure data with built-in "
            "PySpark SQL functions."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory containing ZIP inputs (default: ./data).",
    )
    parser.add_argument(
        "--master",
        help="Optional Spark master, for example local[2].",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=20,
        help="Number of enriched rows to print (default: 20).",
    )
    return parser


def cli(argv: Sequence[str] | None = None) -> int:
    """Execute the pipeline, print representative results, and return status."""

    args = build_parser().parse_args(argv)
    if args.rows < 1:
        print("Error: --rows must be at least 1", file=sys.stderr)
        return 2

    spark: SparkSession | None = None
    try:
        spark = create_spark_session(master=args.master)
        enriched = run_pipeline(spark, args.data_dir).cache()
        record_count = enriched.count()
        print(f"Enriched records: {record_count}")
        enriched.select(
            "date",
            "serial_number",
            "model",
            "capacity_bytes",
            "source_file",
            "file_date",
            "brand",
            "storage_ranking",
            "primary_key",
        ).show(args.rows, truncate=False)
        enriched.unpersist()
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()
    return 0


def main() -> None:
    """CLI entry point."""

    raise SystemExit(cli())


if __name__ == "__main__":
    main()
