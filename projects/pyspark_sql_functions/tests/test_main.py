"""Tests for built-in-function Backblaze DataFrame enrichments."""

from __future__ import annotations

import datetime as dt
import sys
import zipfile
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

import pyspark_sql_functions.main as drive_functions


SOURCE_SCHEMA = StructType(
    [
        StructField("date", StringType(), True),
        StructField("serial_number", StringType(), True),
        StructField("model", StringType(), True),
        StructField("capacity_bytes", StringType(), True),
        StructField("_source_file", StringType(), True),
    ]
)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Provide one lightweight local Spark session."""

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("BackblazePySparkFunctionsTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def source_drives(spark: SparkSession):
    """Return representative source rows including ranks and brand cases."""

    source_file = (
        "file:/data/hard-drive-2022-01-01-failures.csv.zip"
    )
    rows = [
        ("2022-01-01", "S1", "WDC Model A", "2000", source_file),
        ("2022-01-01", "S2", "ST1000", "1000", source_file),
        ("2022-01-01", "S3", "HGST Model", "2000", source_file),
        ("2022-01-01", "S4", None, None, source_file),
    ]
    return spark.createDataFrame(rows, SOURCE_SCHEMA)


def write_source_zip(path: Path, csv_text: str) -> None:
    """Create one real CSV member plus an ignored AppleDouble member."""

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(path.name.removesuffix(".zip"), csv_text)
        archive.writestr("__MACOSX/._ignored.csv", "metadata")


def test_discover_zip_archives_rejects_empty_directory(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="No ZIP files"):
        drive_functions.discover_zip_archives(tmp_path)


def test_read_zipped_csvs_preserves_archive_and_source_metadata(
    spark: SparkSession, tmp_path: Path
) -> None:
    archive_path = tmp_path / "hard-drive-2022-01-01-failures.csv.zip"
    write_source_zip(
        archive_path,
        "date,serial_number,model,capacity_bytes,failure\n"
        "2022-01-01,S1,WDC Model A,2000,1\n",
    )

    loaded = drive_functions.read_zipped_csvs(spark, tmp_path)
    row = loaded.first()

    assert row.serial_number == "S1"
    assert row._source_file.endswith(archive_path.name)
    assert archive_path.exists()
    assert zipfile.is_zipfile(archive_path)
    assert list(tmp_path.glob("*.csv")) == []


def test_add_source_file_uses_ingestion_metadata(source_drives) -> None:
    enriched = drive_functions.add_source_file(source_drives)
    row = enriched.first()
    assert row.source_file.endswith(
        "hard-drive-2022-01-01-failures.csv.zip"
    )
    assert "_source_file" not in enriched.columns


def test_add_source_file_falls_back_to_input_file_name(
    spark: SparkSession, tmp_path: Path
) -> None:
    csv_path = tmp_path / "sample.csv"
    csv_path.write_text("model\nWDC Model\n", encoding="utf-8")
    source = spark.read.option("header", True).csv(str(csv_path))

    row = drive_functions.add_source_file(source).first()
    assert row.source_file.endswith("sample.csv")


def test_add_file_date_returns_date_type(source_drives) -> None:
    with_source = drive_functions.add_source_file(source_drives)
    row = drive_functions.add_file_date(with_source).first()
    assert row.file_date == dt.date(2022, 1, 1)
    assert dict(
        drive_functions.add_file_date(with_source).dtypes
    )["file_date"] == "date"


def test_add_brand_splits_only_models_containing_space(
    source_drives,
) -> None:
    rows = {
        row.model: row.brand
        for row in drive_functions.add_brand(source_drives).collect()
    }
    assert rows["WDC Model A"] == "WDC"
    assert rows["HGST Model"] == "HGST"
    assert rows["ST1000"] == "unknown"
    assert rows[None] == "unknown"


def test_model_storage_rankings_use_dense_capacity_order(
    source_drives,
) -> None:
    rankings = {
        row.model: (row.model_capacity_bytes, row.storage_ranking)
        for row in drive_functions.build_model_storage_rankings(
            source_drives
        ).collect()
    }
    assert rankings["WDC Model A"] == (2000, 1)
    assert rankings["HGST Model"] == (2000, 1)
    assert rankings["ST1000"] == (1000, 2)
    assert None not in rankings


def test_add_storage_ranking_joins_to_every_matching_row(
    source_drives,
) -> None:
    rows = {
        row.serial_number: row
        for row in drive_functions.add_storage_ranking(
            source_drives
        ).collect()
    }
    assert rows["S1"].storage_ranking == 1
    assert rows["S2"].storage_ranking == 2
    assert rows["S4"].storage_ranking is None
    assert dict(
        drive_functions.add_storage_ranking(source_drives).dtypes
    )["capacity_bytes"] == "bigint"


def test_primary_key_is_stable_and_unique_for_snapshot_drive(
    source_drives,
) -> None:
    first = drive_functions.add_primary_key(source_drives)
    keys = {
        row.serial_number: row.primary_key for row in first.collect()
    }
    repeated = {
        row.serial_number: row.primary_key
        for row in drive_functions.add_primary_key(source_drives).collect()
    }
    assert keys == repeated
    assert len(set(keys.values())) == len(keys)
    assert all(len(value) == 64 for value in keys.values())


def test_complete_transform_adds_all_requested_columns(
    source_drives,
) -> None:
    enriched = drive_functions.transform_drive_failures(source_drives)
    assert {
        "source_file",
        "file_date",
        "brand",
        "storage_ranking",
        "primary_key",
    }.issubset(enriched.columns)

    plan = enriched._jdf.queryExecution().executedPlan().toString()
    assert "PythonUDF" not in plan
    assert "BatchEvalPython" not in plan


def test_invalid_row_limit_returns_usage_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert drive_functions.cli(["--rows", "0"]) == 2
    assert "--rows must be at least 1" in capsys.readouterr().err


def test_cli_reports_missing_data(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    class FakeSpark:
        def stop(self) -> None:
            pass

    monkeypatch.setattr(
        drive_functions, "create_spark_session", lambda **_: FakeSpark()
    )
    status = drive_functions.cli(["--data-dir", str(tmp_path)])
    assert status == 1
    assert "No ZIP files" in capsys.readouterr().err


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
