"""Unit and local integration tests for the DuckDB EV exercise."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

import duckdb
import pytest

import duckdb_analytics.main as ev


def source_row(
    dol_vehicle_id: int,
    city: str,
    postal_code: str,
    model_year: int,
    make: str,
    model: str,
) -> dict[str, object]:
    """Build one complete CSV fixture row."""

    return {
        "VIN (1-10)": f"VIN{dol_vehicle_id:07d}"[:10],
        "County": "Test County",
        "City": city,
        "State": "WA",
        "Postal Code": postal_code,
        "Model Year": model_year,
        "Make": make,
        "Model": model,
        "Electric Vehicle Type": "Battery Electric Vehicle (BEV)",
        "Clean Alternative Fuel Vehicle (CAFV) Eligibility": (
            "Clean Alternative Fuel Vehicle Eligible"
        ),
        "Electric Range": 200,
        "Base MSRP": 0,
        "Legislative District": 1,
        "DOL Vehicle ID": dol_vehicle_id,
        "Vehicle Location": "POINT (-122.3 47.6)",
        "Electric Utility": "TEST UTILITY",
        "2020 Census Tract": "53033000100",
    }


@pytest.fixture()
def source_rows() -> list[dict[str, object]]:
    """Return data with deterministic city, vehicle, postal, and year winners."""

    return [
        source_row(1, "Seattle", "98101", 2020, "TESLA", "MODEL 3"),
        source_row(2, "Seattle", "98101", 2020, "TESLA", "MODEL 3"),
        source_row(3, "Tacoma", "98402", 2021, "NISSAN", "LEAF"),
        source_row(4, "Seattle", "98101", 2021, "TESLA", "MODEL Y"),
        source_row(5, "Tacoma", "98402", 2021, "NISSAN", "LEAF"),
        source_row(6, "Bellevue", "98004", 2020, "TESLA", "MODEL 3"),
        source_row(
            7, "Bellevue", "98004", 2022, "FORD", "MUSTANG MACH-E"
        ),
    ]


def write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    """Write an exact-schema CSV test fixture."""

    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=ev.CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


@pytest.fixture()
def csv_path(tmp_path: Path, source_rows) -> Path:
    path = tmp_path / "Electric_Vehicle_Population_Data.csv"
    write_csv(path, source_rows)
    return path


@pytest.fixture()
def connection(
    csv_path: Path,
) -> duckdb.DuckDBPyConnection:
    database = ev.connect_database(":memory:")
    ev.create_table(database)
    ev.load_csv(database, csv_path)
    yield database
    database.close()


def test_discover_csv_requires_exactly_one_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="found 0"):
        ev.discover_csv(tmp_path)
    (tmp_path / "one.csv").write_text("a\n1\n", encoding="utf-8")
    (tmp_path / "two.csv").write_text("a\n2\n", encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="found 2"):
        ev.discover_csv(tmp_path)


def test_ddl_uses_typed_columns_constraints_and_indexes(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    types = {
        row[0]: row[1]
        for row in connection.execute(
            "DESCRIBE electric_vehicles"
        ).fetchall()
    }
    assert types["model_year"] == "SMALLINT"
    assert types["electric_range"] == "INTEGER"
    assert types["dol_vehicle_id"] == "BIGINT"
    assert types["postal_code"] == "VARCHAR"
    assert types["census_tract_2020"] == "VARCHAR"

    index_count = connection.execute(
        """
        SELECT count(*)
        FROM duckdb_indexes()
        WHERE table_name = 'electric_vehicles'
        """
    ).fetchone()[0]
    assert index_count == 4


def test_load_csv_is_typed_and_idempotent(
    connection: duckdb.DuckDBPyConnection,
    csv_path: Path,
) -> None:
    assert ev.load_csv(connection, csv_path) == 7
    assert ev.load_csv(connection, csv_path) == 7
    row = connection.execute(
        """
        SELECT postal_code, model_year, dol_vehicle_id
        FROM electric_vehicles
        WHERE dol_vehicle_id = 1
        """
    ).fetchone()
    assert row == ("98101", 2020, 1)


def test_invalid_header_fails_before_existing_data_is_deleted(
    connection: duckdb.DuckDBPyConnection,
    tmp_path: Path,
) -> None:
    invalid = tmp_path / "invalid.csv"
    invalid.write_text("wrong,header\n1,2\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Unexpected CSV header"):
        ev.load_csv(connection, invalid)
    assert connection.execute(
        "SELECT count(*) FROM electric_vehicles"
    ).fetchone()[0] == 7


def test_constraint_failure_rolls_back_replacement(
    connection: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    source_rows: list[dict[str, object]],
) -> None:
    invalid = tmp_path / "duplicate.csv"
    duplicate_rows = source_rows[:2]
    duplicate_rows[1] = dict(duplicate_rows[1], **{"DOL Vehicle ID": 1})
    write_csv(invalid, duplicate_rows)

    with pytest.raises(duckdb.ConstraintException):
        ev.load_csv(connection, invalid)
    assert connection.execute(
        "SELECT count(*) FROM electric_vehicles"
    ).fetchone()[0] == 7


def test_count_cars_per_city(connection) -> None:
    assert ev.count_cars_per_city(connection) == [
        ("Seattle", 3),
        ("Bellevue", 2),
        ("Tacoma", 2),
    ]


def test_top_three_popular_vehicles(connection) -> None:
    assert ev.top_three_popular_vehicles(connection) == [
        ("TESLA", "MODEL 3", 3),
        ("NISSAN", "LEAF", 2),
        ("FORD", "MUSTANG MACH-E", 1),
    ]


def test_most_popular_vehicle_by_postal_code(connection) -> None:
    assert ev.most_popular_vehicle_by_postal_code(connection) == [
        ("98004", "FORD", "MUSTANG MACH-E", 1),
        ("98101", "TESLA", "MODEL 3", 2),
        ("98402", "NISSAN", "LEAF", 2),
    ]


def test_count_cars_by_model_year(connection) -> None:
    assert ev.count_cars_by_model_year(connection) == [
        (2020, 3),
        (2021, 3),
        (2022, 1),
    ]


def test_partitioned_parquet_round_trips_year_counts(
    connection: duckdb.DuckDBPyConnection,
    tmp_path: Path,
) -> None:
    output_dir = tmp_path / "reports" / "cars_by_model_year"
    paths = ev.write_model_year_parquet(connection, output_dir)

    assert {path.parent.name for path in paths} == {
        "model_year=2020",
        "model_year=2021",
        "model_year=2022",
    }
    rows = connection.execute(
        """
        SELECT model_year, vehicle_count
        FROM read_parquet(?, hive_partitioning = true)
        ORDER BY model_year
        """,
        [str(output_dir / "**" / "*.parquet")],
    ).fetchall()
    assert rows == [(2020, 3), (2021, 3), (2022, 1)]


def test_run_pipeline_closes_database_and_returns_all_results(
    csv_path: Path,
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "ev.duckdb"
    row_count, results = ev.run_pipeline(
        database_path, csv_path, tmp_path / "parquet"
    )
    assert row_count == 7
    assert len(results.parquet_files) == 3

    reopened = duckdb.connect(str(database_path))
    try:
        assert reopened.execute(
            "SELECT count(*) FROM electric_vehicles"
        ).fetchone()[0] == 7
    finally:
        reopened.close()


def test_cli_rejects_negative_preview(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert ev.cli(["--postal-preview", "-1"]) == 2
    assert "cannot be negative" in capsys.readouterr().err
    assert ev.cli(["--city-preview", "-1"]) == 2


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
