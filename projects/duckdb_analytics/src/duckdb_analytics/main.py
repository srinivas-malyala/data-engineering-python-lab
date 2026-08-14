"""Load Washington electric-vehicle data and analyze it with DuckDB."""

from __future__ import annotations

import argparse
import csv
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

import duckdb


PROJECT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_DATA_DIR = PROJECT_DIR / "data"
DEFAULT_DATABASE = PROJECT_DIR / "electric_vehicles.duckdb"
DEFAULT_PARQUET_DIR = PROJECT_DIR / "reports" / "cars_by_model_year"
DEFAULT_DDL_PATH = PROJECT_DIR / "schema.sql"
TABLE_NAME = "electric_vehicles"

CSV_COLUMNS = (
    "VIN (1-10)",
    "County",
    "City",
    "State",
    "Postal Code",
    "Model Year",
    "Make",
    "Model",
    "Electric Vehicle Type",
    "Clean Alternative Fuel Vehicle (CAFV) Eligibility",
    "Electric Range",
    "Base MSRP",
    "Legislative District",
    "DOL Vehicle ID",
    "Vehicle Location",
    "Electric Utility",
    "2020 Census Tract",
)


@dataclass(frozen=True)
class AnalyticsResults:
    """Materialized analytics and generated Parquet file paths."""

    cars_per_city: list[tuple[str, int]]
    top_three_vehicles: list[tuple[str, str, int]]
    popular_vehicle_by_postal_code: list[
        tuple[str, str, str, int]
    ]
    model_year_counts: list[tuple[int, int]]
    parquet_files: list[Path]


def connect_database(database_path: Path | str) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB database, creating its parent directory if necessary."""

    if str(database_path) != ":memory:":
        path = Path(database_path).resolve()
        path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(path))
    return duckdb.connect(":memory:")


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


def validate_csv_header(csv_path: Path) -> None:
    """Fail before mutation when the source header is not the expected schema."""

    with csv_path.open(newline="", encoding="utf-8-sig") as handle:
        header = next(csv.reader(handle), None)
    if tuple(header or ()) != CSV_COLUMNS:
        raise ValueError(
            f"Unexpected CSV header in {csv_path.name}; expected "
            f"{len(CSV_COLUMNS)} columns in the documented order"
        )


def create_table(
    connection: duckdb.DuckDBPyConnection,
    ddl_path: Path = DEFAULT_DDL_PATH,
) -> None:
    """Execute the versioned table and index DDL."""

    connection.execute(ddl_path.read_text(encoding="utf-8"))


def load_csv(
    connection: duckdb.DuckDBPyConnection,
    csv_path: Path,
) -> int:
    """Transactionally replace table contents from the typed CSV projection."""

    validate_csv_header(csv_path)
    insert_sql = f"""
        INSERT INTO {TABLE_NAME}
        SELECT
            "VIN (1-10)",
            "County",
            "City",
            "State",
            "Postal Code",
            CAST("Model Year" AS SMALLINT),
            "Make",
            NULLIF("Model", ''),
            "Electric Vehicle Type",
            "Clean Alternative Fuel Vehicle (CAFV) Eligibility",
            CAST("Electric Range" AS INTEGER),
            CAST("Base MSRP" AS INTEGER),
            CAST(NULLIF("Legislative District", '') AS SMALLINT),
            CAST("DOL Vehicle ID" AS BIGINT),
            NULLIF("Vehicle Location", ''),
            NULLIF("Electric Utility", ''),
            NULLIF("2020 Census Tract", '')
        FROM read_csv(
            ?,
            header = true,
            all_varchar = true,
            nullstr = ''
        )
    """

    connection.execute("BEGIN TRANSACTION")
    try:
        connection.execute(f"DELETE FROM {TABLE_NAME}")
        connection.execute(insert_sql, [str(csv_path.resolve())])
        row_count = connection.execute(
            f"SELECT count(*) FROM {TABLE_NAME}"
        ).fetchone()[0]
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    return row_count


def count_cars_per_city(
    connection: duckdb.DuckDBPyConnection,
) -> list[tuple[str, int]]:
    """Count electric vehicles by city, largest count first."""

    return connection.execute(
        f"""
        SELECT city, count(*)::BIGINT AS vehicle_count
        FROM {TABLE_NAME}
        GROUP BY city
        ORDER BY vehicle_count DESC, city
        """
    ).fetchall()


def top_three_popular_vehicles(
    connection: duckdb.DuckDBPyConnection,
) -> list[tuple[str, str, int]]:
    """Return the three most frequent make/model combinations."""

    return connection.execute(
        f"""
        SELECT make, model, count(*)::BIGINT AS vehicle_count
        FROM {TABLE_NAME}
        WHERE model IS NOT NULL
        GROUP BY make, model
        ORDER BY vehicle_count DESC, make, model
        LIMIT 3
        """
    ).fetchall()


def most_popular_vehicle_by_postal_code(
    connection: duckdb.DuckDBPyConnection,
) -> list[tuple[str, str, str, int]]:
    """Return one deterministic most-popular make/model per postal code."""

    return connection.execute(
        f"""
        WITH vehicle_counts AS (
            SELECT
                postal_code,
                make,
                model,
                count(*)::BIGINT AS vehicle_count
            FROM {TABLE_NAME}
            WHERE model IS NOT NULL
            GROUP BY postal_code, make, model
        ),
        ranked AS (
            SELECT
                *,
                row_number() OVER (
                    PARTITION BY postal_code
                    ORDER BY vehicle_count DESC, make, model
                ) AS popularity_rank
            FROM vehicle_counts
        )
        SELECT postal_code, make, model, vehicle_count
        FROM ranked
        WHERE popularity_rank = 1
        ORDER BY postal_code
        """
    ).fetchall()


def count_cars_by_model_year(
    connection: duckdb.DuckDBPyConnection,
) -> list[tuple[int, int]]:
    """Count electric vehicles by model year."""

    return connection.execute(
        f"""
        SELECT model_year, count(*)::BIGINT AS vehicle_count
        FROM {TABLE_NAME}
        GROUP BY model_year
        ORDER BY model_year
        """
    ).fetchall()


def _quote_sql_string(value: str) -> str:
    """Quote a local path for a DuckDB COPY statement."""

    return "'" + value.replace("'", "''") + "'"


def write_model_year_parquet(
    connection: duckdb.DuckDBPyConnection,
    output_dir: Path,
) -> list[Path]:
    """Write model-year counts as Hive-style year-partitioned Parquet."""

    destination = output_dir.resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        shutil.rmtree(destination)

    connection.execute(
        f"""
        COPY (
            SELECT
                model_year,
                count(*)::BIGINT AS vehicle_count
            FROM {TABLE_NAME}
            GROUP BY model_year
        )
        TO {_quote_sql_string(str(destination))}
        (
            FORMAT PARQUET,
            PARTITION_BY (model_year)
        )
        """
    )

    parquet_files = sorted(destination.glob("model_year=*/*.parquet"))
    if not parquet_files:
        raise RuntimeError(
            f"DuckDB did not create partitioned Parquet files in {destination}"
        )
    return parquet_files


def run_analytics(
    connection: duckdb.DuckDBPyConnection,
    parquet_dir: Path,
) -> AnalyticsResults:
    """Run every requested analytic and publish the partitioned result."""

    return AnalyticsResults(
        cars_per_city=count_cars_per_city(connection),
        top_three_vehicles=top_three_popular_vehicles(connection),
        popular_vehicle_by_postal_code=(
            most_popular_vehicle_by_postal_code(connection)
        ),
        model_year_counts=count_cars_by_model_year(connection),
        parquet_files=write_model_year_parquet(
            connection, parquet_dir
        ),
    )


def run_pipeline(
    database_path: Path | str,
    csv_path: Path,
    parquet_dir: Path,
) -> tuple[int, AnalyticsResults]:
    """Create schema, load the CSV, calculate analytics, and close DuckDB."""

    connection = connect_database(database_path)
    try:
        create_table(connection)
        row_count = load_csv(connection, csv_path)
        results = run_analytics(connection, parquet_dir)
        return row_count, results
    finally:
        connection.close()


def _print_rows(
    title: str,
    headers: Sequence[str],
    rows: Sequence[Sequence[object]],
    limit: int | None = None,
) -> None:
    """Print a compact pipe-delimited result table."""

    displayed = rows if limit is None else rows[:limit]
    print(f"\n{title}")
    print(" | ".join(headers))
    for row in displayed:
        print(" | ".join("" if value is None else str(value) for value in row))
    if limit is not None and len(rows) > limit:
        print(f"... {len(rows) - limit} additional rows")


def build_parser() -> argparse.ArgumentParser:
    """Create the command-line parser."""

    parser = argparse.ArgumentParser(
        description="Load and analyze Washington EV data with DuckDB."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory containing the source CSV (default: ./data).",
    )
    parser.add_argument(
        "--database",
        type=Path,
        default=DEFAULT_DATABASE,
        help="DuckDB database path (default: ./electric_vehicles.duckdb).",
    )
    parser.add_argument(
        "--parquet-dir",
        type=Path,
        default=DEFAULT_PARQUET_DIR,
        help="Partitioned Parquet output directory.",
    )
    parser.add_argument(
        "--city-preview",
        type=int,
        default=20,
        help="City counts to print (default: 20).",
    )
    parser.add_argument(
        "--postal-preview",
        type=int,
        default=10,
        help="Postal-code winners to print (default: 10).",
    )
    return parser


def cli(argv: Sequence[str] | None = None) -> int:
    """Run the complete exercise and return a conventional status code."""

    args = build_parser().parse_args(argv)
    if args.city_preview < 0 or args.postal_preview < 0:
        print(
            "Error: preview values cannot be negative",
            file=sys.stderr,
        )
        return 2

    try:
        csv_path = discover_csv(args.data_dir)
        row_count, results = run_pipeline(
            args.database, csv_path, args.parquet_dir
        )
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    print(f"Loaded {row_count} electric vehicles from {csv_path.name}.")
    _print_rows(
        "Electric cars per city",
        ("city", "vehicle_count"),
        results.cars_per_city,
        args.city_preview,
    )
    _print_rows(
        "Top 3 electric vehicles",
        ("make", "model", "vehicle_count"),
        results.top_three_vehicles,
    )
    _print_rows(
        "Most popular electric vehicle by postal code",
        ("postal_code", "make", "model", "vehicle_count"),
        results.popular_vehicle_by_postal_code,
        args.postal_preview,
    )
    _print_rows(
        "Electric cars by model year",
        ("model_year", "vehicle_count"),
        results.model_year_counts,
    )
    print(
        f"\nWrote {len(results.parquet_files)} Parquet partitions to "
        f"{args.parquet_dir.resolve()}"
    )
    return 0


def main() -> None:
    """CLI entry point."""

    raise SystemExit(cli())


if __name__ == "__main__":
    main()
