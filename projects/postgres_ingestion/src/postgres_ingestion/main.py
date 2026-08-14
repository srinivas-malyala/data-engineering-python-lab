"""Create the exercise schema and ingest its three CSV files into PostgreSQL."""

from __future__ import annotations

import csv
import os
import sys
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Callable, Iterable, Sequence

import psycopg2
from psycopg2.extras import execute_values


PROJECT_DIR = Path(__file__).resolve().parents[2]
BASE_DIR = PROJECT_DIR
DATA_DIR = BASE_DIR / "data"
DDL_PATH = DATA_DIR / "ddlstatements.sql"
DATE_FORMAT = "%Y/%m/%d"

ACCOUNT_HEADERS = (
    "customer_id",
    "first_name",
    "last_name",
    "address_1",
    "address_2",
    "city",
    "state",
    "zip_code",
    "join_date",
)
PRODUCT_HEADERS = (
    "product_id",
    "product_code",
    "product_description",
)
TRANSACTION_HEADERS = (
    "transaction_id",
    "transaction_date",
    "product_id",
    "product_code",
    "product_description",
    "quantity",
    "account_id",
)


class DataLoadError(Exception):
    """Raised when source data cannot be validated or ingested."""


@dataclass(frozen=True)
class LoadResult:
    """Inserted or updated row counts for the three source files."""

    accounts: int
    products: int
    transactions: int


def connection_parameters() -> dict[str, object]:
    """Return Docker-friendly PostgreSQL settings with environment overrides."""

    try:
        port = int(os.getenv("POSTGRES_PORT", "5432"))
    except ValueError as exc:
        raise DataLoadError("POSTGRES_PORT must be an integer") from exc

    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": port,
        "database": os.getenv("POSTGRES_DB", "postgres"),
        "user": os.getenv("POSTGRES_USER", "postgres"),
        "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    }


def connect_database():
    """Connect through psycopg2 using the configured PostgreSQL settings."""

    return psycopg2.connect(**connection_parameters())


def execute_ddl(cursor, ddl_path: Path = DDL_PATH) -> None:
    """Execute the complete DDL script in the current transaction."""

    try:
        ddl = ddl_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise DataLoadError(f"Could not read DDL script {ddl_path}: {exc}") from exc
    if not ddl.strip():
        raise DataLoadError(f"DDL script is empty: {ddl_path}")
    cursor.execute(ddl)


def _parse_date(value: str, source: Path, row_number: int, field: str) -> date:
    try:
        return datetime.strptime(value, DATE_FORMAT).date()
    except ValueError as exc:
        raise DataLoadError(
            f"{source}:{row_number} has invalid {field} {value!r}; "
            f"expected YYYY/MM/DD"
        ) from exc


def _parse_positive_int(
    value: str,
    source: Path,
    row_number: int,
    field: str,
) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise DataLoadError(
            f"{source}:{row_number} has invalid integer {field}={value!r}"
        ) from exc
    if parsed <= 0:
        raise DataLoadError(
            f"{source}:{row_number} requires positive {field}; got {parsed}"
        )
    return parsed


def read_csv_rows(
    source: Path,
    expected_headers: Sequence[str],
) -> list[dict[str, str]]:
    """Read and normalize one CSV while enforcing its expected schema."""

    try:
        with source.open("r", encoding="utf-8-sig", newline="") as input_file:
            reader = csv.DictReader(input_file, skipinitialspace=True)
            actual_headers = tuple(reader.fieldnames or ())
            if actual_headers != tuple(expected_headers):
                raise DataLoadError(
                    f"{source} headers are {actual_headers}; "
                    f"expected {tuple(expected_headers)}"
                )

            rows: list[dict[str, str]] = []
            for row_number, row in enumerate(reader, start=2):
                if None in row:
                    raise DataLoadError(
                        f"{source}:{row_number} has more values than headers"
                    )
                normalized = {
                    key: (value.strip() if value is not None else "")
                    for key, value in row.items()
                }
                if not any(normalized.values()):
                    continue
                normalized["_row_number"] = str(row_number)
                rows.append(normalized)
            return rows
    except DataLoadError:
        raise
    except (csv.Error, OSError, UnicodeError) as exc:
        raise DataLoadError(f"Could not read CSV {source}: {exc}") from exc


def parse_accounts(source: Path) -> list[tuple[object, ...]]:
    records: list[tuple[object, ...]] = []
    for row in read_csv_rows(source, ACCOUNT_HEADERS):
        row_number = int(row.pop("_row_number"))
        required_text = (
            "first_name",
            "last_name",
            "address_1",
            "city",
            "state",
            "zip_code",
        )
        for field in required_text:
            if not row[field]:
                raise DataLoadError(
                    f"{source}:{row_number} requires non-empty {field}"
                )
        records.append(
            (
                _parse_positive_int(
                    row["customer_id"], source, row_number, "customer_id"
                ),
                row["first_name"],
                row["last_name"],
                row["address_1"],
                row["address_2"] or None,
                row["city"],
                row["state"],
                row["zip_code"],
                _parse_date(row["join_date"], source, row_number, "join_date"),
            )
        )
    return records


def parse_products(source: Path) -> list[tuple[object, ...]]:
    records: list[tuple[object, ...]] = []
    for row in read_csv_rows(source, PRODUCT_HEADERS):
        row_number = int(row.pop("_row_number"))
        if not row["product_code"] or not row["product_description"]:
            raise DataLoadError(
                f"{source}:{row_number} requires product code and description"
            )
        records.append(
            (
                _parse_positive_int(
                    row["product_id"], source, row_number, "product_id"
                ),
                row["product_code"],
                row["product_description"],
            )
        )
    return records


def parse_transactions(source: Path) -> list[tuple[object, ...]]:
    records: list[tuple[object, ...]] = []
    for row in read_csv_rows(source, TRANSACTION_HEADERS):
        row_number = int(row.pop("_row_number"))
        required_text = (
            "transaction_id",
            "product_code",
            "product_description",
        )
        for field in required_text:
            if not row[field]:
                raise DataLoadError(
                    f"{source}:{row_number} requires non-empty {field}"
                )
        records.append(
            (
                row["transaction_id"],
                _parse_date(
                    row["transaction_date"],
                    source,
                    row_number,
                    "transaction_date",
                ),
                _parse_positive_int(
                    row["product_id"], source, row_number, "product_id"
                ),
                row["product_code"],
                row["product_description"],
                _parse_positive_int(
                    row["quantity"], source, row_number, "quantity"
                ),
                _parse_positive_int(
                    row["account_id"], source, row_number, "account_id"
                ),
            )
        )
    return records


def validate_references(
    accounts: Iterable[tuple[object, ...]],
    products: Iterable[tuple[object, ...]],
    transactions: Iterable[tuple[object, ...]],
) -> None:
    """Validate transaction foreign keys and duplicated product snapshots."""

    account_ids = {record[0] for record in accounts}
    product_by_id = {
        record[0]: (record[1], record[2])
        for record in products
    }
    for transaction in transactions:
        transaction_id = transaction[0]
        product_id = transaction[2]
        product_snapshot = (transaction[3], transaction[4])
        account_id = transaction[6]

        if account_id not in account_ids:
            raise DataLoadError(
                f"Transaction {transaction_id!r} references missing "
                f"account_id {account_id}"
            )
        if product_id not in product_by_id:
            raise DataLoadError(
                f"Transaction {transaction_id!r} references missing "
                f"product_id {product_id}"
            )
        if product_snapshot != product_by_id[product_id]:
            raise DataLoadError(
                f"Transaction {transaction_id!r} product code/description "
                f"does not match product_id {product_id}"
            )


def _upsert(
    cursor,
    statement: str,
    records: Sequence[tuple[object, ...]],
) -> None:
    if records:
        execute_values(cursor, statement, records, page_size=1000)


def load_all_data(cursor, data_dir: Path = DATA_DIR) -> LoadResult:
    """Parse, validate, and upsert all three CSV files in dependency order."""

    accounts = parse_accounts(data_dir / "accounts.csv")
    products = parse_products(data_dir / "products.csv")
    transactions = parse_transactions(data_dir / "transactions.csv")
    validate_references(accounts, products, transactions)

    _upsert(
        cursor,
        """
        INSERT INTO account (
            customer_id, first_name, last_name, address_1, address_2,
            city, state, zip_code, join_date
        ) VALUES %s
        ON CONFLICT (customer_id) DO UPDATE SET
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            address_1 = EXCLUDED.address_1,
            address_2 = EXCLUDED.address_2,
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            zip_code = EXCLUDED.zip_code,
            join_date = EXCLUDED.join_date
        """,
        accounts,
    )
    _upsert(
        cursor,
        """
        INSERT INTO product (
            product_id, product_code, product_description
        ) VALUES %s
        ON CONFLICT (product_id) DO UPDATE SET
            product_code = EXCLUDED.product_code,
            product_description = EXCLUDED.product_description
        """,
        products,
    )
    _upsert(
        cursor,
        """
        INSERT INTO transactions (
            transaction_id, transaction_date, product_id, product_code,
            product_description, quantity, account_id
        ) VALUES %s
        ON CONFLICT (transaction_id) DO UPDATE SET
            transaction_date = EXCLUDED.transaction_date,
            product_id = EXCLUDED.product_id,
            product_code = EXCLUDED.product_code,
            product_description = EXCLUDED.product_description,
            quantity = EXCLUDED.quantity,
            account_id = EXCLUDED.account_id
        """,
        transactions,
    )
    return LoadResult(
        accounts=len(accounts),
        products=len(products),
        transactions=len(transactions),
    )


def run(
    connection_factory: Callable[[], object] = connect_database,
) -> LoadResult:
    """Execute DDL and ingestion in one transaction, then close the connection."""

    connection = connection_factory()
    try:
        with connection:
            with connection.cursor() as cursor:
                execute_ddl(cursor)
                result = load_all_data(cursor)
        return result
    finally:
        connection.close()


def main() -> int:
    try:
        result = run()
    except (DataLoadError, psycopg2.Error, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        "PostgreSQL load complete: "
        f"{result.accounts} account(s), "
        f"{result.products} product(s), "
        f"{result.transactions} transaction(s)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
