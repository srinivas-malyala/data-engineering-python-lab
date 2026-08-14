from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

import postgres_ingestion.main as main


class FakeCursor:
    def __init__(self):
        self.executed: list[str] = []
        self.closed = False

    def execute(self, statement):
        self.executed.append(statement)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.closed = True
        return False


class FakeConnection:
    def __init__(self):
        self.cursor_instance = FakeCursor()
        self.closed = False
        self.entered = False

    def cursor(self):
        return self.cursor_instance

    def __enter__(self):
        self.entered = True
        return self

    def __exit__(self, *_args):
        return False

    def close(self):
        self.closed = True


def write_csv(path: Path, contents: str) -> None:
    path.write_text(contents, encoding="utf-8")


def test_connection_defaults_match_docker_compose(monkeypatch):
    for name in (
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ):
        monkeypatch.delenv(name, raising=False)

    assert main.connection_parameters() == {
        "host": "postgres",
        "port": 5432,
        "database": "postgres",
        "user": "postgres",
        "password": "postgres",
    }


def test_connection_parameters_support_localhost_override(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "5433")

    parameters = main.connection_parameters()

    assert parameters["host"] == "localhost"
    assert parameters["port"] == 5433


def test_invalid_port_is_rejected(monkeypatch):
    monkeypatch.setenv("POSTGRES_PORT", "invalid")

    with pytest.raises(main.DataLoadError, match="must be an integer"):
        main.connection_parameters()


def test_execute_ddl_reads_and_executes_complete_script(tmp_path):
    ddl = tmp_path / "schema.sql"
    ddl.write_text("CREATE TABLE example (id INTEGER PRIMARY KEY);", encoding="utf-8")
    cursor = FakeCursor()

    main.execute_ddl(cursor, ddl)

    assert cursor.executed == [
        "CREATE TABLE example (id INTEGER PRIMARY KEY);"
    ]


def test_read_csv_rows_strips_header_and_value_padding(tmp_path):
    source = tmp_path / "products.csv"
    write_csv(
        source,
        "product_id, product_code, product_description\n"
        "345, 01, Widget Medium\n",
    )

    rows = main.read_csv_rows(source, main.PRODUCT_HEADERS)

    assert rows == [
        {
            "product_id": "345",
            "product_code": "01",
            "product_description": "Widget Medium",
            "_row_number": "2",
        }
    ]


def test_parse_accounts_preserves_zip_as_text_and_parses_date(tmp_path):
    source = tmp_path / "accounts.csv"
    write_csv(
        source,
        "customer_id,first_name,last_name,address_1,address_2,"
        "city,state,zip_code,join_date\n"
        "1,Ada,Lovelace,One Main St.,,London,Ohio,01234,2022/01/16\n",
    )

    records = main.parse_accounts(source)

    assert records == [
        (
            1,
            "Ada",
            "Lovelace",
            "One Main St.",
            None,
            "London",
            "Ohio",
            "01234",
            date(2022, 1, 16),
        )
    ]


def test_parse_transactions_uses_account_id_header(tmp_path):
    source = tmp_path / "transactions.csv"
    write_csv(
        source,
        "transaction_id,transaction_date,product_id,product_code,"
        "product_description,quantity,account_id\n"
        "TX-1,2022/06/01,345,01,Widget Medium,5,4321\n",
    )

    records = main.parse_transactions(source)

    assert records == [
        (
            "TX-1",
            date(2022, 6, 1),
            345,
            "01",
            "Widget Medium",
            5,
            4321,
        )
    ]


def test_schema_mismatch_is_rejected(tmp_path):
    source = tmp_path / "products.csv"
    write_csv(source, "wrong,headers\n1,2\n")

    with pytest.raises(main.DataLoadError, match="headers"):
        main.read_csv_rows(source, main.PRODUCT_HEADERS)


def test_invalid_date_has_source_context(tmp_path):
    source = tmp_path / "accounts.csv"
    write_csv(
        source,
        "customer_id,first_name,last_name,address_1,address_2,"
        "city,state,zip_code,join_date\n"
        "1,Ada,Lovelace,One Main St.,,London,Ohio,01234,2022-01-16\n",
    )

    with pytest.raises(main.DataLoadError, match="expected YYYY/MM/DD"):
        main.parse_accounts(source)


def test_validate_references_accepts_matching_source_data():
    accounts = [(4321,)]
    products = [(345, "01", "Widget Medium")]
    transactions = [
        ("TX-1", date(2022, 6, 1), 345, "01", "Widget Medium", 5, 4321)
    ]

    main.validate_references(accounts, products, transactions)


@pytest.mark.parametrize(
    ("transactions", "message"),
    [
        (
            [("TX-1", date.today(), 345, "01", "Widget Medium", 1, 9999)],
            "missing account_id",
        ),
        (
            [("TX-1", date.today(), 999, "01", "Widget Medium", 1, 4321)],
            "missing product_id",
        ),
        (
            [("TX-1", date.today(), 345, "99", "Wrong", 1, 4321)],
            "does not match",
        ),
    ],
)
def test_validate_references_rejects_bad_transactions(transactions, message):
    accounts = [(4321,)]
    products = [(345, "01", "Widget Medium")]

    with pytest.raises(main.DataLoadError, match=message):
        main.validate_references(accounts, products, transactions)


def test_load_all_data_upserts_in_dependency_order(tmp_path, monkeypatch):
    write_csv(
        tmp_path / "accounts.csv",
        "customer_id,first_name,last_name,address_1,address_2,"
        "city,state,zip_code,join_date\n"
        "4321,john,doe,Main St.,,Town,Ohio,50045,2022/01/16\n",
    )
    write_csv(
        tmp_path / "products.csv",
        "product_id,product_code,product_description\n"
        "345,01,Widget Medium\n",
    )
    write_csv(
        tmp_path / "transactions.csv",
        "transaction_id,transaction_date,product_id,product_code,"
        "product_description,quantity,account_id\n"
        "TX-1,2022/06/01,345,01,Widget Medium,5,4321\n",
    )
    calls = []

    def fake_execute_values(cursor, statement, records, page_size):
        calls.append((statement, list(records), page_size))

    monkeypatch.setattr(main, "execute_values", fake_execute_values)

    result = main.load_all_data(FakeCursor(), tmp_path)

    assert result == main.LoadResult(1, 1, 1)
    assert ["INSERT INTO account" in call[0] for call in calls] == [
        True,
        False,
        False,
    ]
    assert "INSERT INTO product" in calls[1][0]
    assert "INSERT INTO transactions" in calls[2][0]
    assert all(call[2] == 1000 for call in calls)


def test_run_closes_connection(monkeypatch):
    connection = FakeConnection()
    expected = main.LoadResult(2, 2, 2)
    monkeypatch.setattr(main, "execute_ddl", lambda cursor: None)
    monkeypatch.setattr(main, "load_all_data", lambda cursor: expected)

    result = main.run(connection_factory=lambda: connection)

    assert result == expected
    assert connection.entered
    assert connection.cursor_instance.closed
    assert connection.closed


def test_main_prints_success(monkeypatch, capsys):
    monkeypatch.setattr(main, "run", lambda: main.LoadResult(2, 2, 2))

    assert main.main() == 0
    assert "2 account(s), 2 product(s), 2 transaction(s)" in (
        capsys.readouterr().out
    )
