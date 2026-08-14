# PostgreSQL CSV Modeling and Ingestion

This exercise models three CSV files as PostgreSQL tables, applies DDL through
`psycopg2`, validates source relationships, and upserts every CSV row.

## Source files

| CSV | Rows | Table | Primary key |
| --- | ---: | --- | --- |
| `data/accounts.csv` | 2 | `account` | `customer_id` |
| `data/products.csv` | 2 | `product` | `product_id` |
| `data/transactions.csv` | 2 | `transactions` | `transaction_id` |

The CSV profiler found:

- integer account, product, quantity, and foreign-key fields;
- `YYYY/MM/DD` dates;
- five-digit ZIP codes that must remain text to preserve leading zeros;
- two-character product codes such as `01` that must remain text;
- one nullable `address_2`;
- unique primary-key candidates in every file;
- complete transaction references to accounts and products;
- duplicated product code and description values in transactions that match
  the authoritative product rows.

## Project files

```text
postgres_ingestion/
├── data/
│   ├── accounts.csv
│   ├── products.csv
│   ├── transactions.csv
│   └── ddlstatements.sql
├── src/
│   └── postgres_ingestion/
│       ├── __init__.py
│       ├── __main__.py
│       └── main.py
├── tests/
│   └── test_main.py
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── pyproject.toml
├── requirements.txt
└── README.md
```

## Database model

### `account`

Stores customer identity, address, ZIP code, and join date.

Important choices:

- `customer_id INTEGER PRIMARY KEY`
- names and addresses use bounded `VARCHAR`
- `address_2` is nullable
- `zip_code VARCHAR(10)` supports ZIP and ZIP+4 without losing leading zeros
- `join_date DATE`
- positive customer ID and ZIP-format checks

Indexes:

- primary-key index on `customer_id`
- `(last_name, first_name)`
- `zip_code`

### `product`

Stores the authoritative product catalog.

Important choices:

- `product_id INTEGER PRIMARY KEY`
- `product_code VARCHAR(20) UNIQUE`
- `product_description VARCHAR(255)`
- positive product ID check

Product code is text because values such as `01` must not become `1`.

Indexes:

- primary-key index on `product_id`
- unique index created by the `product_code` constraint
- `product_description`

### `transactions`

Stores transaction facts plus the product description snapshot supplied by the
source.

Important choices:

- `transaction_id VARCHAR(64) PRIMARY KEY`
- `transaction_date DATE`
- positive `quantity INTEGER`
- `product_id` references `product(product_id)`
- `account_id` references `account(customer_id)`
- product code and description remain in the table as source snapshots

Foreign keys use `ON UPDATE CASCADE` and `ON DELETE RESTRICT`.

Indexes:

- primary-key index on `transaction_id`
- `product_id`
- `account_id`
- `transaction_date`

## Build

From this `postgres_ingestion/` directory:

```bash
docker build --tag=postgres-ingestion .
```

The image contains Python, `psycopg2-binary`, and pytest.

## Run the loader

Recommended one-off Compose command:

```bash
docker compose run --rm run
```

Compose starts PostgreSQL, waits for its health check, and runs:

```text
python3 -m postgres_ingestion
```

Expected output:

```text
PostgreSQL load complete: 2 account(s), 2 product(s), 2 transaction(s).
```

The exercise's `docker-compose up run` form can also start the named `run`
service, but `docker compose run --rm run` is preferable for a repeatable
one-off loader container.

## Connection configuration

Inside Compose, the database hostname is the service name:

```text
postgres
```

Defaults:

| Environment variable | Default |
| --- | --- |
| `POSTGRES_HOST` | `postgres` |
| `POSTGRES_PORT` | `5432` |
| `POSTGRES_DB` | `postgres` |
| `POSTGRES_USER` | `postgres` |
| `POSTGRES_PASSWORD` | `postgres` |

When running `src/postgres_ingestion/main.py` directly from the host rather than inside Compose, use:

```bash
POSTGRES_HOST=localhost python -m postgres_ingestion
```

Other values can be overridden with the corresponding environment variables.
Do not commit real production passwords.

## Loader workflow

`src/postgres_ingestion/main.py`:

1. reads `data/ddlstatements.sql`;
2. executes the complete DDL through a psycopg2 cursor;
3. reads CSVs with `csv.DictReader(skipinitialspace=True)`;
4. enforces exact expected headers;
5. strips delimiter padding;
6. converts IDs and quantity to positive integers;
7. converts dates to `datetime.date`;
8. preserves product codes and ZIP codes as text;
9. converts blank secondary addresses to SQL `NULL`;
10. validates account and product references before database writes;
11. checks each transaction's product snapshot against `products.csv`;
12. upserts accounts, products, and transactions in dependency order;
13. commits DDL and all inserts in one transaction;
14. rolls back automatically on failure and closes the connection.

The upserts make the loader safe to rerun. Existing primary-key rows are
updated, not duplicated.

## Run tests

Inside the existing project environment:

```bash
python -m pytest -v tests/test_main.py
```

Inside Docker:

```bash
docker compose run --rm test
```

The 16 tests use fake connections/cursors and temporary CSV files. They do not
require a live database.

Coverage includes:

- Docker and localhost connection settings;
- DDL execution;
- padded CSV headers and values;
- ZIP and product-code text preservation;
- date parsing;
- the `account_id` transaction header;
- schema mismatch rejection;
- source-context error messages;
- account and product reference validation;
- product snapshot consistency;
- dependency-order upserts;
- transactional connection cleanup;
- CLI success reporting.

## Verify the live database

Start the database and loader, then run:

```bash
docker compose exec -T postgres psql -U postgres -d postgres
```

Row counts:

```sql
SELECT 'account' AS table_name, count(*) FROM account
UNION ALL
SELECT 'product', count(*) FROM product
UNION ALL
SELECT 'transactions', count(*) FROM transactions
ORDER BY table_name;
```

Primary and foreign keys:

```sql
SELECT conrelid::regclass AS table_name, conname, contype
FROM pg_constraint
WHERE conrelid IN (
    'account'::regclass,
    'product'::regclass,
    'transactions'::regclass
)
AND contype IN ('p', 'f')
ORDER BY conrelid::regclass::text, contype, conname;
```

Indexes:

```sql
SELECT tablename, indexname
FROM pg_indexes
WHERE schemaname = 'public'
AND tablename IN ('account', 'product', 'transactions')
ORDER BY tablename, indexname;
```

## Current verified result

The Docker integration run completed successfully:

```text
account      2
product      2
transactions 2
```

Verified constraints:

- `account_pkey`
- `product_pkey`
- `transactions_pkey`
- `fk_transactions_account`
- `fk_transactions_product`

Ten indexes were verified across the three tables. A second loader execution
left row counts at `2`, `2`, and `2`, confirming idempotency.

## Stop the environment

Stop containers while preserving the local database volume:

```bash
docker compose down
```

Removing volumes destroys the exercise database and should be done only when
that is explicitly intended.
