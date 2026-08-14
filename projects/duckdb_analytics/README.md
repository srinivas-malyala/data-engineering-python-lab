# Understanding and Using DuckDB

This project loads Washington State electric-vehicle population data into a
typed DuckDB table, calculates four analytics, and publishes model-year counts
as Hive-partitioned Parquet.

The supplied source contains 75,215 rows and 17 columns:

```text
data/Electric_Vehicle_Population_Data.csv
```

## Quick start with Docker

Change to the exercise directory:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/duckdb_analytics
```

Build the image:

```bash
docker build --tag=duckdb-analytics .
```

Run the tests:

```bash
docker compose run --rm test
```

Run the complete pipeline:

```bash
docker compose run --rm run
```

The original exercise command is also supported:

```bash
docker-compose up run
```

With the current Docker Compose plugin:

```bash
docker compose up run
```

For a one-time batch, `docker compose run --rm run` is preferable because it
removes the stopped container automatically.

## Outputs

The default run creates:

```text
electric_vehicles.duckdb
reports/cars_by_model_year/
├── model_year=1999/
│   └── data_0.parquet
├── model_year=2000/
│   └── data_0.parquet
└── ...
```

There are 17 year partitions for the supplied data. Each partition contains
the vehicle count for that model year. DuckDB can reconstruct `model_year`
from the Hive-style directory name.

The CLI also prints:

- electric-vehicle counts per city;
- the top three make/model combinations;
- the most popular make/model in each postal code;
- counts by model year;
- the number and location of generated Parquet files.

## Command-line reference

Show help:

```bash
docker compose run --rm run python -m duckdb_analytics --help
```

Options:

```text
--data-dir PATH        Directory containing exactly one source CSV.
--database PATH        Persistent DuckDB database path.
--parquet-dir PATH     Destination for partitioned Parquet output.
--city-preview N       City result rows printed; default 20.
--postal-preview N     Postal-code winner rows printed; default 10.
```

Example using custom locations:

```bash
docker compose run --rm run python -m duckdb_analytics \
  --database /app/output/vehicles.duckdb \
  --parquet-dir /app/output/model_year_counts \
  --city-preview 10 \
  --postal-preview 5
```

Exit statuses:

| Status | Meaning |
| ---: | --- |
| `0` | Table load, analytics, and Parquet export succeeded. |
| `1` | CSV, schema, constraint, DuckDB, or filesystem failure. |
| `2` | Invalid CLI input, such as a negative preview count. |

## Local execution

Docker is recommended, but the project can run in Python 3.10 or newer:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/duckdb_analytics
python -m pip install -r requirements.txt
python -m duckdb_analytics
```

Run tests locally:

```bash
python -m pytest -v
```

## Schema design

The versioned DDL is in `schema.sql`. It creates `electric_vehicles` and four
indexes.

| Column | DuckDB type | Reason |
| --- | --- | --- |
| `vin_1_10` | `VARCHAR` | Truncated identifier, not a number. |
| `county` | `VARCHAR` | Geographic label. |
| `city` | `VARCHAR` | Geographic label. |
| `state` | `VARCHAR` | Two-character code enforced by a check constraint. |
| `postal_code` | `VARCHAR` | Fixed-width identifier; leading zeros must survive. |
| `model_year` | `SMALLINT` | Four-digit year with a valid-range constraint. |
| `make` | `VARCHAR` | Manufacturer label. |
| `model` | `VARCHAR NULL` | 109 supplied rows have no model. |
| `electric_vehicle_type` | `VARCHAR` | Category description. |
| `cafv_eligibility` | `VARCHAR` | Eligibility description. |
| `electric_range` | `INTEGER` | Nonnegative measured miles. |
| `base_msrp` | `INTEGER` | Nonnegative whole-dollar amount. |
| `legislative_district` | `SMALLINT NULL` | District number; 164 source rows are null. |
| `dol_vehicle_id` | `BIGINT PRIMARY KEY` | Unique authoritative row identifier. |
| `vehicle_location` | `VARCHAR NULL` | WKT point text; 19 source rows are null. |
| `electric_utility` | `VARCHAR NULL` | Utility description; 256 rows are null. |
| `census_tract_2020` | `VARCHAR NULL` | Eleven-digit identifier; leading zeros matter. |

`vehicle_location` remains WKT text so the project does not require DuckDB's
optional spatial extension or a network-time extension installation.

The DDL applies:

- primary-key uniqueness to `dol_vehicle_id`;
- valid lengths and patterns to state, postal code, VIN, and census tract;
- sensible ranges to year, electric range, MSRP, and district;
- indexes on city, make/model, postal code, and model year.

## CSV ingestion

`load_csv()` first checks that the CSV header exactly matches the documented
17-column source schema. DuckDB then reads the CSV with `all_varchar = true`,
preventing automatic inference from stripping leading zeros from postal codes
or census tracts.

The `INSERT ... SELECT` projection explicitly casts:

- `Model Year` to `SMALLINT`;
- `Electric Range` and `Base MSRP` to `INTEGER`;
- `Legislative District` to nullable `SMALLINT`;
- `DOL Vehicle ID` to `BIGINT`.

Empty values in the four nullable fields become SQL `NULL`.

Loading is transactional and idempotent:

1. validate the source header;
2. begin a transaction;
3. delete the previous table contents;
4. insert and cast the entire source;
5. verify the loaded row count;
6. commit.

Any cast or constraint failure rolls back the replacement, preserving the last
valid table contents.

## Analytics definitions

### Electric cars per city

```sql
SELECT city, count(*) AS vehicle_count
FROM electric_vehicles
GROUP BY city
ORDER BY vehicle_count DESC, city;
```

The supplied data's leading cities are:

| City | Vehicles |
| --- | ---: |
| Seattle | 13,714 |
| Bellevue | 4,026 |
| Redmond | 2,848 |
| Vancouver | 2,841 |
| Kirkland | 2,522 |

City labels are grouped exactly as supplied. The dataset includes a small
number of records outside Washington, and identical city names across states
are not merged with additional geographic normalization.

### Top three popular electric vehicles

Popularity is based on the `make` and `model` combination. Null models are
excluded, and ties are resolved deterministically by make and model:

| Rank | Make | Model | Vehicles |
| ---: | --- | --- | ---: |
| 1 | TESLA | MODEL 3 | 14,511 |
| 2 | TESLA | MODEL Y | 12,503 |
| 3 | NISSAN | LEAF | 7,974 |

### Most popular vehicle in each postal code

The query first counts make/model combinations within each postal code. A
`row_number()` window then selects one winner per postal code. Ties are
resolved alphabetically by make and model, ensuring repeatable results.

The supplied data produces 646 postal-code winners.

### Counts by model year

Vehicles are grouped by `model_year` and counted. The supplied file contains
17 represented years from 1999 through 2023.

The same aggregation is passed directly to DuckDB's `COPY` statement:

```sql
COPY (
    SELECT model_year, count(*) AS vehicle_count
    FROM electric_vehicles
    GROUP BY model_year
)
TO 'reports/cars_by_model_year'
(
    FORMAT PARQUET,
    PARTITION_BY (model_year)
);
```

Before publishing, the function removes only the previously generated target
directory. This prevents stale year partitions after source changes.

## Querying the Parquet output

From Python:

```python
import duckdb

rows = duckdb.sql("""
    SELECT model_year, vehicle_count
    FROM read_parquet(
        'reports/cars_by_model_year/**/*.parquet',
        hive_partitioning = true
    )
    ORDER BY model_year
""").fetchall()
```

From the DuckDB CLI:

```sql
SELECT model_year, vehicle_count
FROM read_parquet(
    'reports/cars_by_model_year/**/*.parquet',
    hive_partitioning = true
)
ORDER BY model_year;
```

## Python API

All behavior is encapsulated in functions:

```python
from pathlib import Path

from duckdb_analytics.main import (
    connect_database,
    create_table,
    load_csv,
    run_analytics,
)

connection = connect_database(Path("electric_vehicles.duckdb"))
try:
    create_table(connection)
    load_csv(
        connection,
        Path("data/Electric_Vehicle_Population_Data.csv"),
    )
    results = run_analytics(
        connection,
        Path("reports/cars_by_model_year"),
    )
finally:
    connection.close()
```

Public analytics functions:

- `count_cars_per_city()`
- `top_three_popular_vehicles()`
- `most_popular_vehicle_by_postal_code()`
- `count_cars_by_model_year()`
- `write_model_year_parquet()`
- `run_analytics()`
- `run_pipeline()`

## Unit tests

Run:

```bash
docker compose run --rm test
```

The 12 tests use an in-memory DuckDB database and isolated temporary files.
They verify:

- exact CSV discovery;
- typed DDL, constraints, and four indexes;
- typed and repeatable ingestion;
- header validation before mutation;
- transaction rollback after a primary-key violation;
- city counts;
- exact top-three vehicle ranking;
- deterministic postal-code winners;
- model-year counts;
- Hive-style Parquet partition names;
- Parquet round-trip values and types;
- persistent database closure and reopening;
- CLI validation.

Run one test:

```bash
docker compose run --rm test \
  python -m pytest -v \
  tests/test_main.py::test_partitioned_parquet_round_trips_year_counts
```

## Project structure

```text
duckdb_analytics/
├── data/
│   └── Electric_Vehicle_Population_Data.csv
├── reports/
│   └── cars_by_model_year/
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── electric_vehicles.duckdb
├── src/
│   └── duckdb_analytics/
│       ├── __init__.py
│       ├── __main__.py
│       └── main.py
├── tests/
│   └── test_main.py
├── pyproject.toml
├── requirements.txt
├── schema.sql
└── README.md
```

## Troubleshooting

### More or fewer than one CSV

The loader intentionally requires one top-level CSV:

```bash
ls -lh data/*.csv
```

Move unrelated CSV files outside `data/`.

### Existing data disappeared after a failed load

A source-header failure happens before the transaction. Cast and constraint
failures trigger a rollback. If the process is forcibly terminated by the
host, DuckDB uses its write-ahead log to recover the database.

### Postal codes lost leading zeros

Use this loader rather than a separate auto-detected import. The implemented
projection reads source fields as text and preserves postal and census
identifiers as `VARCHAR`.

### Parquet directory already exists

This is expected. `write_model_year_parquet()` replaces only the configured
generated output directory before writing current partitions.
