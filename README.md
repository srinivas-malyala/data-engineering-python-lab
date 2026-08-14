# Data Engineering Python Lab

A portfolio-style collection of independent data-engineering exercises using
Python, PostgreSQL, PySpark, DuckDB, Polars, Great Expectations, AWS S3, web
scraping, concurrent I/O, and data transformation.

Every exercise is self-contained under `projects/` and owns its source package,
tests, dependencies, documentation, data inputs, and generated-output rules.

## Repository structure

```text
data-engineering-python-lab/
├── README.md
├── AGENTS.md
├── .gitignore
├── pyproject.toml
└── projects/
    ├── concurrent_downloader/
    ├── weather_scraper/
    ├── commoncrawl_s3/
    ├── json_to_csv/
    ├── postgres_ingestion/
    ├── pyspark_aggregations/
    ├── pyspark_sql_functions/
    ├── duckdb_analytics/
    ├── polars_analytics/
    └── great_expectations_quality/
```

Each project follows the same core pattern:

```text
project_name/
├── README.md
├── pyproject.toml
├── src/
│   └── project_name/
│       ├── __init__.py
│       ├── __main__.py
│       └── main.py
└── tests/
    └── test_main.py
```

Projects add `data/`, `reports/`, Docker configuration, SQL, or requirements
files when those artifacts are part of the exercise.

## Projects

| Project | Purpose | Primary technology |
| --- | --- | --- |
| [`concurrent_downloader`](projects/concurrent_downloader/) | Concurrent Divvy ZIP downloads and safe CSV extraction. | `aiohttp`, `requests` |
| [`weather_scraper`](projects/weather_scraper/) | NOAA directory scraping and maximum-temperature analysis. | Beautiful Soup, Pandas |
| [`commoncrawl_s3`](projects/commoncrawl_s3/) | In-memory manifest handling and incremental WET streaming. | Boto3, Amazon S3 |
| [`json_to_csv`](projects/json_to_csv/) | Recursive nested and ragged JSON flattening. | Python standard library |
| [`postgres_ingestion`](projects/postgres_ingestion/) | Typed DDL and transactional CSV ingestion. | PostgreSQL, psycopg2 |
| [`pyspark_aggregations`](projects/pyspark_aggregations/) | Divvy ingestion and six aggregation reports. | PySpark |
| [`pyspark_sql_functions`](projects/pyspark_sql_functions/) | Backblaze enrichment without Python UDFs. | PySpark SQL |
| [`duckdb_analytics`](projects/duckdb_analytics/) | Electric-vehicle ingestion and partitioned analytics. | DuckDB |
| [`polars_analytics`](projects/polars_analytics/) | Lazy ride analytics and weekly comparisons. | Polars |
| [`great_expectations_quality`](projects/great_expectations_quality/) | Ride-duration validation before publication. | Great Expectations, PySpark |

## Running a Python project

Change to the selected project, create its environment, and install only that
project's dependencies:

```bash
cd projects/concurrent_downloader
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
python -m pytest -v
python -m concurrent_downloader --help
```

Replace `concurrent_downloader` with another package name for the equivalent
project. Each project README contains its exact commands.

## Running a Docker project

Docker-based projects keep their Dockerfile and Compose configuration beside
their source:

```bash
cd projects/duckdb_analytics
docker compose build
docker compose run --rm test
docker compose run --rm run
```

## Repository-wide lightweight tests

The root `pyproject.toml` discovers the non-engine suites that can share a
normal Python environment. From the repository root, create or activate a
virtual environment and install the aggregate test extra once:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
```

Then run the suite:

```bash
python -m pytest -v
```

The root test extra installs `aiohttp`, Requests, Beautiful Soup, Pandas,
Boto3/Botocore, psycopg2, and pytest. It does not install the heavier Spark,
DuckDB, Polars, or Great Expectations execution engines.

Spark, DuckDB, Polars, and Great Expectations suites are intentionally run
from their component environments or Docker services so the root environment
does not need every heavy execution engine.

## Generated files

Virtual environments, caches, downloads, local databases, database volumes,
and generated reports are excluded by `.gitignore`. Source datasets already
provided for an exercise remain in that exercise's `data/` directory.

Never commit credentials, access tokens, or newly downloaded production data.
