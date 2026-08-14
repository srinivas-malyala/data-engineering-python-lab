# Using Various PySpark SQL Functions

This exercise enriches Backblaze hard-drive failure data with built-in PySpark
SQL expressions. It reads:

```text
data/hard-drive-2022-01-01-failures.csv.zip
```

The archive remains zipped. The program retains all 179 source columns and
adds:

```text
source_file
file_date
brand
storage_ranking
primary_key
```

No PySpark UDFs are used. Every requested column expression comes from
`pyspark.sql.functions`.

## Quick start with Docker

Change to the exercise directory:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_sql_functions
```

Build the requested image:

```bash
docker build --tag=pyspark-sql-functions .
```

Run the unit tests:

```bash
docker compose run --rm test
```

Run the exercise:

```bash
docker compose run --rm run
```

The exercise's original Compose syntax also works:

```bash
docker-compose up run
```

With the newer Docker Compose plugin, the equivalent command is:

```bash
docker compose up run
```

`docker compose run --rm run` is usually more convenient for a one-time batch
because it removes the stopped container automatically.

## Expected command-line behavior

The default run prints:

1. the number of enriched records;
2. a table containing the source identity columns;
3. all five derived columns.

The verified source archive produces:

```text
Enriched records: 206954
```

Show fewer rows:

```bash
docker compose run --rm run \
  spark-submit --master "local[*]" src/pyspark_sql_functions/main.py --rows 5
```

Show CLI help:

```bash
docker compose run --rm run python -m pyspark_sql_functions --help
```

Available arguments:

```text
--data-dir PATH   Directory containing top-level ZIP files.
--master MASTER   Optional Spark master such as local[2].
--rows NUMBER     Number of enriched rows to print; default 20.
```

The CLI exits with:

| Status | Meaning |
| ---: | --- |
| `0` | Transformation and display completed successfully. |
| `1` | Input, ZIP, schema, Spark, or processing failure. |
| `2` | Invalid CLI value, such as `--rows 0`. |

## Local execution

Docker is recommended because the image provides compatible versions of
Python, Java, and Spark. To run locally, install:

- Python 3.10 or newer;
- Java 17;
- packages from `requirements.txt`.

Then run:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_sql_functions
python -m pip install -r requirements.txt
spark-submit --master "local[*]" src/pyspark_sql_functions/main.py
```

Run local tests with:

```bash
python -m pytest -v
```

## ZIP-preserving ingestion

Spark's CSV data source can read codecs such as gzip but does not directly
expand a ZIP container. `read_zipped_csvs()` therefore uses
`SparkContext.binaryFiles` for ingestion:

1. Spark supplies each ZIP as a binary record.
2. Python's standard-library `zipfile` reader opens it in memory.
3. The single real CSV member is streamed with `csv.DictReader`.
4. `__MACOSX` and `._` AppleDouble metadata members are ignored.
5. Rows enter a Spark DataFrame with all source fields typed initially as
   strings.
6. The ZIP is never extracted or modified.

This standard-library step is limited to decoding the unsupported container.
It does not calculate any of the exercise answers. Those transformations use
Spark SQL functions exclusively.

ZIP access requires random access, so the compressed archive is materialized
in one Spark worker's memory. That is suitable for the supplied 11 MB archive.
Large production datasets should first be converted to a splittable format
such as Parquet.

## Transformation definitions

### 1. `source_file`

The ZIP reader records the archive URI in `_source_file`. `add_source_file()`
creates the requested public column using:

```python
F.col("_source_file")
```

When called on a DataFrame loaded by a native Spark reader, the function falls
back to:

```python
F.input_file_name()
```

The ingestion-only `_source_file` column is then removed.

Example:

```text
file:/app/data/hard-drive-2022-01-01-failures.csv.zip
```

### 2. `file_date`

`add_file_date()` extracts the first ISO date from `source_file` and casts it
to Spark's `date` type:

```python
F.regexp_extract(...)
F.to_date(..., "yyyy-MM-dd")
```

Result:

```text
2022-01-01
```

The output is not a string.

### 3. `brand`

`add_brand()` checks whether `model` contains a space:

```python
F.instr(...)
```

When it does, the model is trimmed, split on whitespace, and its first token is
selected using:

```python
F.trim(...)
F.split(...)
F.element_at(...)
```

`F.when()` and `F.otherwise()` assign `unknown` when no split is possible.

Examples:

| Model | Brand |
| --- | --- |
| `HGST HUH721212ALE600` | `HGST` |
| `DELLBOSS VD` | `DELLBOSS` |
| `ST4000DM000` | `unknown` |
| null | `unknown` |

The supplied dataset contains 41 distinct model strings with spaces.

### 4. `storage_ranking`

`build_model_storage_rankings()` creates the requested secondary DataFrame:

```text
model,model_capacity_bytes,storage_ranking
```

The calculation:

1. casts `capacity_bytes` to `long`;
2. groups rows by `model`;
3. uses the maximum observed capacity for each model;
4. orders models from greatest capacity to least;
5. assigns `F.dense_rank()`.

Models with equal capacity receive the same ranking. Dense ranking avoids gaps,
so ranks such as `1, 1, 2` are possible. Null models or capacities are excluded
from the ranking table.

`add_storage_ranking()` performs a left join on `model`, preserving source rows
and adding the rank where available. It also leaves `capacity_bytes` as a
Spark `bigint`, which can safely hold the source byte values.

The global ranking window operates on the comparatively small model-level
table, not on all 206,954 source records.

### 5. `primary_key`

Backblaze's daily snapshot grain is one drive serial number per date. Source
reconciliation found all 206,954 `(date, serial_number)` pairs in the supplied
file are unique.

`add_primary_key()` normalizes those two fields, joins them with a separator,
and creates a deterministic 256-bit hexadecimal key:

```python
F.coalesce(...)
F.concat_ws("||", ...)
F.sha2(..., 256)
```

The output is a 64-character string. The separator and explicit null marker
prevent ambiguous concatenations.

## Complete transformation flow

`transform_drive_failures()` composes the public functions:

```text
source DataFrame
    -> add_source_file
    -> add_file_date
    -> add_brand
    -> add_storage_ranking
    -> add_primary_key
    -> enriched DataFrame
```

The transformations remain lazy until `count()` and `show()` are executed by
the CLI.

## Python API

All exercise behavior is encapsulated in functions:

```python
from pathlib import Path

from pyspark_sql_functions.main import create_spark_session, run_pipeline

spark = create_spark_session(master="local[2]")
try:
    enriched = run_pipeline(spark, Path("data"))
    enriched.select(
        "source_file",
        "file_date",
        "brand",
        "storage_ranking",
        "primary_key",
    ).show(truncate=False)
finally:
    spark.stop()
```

Individual functions can be tested or reused:

- `discover_zip_archives()`
- `read_zipped_csvs()`
- `add_source_file()`
- `add_file_date()`
- `add_brand()`
- `build_model_storage_rankings()`
- `add_storage_ranking()`
- `add_primary_key()`
- `transform_drive_failures()`
- `run_pipeline()`

## Unit tests

Run:

```bash
docker compose run --rm test
```

The 12 tests use small synthetic DataFrames and ZIP files. They verify:

- explicit failure when no ZIP exists;
- ZIP ingestion and preservation;
- AppleDouble metadata rejection;
- no CSV extraction to disk;
- source metadata and native `input_file_name()` behavior;
- `file_date` values and Spark data type;
- brands for spaced, unspaced, and null models;
- tied capacities and dense rankings;
- ranking join-back and `bigint` capacity;
- deterministic, unique SHA-256 keys;
- presence of every requested output column;
- absence of `PythonUDF` and `BatchEvalPython` in the Spark execution plan;
- CLI argument and missing-input errors.

Run one focused test:

```bash
docker compose run --rm test \
  python -m pytest -v \
  tests/test_main.py::test_complete_transform_adds_all_requested_columns
```

## Input validation and failure behavior

Before Spark processes rows, the loader verifies:

- at least one top-level `.zip` exists;
- every archive is a valid ZIP;
- each archive contains exactly one real CSV member;
- the CSV header is nonempty and has no duplicate columns;
- required columns are present;
- multiple archives have identical schemas.

Failures include the archive name and return status `1` from the CLI.

## Project structure

```text
pyspark_sql_functions/
├── data/
│   └── hard-drive-2022-01-01-failures.csv.zip
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── src/
│   └── pyspark_sql_functions/
│       ├── __init__.py
│       ├── __main__.py
│       └── main.py
├── tests/
│   └── test_main.py
├── pyproject.toml
├── requirements.txt
└── README.md
```

## Troubleshooting

### `JAVA_GATEWAY_EXITED`

Java is missing or incompatible. Use the provided Docker image or install Java
17 and confirm:

```bash
java -version
```

### `No ZIP files found`

The loader only discovers ZIP files directly inside `data/`:

```bash
ls -lh data/*.zip
```

### Native Hadoop warning

Local Spark may print:

```text
Unable to load native-hadoop library ... using builtin-java classes
```

This is expected in the container and does not mean the job failed.

### Window partition warning

Spark can warn that the capacity-ranking window has no partition key. This is
intentional: a storage rank must compare all distinct models globally. The
window receives the already aggregated model table, not the full drive table.
