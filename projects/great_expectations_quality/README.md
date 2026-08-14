# Data Quality with Great Expectations

This project adds a Great Expectations (GX) quality gate to an existing
PySpark pipeline that calculates Divvy ride-duration analytics.

The supplied CSV intentionally contains two corrupt rides ending in 2099. The
GX suite detects both, raises a data-quality error, returns a nonzero process
status, and prevents the downstream Parquet dataset from being published.

## Expected outcome

Running the supplied dataset is supposed to fail:

```text
DATA QUALITY FAILURE: downstream publication was blocked.
Evaluated 9 Great Expectations checks; 1 failed.
- expect_column_values_to_be_between:
  unexpected_count=2
```

The alert identifies:

| Ride ID | Started | Ended | Duration seconds |
| --- | --- | --- | ---: |
| `BE9355D987D363F8` | 2023-06-08 18:36:20 | 2099-06-08 18:41:23 | 2,398,377,903 |
| `EAFBF2F1B7E3B5DB` | 2023-06-25 01:15:27 | 2099-06-25 01:18:06 | 2,398,377,759 |

No `results/output_file.parquet` directory is created after this failure.

## Quick start with Docker

Change to the project directory:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/great_expectations_quality
```

Build the image:

```bash
docker build --tag=great-expectations-quality .
```

Run the tests:

```bash
docker compose run --rm test
```

Run the intentionally failing pipeline:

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

An exit status of `1` is the correct result for the supplied corrupt file. It
indicates that the quality gate stopped publication.

## Source filename

The exercise description refers to:

```text
202306-divvy-tripdate.csv
```

The actual project file is:

```text
data/202306-divvy-tripdata.csv
```

The CLI discovers the single top-level CSV, so no rename is required.

## Why the quality rule uses 24 hours

The source contains:

- 999 total rides;
- 7 rides crossing a calendar-date boundary;
- 2 rides exceeding 24 hours;
- no negative durations.

Some legitimate rides begin before midnight and finish shortly afterward.
Requiring every ride's dates to be identical would reject those valid trips.
The implemented contract therefore combines:

1. a warning-level expectation requiring at least 99% of rides to start and
   end on the same date;
2. a critical expectation requiring every duration to be between zero and
   86,400 seconds.

The supplied file is 99.299% same-day, so the contextual same-day rule passes.
The two 2099 records violate the strict duration rule and cause the pipeline to
fail.

## Great Expectations workflow

The pipeline follows GX Core's current DataFrame-validation model:

```text
Ephemeral Data Context
    -> Spark Data Source
        -> DataFrame Data Asset
            -> Whole-DataFrame Batch Definition
                -> Expectation Suite
                    -> Validation Definition
                        -> Validation Result
```

An ephemeral context is appropriate for a disposable Docker batch and test
environment because configuration does not need to persist between runs.

Official GX references:

- [Connect to DataFrame data](https://docs.greatexpectations.io/docs/core/connect_to_data/dataframes/)
- [Create an Ephemeral Data Context](https://docs.greatexpectations.io/docs/core/set_up_a_gx_environment/create_a_data_context/?context_type=ephemeral)
- [Create a Validation Definition](https://docs.greatexpectations.io/docs/core/run_validations/create_a_validation_definition/)
- [Create Expectations](https://docs.greatexpectations.io/docs/core/define_expectations/create_an_expectation/)

## Expectation suite

`build_expectations()` defines nine expectations:

| Expectation | Purpose |
| --- | --- |
| `ExpectTableColumnsToMatchOrderedList` | Detect schema drift after enrichment. |
| `ExpectTableRowCountToBeBetween` | Reject an empty input batch. |
| `ExpectColumnValuesToNotBeNull(ride_id)` | Require record identity. |
| `ExpectColumnValuesToBeUnique(ride_id)` | Reject duplicate rides. |
| `ExpectColumnValuesToNotBeNull(started_at)` | Require a parsed start timestamp. |
| `ExpectColumnValuesToNotBeNull(ended_at)` | Require a parsed end timestamp. |
| `ExpectColumnPairValuesAToBeGreaterThanB` | Require end time to follow start time. |
| `ExpectColumnPairValuesToBeEqual` | Require at least 99% same-day rides. |
| `ExpectColumnValuesToBeBetween` | Require duration from 0 through 86,400 seconds. |

The duration expectation has critical severity and includes business-rule
metadata explaining the 24-hour limit.

## Pipeline ordering

The quality gate runs before aggregation or output:

```text
CSV
  -> explicit Spark schema
  -> strict timestamp parsing
  -> duration/date enrichment
  -> Great Expectations validation
       failure -> actionable alert and exit 1
       success -> daily analytics -> Parquet publication
```

`run_pipeline()` raises `DataQualityError` when GX reports failure. The CLI
catches that domain error, prints a bounded alert to standard error, and
returns status `1`.

This ordering prevents corrupted durations from reaching downstream analytics.

## Enriched columns

Before validation, Spark converts `started_at` and `ended_at` to timestamps and
adds:

```text
duration_seconds = ended_at - started_at
start_date
end_date
```

The post-validation daily output contains:

```text
date
total_duration_seconds
maximum_duration_seconds
ride_count
```

It is written only after all critical expectations pass.

## Command-line reference

Show help:

```bash
docker compose run --rm run python -m great_expectations_quality --help
```

Options:

```text
--data-dir PATH   Directory containing exactly one CSV.
--output PATH     Parquet destination used only after validation.
--master MASTER   Optional Spark master such as local[2].
```

Example:

```bash
docker compose run --rm run \
  spark-submit --master "local[2]" src/great_expectations_quality/main.py \
  --data-dir /app/data \
  --output /app/results/output_file.parquet
```

Exit statuses:

| Status | Meaning |
| ---: | --- |
| `0` | All GX checks passed and analytics were published. |
| `1` | Quality failure or another operational pipeline error. |
| `2` | Invalid command-line syntax generated by `argparse`. |

## Running locally

Docker is recommended because it provides Python 3.11, Java 17, Spark 3.5,
and GX Core with Spark support.

For local execution:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/great_expectations_quality
python -m pip install -r requirements.txt
spark-submit --master "local[*]" src/great_expectations_quality/main.py
```

The official GX installation guidance uses the `spark` extra when validating
Spark DataFrames:

```bash
python -m pip install "great_expectations[spark]"
```

## Python API

All behavior is encapsulated in functions:

```python
from pathlib import Path

from great_expectations_quality.main import (
    add_duration_quality_columns,
    create_spark_session,
    enforce_trip_quality,
    read_trip_data,
)

spark = create_spark_session(master="local[2]")
try:
    trips = read_trip_data(
        spark,
        Path("data/202306-divvy-tripdata.csv"),
    )
    enriched = add_duration_quality_columns(trips)
    report = enforce_trip_quality(enriched)
finally:
    spark.stop()
```

Public functions and classes:

- `discover_csv()`
- `read_trip_data()`
- `add_duration_quality_columns()`
- `build_expectations()`
- `validate_trip_quality()`
- `find_invalid_duration_rides()`
- `enforce_trip_quality()`
- `calculate_daily_durations()`
- `run_pipeline()`
- `QualityReport`
- `ExpectationFailure`
- `InvalidRide`
- `DataQualityError`

`QualityReport.validation_result` retains the native GX result for callers
that need detailed metrics or serialization.

## Unit tests

Run:

```bash
docker compose run --rm test
```

The 12 tests verify:

- exact single-CSV discovery and header validation;
- timestamp, date, and duration enrichment;
- all nine expectation definitions;
- a conforming dataset passes;
- two synthetic 2099 records fail exactly the duration expectation;
- unexpected count equals two;
- invalid ride samples are bounded and actionable;
- enforcement raises `DataQualityError`;
- daily analytics contain totals, maximums, and ride counts;
- failed validation creates no Parquet output;
- successful validation permits publication;
- the CLI prints an alert and returns nonzero.

Run one test:

```bash
docker compose run --rm test \
  python -m pytest -v \
  tests/test_main.py::test_2099_anomalies_fail_the_duration_expectation
```

## Testing the successful path

The included unit tests validate both success and failure. To exercise the
full CLI success path manually, make a copy of the CSV, correct the two 2099
years to 2023, place only that corrected CSV in a separate directory, and run:

```bash
docker compose run --rm run \
  spark-submit --master "local[*]" src/great_expectations_quality/main.py \
  --data-dir /app/corrected-data
```

Do not alter the supplied exercise file if you want the required failure
demonstration to remain reproducible.

## Project structure

```text
great_expectations_quality/
├── data/
│   └── 202306-divvy-tripdata.csv
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── src/
│   └── great_expectations_quality/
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

### Pipeline exits with status 1

That is expected for the supplied file. Look for the `DATA QUALITY FAILURE`
block and verify the two 2099 records are listed.

### Parquet output is missing

Publication is intentionally blocked on quality failure. Correct the source or
run a conforming test fixture before expecting output.

### `JAVA_GATEWAY_EXITED`

Use the provided Docker image or install Java 17 and confirm:

```bash
java -version
```

### Native Hadoop warning

Spark may print:

```text
Unable to load native-hadoop library ... using builtin-java classes
```

This is expected for local Spark and is unrelated to GX validation success.
