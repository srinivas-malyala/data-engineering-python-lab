# Divvy Ingestion and Aggregation with PySpark

This project reads two Divvy trip-data ZIP archives with PySpark, normalizes
their different source schemas, calculates six requested aggregations, and
publishes each result as a normal CSV file in `reports/`.

The source archives remain zipped. The pipeline ignores existing extracted
folders and CSV files and reads only top-level `data/*.zip` files.

## What the pipeline produces

Running the project creates:

| Report | Question answered |
| --- | --- |
| `average_trip_duration_per_day.csv` | What is the average trip duration per day? |
| `trips_per_day.csv` | How many trips were taken each day? |
| `most_popular_start_station_per_month.csv` | What was the most popular starting station each month? |
| `top_3_start_stations_last_two_weeks.csv` | What were the top three starting stations each day during the dataset's final 14 calendar days? |
| `average_trip_duration_by_gender.csv` | Do Male or Female riders take longer trips on average? |
| `trip_duration_by_age_extremes.csv` | Which 10 ages have the longest and shortest average trips? |

Every output is a single header-bearing CSV file, rather than the directory of
`part-*.csv` files produced by Spark's writer by default.

## Quick start with Docker

From the project directory:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_aggregations
```

Build the image:

```bash
docker build --tag pyspark-aggregations .
```

Run the tests:

```bash
docker compose run --rm test
```

Run the pipeline:

```bash
docker compose run --rm run
```

Docker Compose can also build the image automatically:

```bash
docker compose build
docker compose run --rm run
```

The Compose file mounts this directory at `/app`, so reports written inside the
container are immediately available on the host in:

```text
/Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_aggregations/reports/
```

The command shown in the exercise, `docker build
--tag=Exercise_pyspark.`, is missing a space before the build context and uses
an inconsistent image name. Use `docker build --tag pyspark-aggregations .`.

## Local execution

Docker is recommended because it provides a compatible Java and Python
environment. For local execution, install:

- Python 3.10 or newer
- Java 17
- the packages in `requirements.txt`

Then run:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_aggregations
python -m pip install -r requirements.txt
spark-submit --master "local[*]" src/pyspark_aggregations/main.py
```

The CLI can also be started with Python because the `pyspark` package installs
Spark's launcher dependencies:

```bash
python -m pyspark_aggregations --master "local[2]"
```

Show all options:

```bash
python -m pyspark_aggregations --help
```

Available options:

```text
--data-dir PATH       Directory containing top-level ZIP files.
--reports-dir PATH    Directory in which CSV reports are published.
--master MASTER       Optional Spark master, such as local[2].
```

Defaults are resolved relative to `src/pyspark_aggregations/main.py`, not the caller's current
directory:

```text
data:    /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_aggregations/data
reports: /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/pyspark_aggregations/reports
```

Successful execution returns status `0` and prints all six report paths. A
missing archive, invalid ZIP, malformed input, Spark failure, or output failure
returns status `1` and prints a concise error to standard error.

## Input handling

The two supplied archives do not use the same schema.

### Divvy Q4 2019

Relevant fields include:

```text
trip_id
start_time
end_time
bikeid
tripduration
from_station_id
from_station_name
gender
birthyear
```

### Divvy Q1 2020

Relevant fields were renamed:

```text
ride_id
rideable_type
started_at
ended_at
start_station_id
start_station_name
```

The 2020 file has no gender or birth-year fields. The pipeline maps both source
schemas into a common DataFrame. For 2020 rows, duration is calculated as:

```text
ended_at - started_at
```

Gender and age reports include only rows for which the source dataset supplied
the required demographic value. The other four reports use valid rows from
both archives.

The input filter requires:

- a trip or ride identifier;
- a parseable start timestamp;
- a nonnegative supplied or derived duration;
- a starting-station name.

ZIP members under `__MACOSX/` and AppleDouble names beginning with `._` are
ignored.

## How ZIP files are read

`read_zipped_trip_csvs()` passes the archive paths to
`SparkContext.binaryFiles`. Each Spark Python worker:

1. receives one compressed archive;
2. opens it with `zipfile.ZipFile` in memory;
3. streams rows from valid CSV members with `csv.DictReader`;
4. yields normalized records to a Spark RDD;
5. leaves the source archive unchanged.

ZIP is a random-access format, so one compressed archive is materialized in a
worker's memory. This is appropriate for the supplied archives. For
substantially larger production inputs, convert archives to a splittable
columnar format such as Parquet in a separate ingestion stage.

## Calculation definitions

### 1. Average trip duration per day

Rows are grouped by the calendar date of `start_timestamp`. The report contains:

```text
trip_date,average_trip_duration_seconds
```

The average is rounded to two decimal places.

### 2. Trips per day

Rows are grouped by start date and counted:

```text
trip_date,trip_count
```

### 3. Most popular starting station per month

Trips are grouped by calendar month, start-station ID, and start-station name.
The station with the greatest count is selected. Ties are resolved
deterministically by station ID and then station name:

```text
month,from_station_id,from_station_name,trip_count
```

### 4. Top three stations per day for the last two weeks

"Last two weeks" means the final 14 calendar days represented in the dataset,
including the maximum trip date. It is not relative to today's date. Starting
stations are ranked independently for each day:

```text
trip_date,rank,from_station_id,from_station_name,trip_count
```

Days without trips do not produce rows.

### 5. Average duration by gender

Only normalized `Male` and `Female` source values are included. Results are
ordered from longer to shorter average duration:

```text
duration_rank,gender,average_trip_duration_seconds,trip_count
```

Including `trip_count` makes the size of each comparison group visible.

### 6. Ages with longest and shortest trips

Age is calculated at the time of the trip:

```text
year(start_timestamp) - birth_year
```

Rows with missing birth years or ages outside 0 through 100 are excluded.
Trips are aggregated by age, then the 10 ages with the longest average
duration and the 10 with the shortest average duration are selected:

```text
category,rank,age,average_trip_duration_seconds,trip_count
```

`category` is either `longest` or `shortest`. This report answers the question
at the age-group level rather than selecting 20 individual rides.

## Results from the supplied archives

The verified run produced:

- 183 rows in each daily report;
- six monthly station winners;
- 42 station rankings across the final 14 days;
- two gender comparison rows;
- 20 age-extreme rows.

The gender report found:

```text
duration_rank,gender,average_trip_duration_seconds,trip_count
1,Female,1101.95,151004
2,Male,855.31,486459
```

For the supplied source rows with demographic data, Female riders therefore
have the longer average trip duration.

## Idempotency and output publication

`reports/` is created by Python when absent. Each report is first written to a
unique temporary Spark output directory. Only after Spark completes
successfully is the single part file moved to its final `.csv` path.

Rerunning the pipeline overwrites reports with the same names. Temporary
output is removed after success or failure. A legacy Spark output directory
with the same `.csv` name is replaced only after the new report has been
created successfully.

## Running tests

The tests use small synthetic ZIP archives and DataFrames; they do not read the
large supplied data files.

Docker:

```bash
docker compose run --rm test
```

Local:

```bash
python -m pytest -v
```

Run one test:

```bash
python -m pytest -v \
  tests/test_main.py::test_read_zipped_trip_csvs_supports_both_divvy_schemas
```

The suite verifies:

- an explicit error when no archive exists;
- ingestion of both Divvy schemas;
- duration derivation for the 2020 schema;
- ZIP preservation and no disk extraction;
- all six aggregation functions;
- the inclusive final-14-day boundary;
- deterministic station rankings;
- gender and age rankings;
- one-file CSV publication with headers;
- replacement of legacy Spark-style output directories;
- CLI help and missing-data failure behavior.

## Python API

All transformation logic is encapsulated in callable functions:

```python
from pathlib import Path

from pyspark_aggregations.main import (
    build_reports,
    create_spark_session,
    read_zipped_trip_csvs,
    run_pipeline,
)

spark = create_spark_session(master="local[2]")
try:
    trips = read_zipped_trip_csvs(spark, Path("data"))
    report_frames = build_reports(trips)
    written_paths = run_pipeline(spark, Path("data"), Path("reports"))
finally:
    spark.stop()
```

Individual transformations are also public:

- `average_trip_duration_per_day()`
- `trips_per_day()`
- `most_popular_start_station_per_month()`
- `top_3_start_stations_last_two_weeks()`
- `average_trip_duration_by_gender()`
- `trip_duration_by_age_extremes()`
- `write_csv_report()`

## Project structure

```text
pyspark_aggregations/
├── data/                  # Source ZIP archives; left unchanged
├── reports/               # Generated one-file CSV reports
├── .dockerignore
├── Dockerfile             # Python 3.11 and Java 17 runtime
├── docker-compose.yml     # test and run services
├── src/
│   └── pyspark_aggregations/
│       ├── __init__.py
│       ├── __main__.py
│       └── main.py        # Ingestion, transformations, CLI, publication
├── tests/
│   └── test_main.py       # Synthetic PySpark tests
├── pyproject.toml
├── requirements.txt       # PySpark and pytest dependencies
└── README.md              # This guide
```

## Troubleshooting

### `JAVA_GATEWAY_EXITED`

Java is absent or incompatible. Use the Docker workflow or install Java 17 and
ensure `java -version` succeeds.

### `No ZIP files found`

Confirm the files are directly inside the configured `data` directory and end
with `.zip`:

```bash
ls -lh data/*.zip
```

Nested ZIP files are intentionally not discovered.

### Docker image name

Compose and the documented manual build both use `pyspark-aggregations`:

```bash
docker build --tag pyspark-aggregations .
```

### Spark native Hadoop warning

The local container can display:

```text
Unable to load native-hadoop library ... using builtin-java classes
```

This is expected for this local-file exercise and does not indicate a failed
job.

### Global window warnings

Gender and age ranking windows operate on already aggregated result sets of at
most a few dozen rows. Spark may warn that those rankings use one partition;
the operation is deliberately small and does not gather the raw trip dataset
into one partition.
