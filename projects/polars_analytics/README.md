# Lazy Divvy Analytics with Polars

This exercise uses Polars `LazyFrame` queries to scan, type, aggregate, and
compare June 2023 Divvy bike-trip data efficiently.

The supplied source is:

```text
data/202306-divvy-tripdata.csv
```

The exercise description calls it `202306-divvy-tripdate.csv`, but the file in
the project is named `202306-divvy-tripdata.csv`. The CLI discovers the single
CSV in `data/`, so no rename is required.

## Quick start with Docker

Change to the project directory:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/polars_analytics
```

Build the image:

```bash
docker build --tag=polars-analytics .
```

Run the tests:

```bash
docker compose run --rm test
```

Run the analytics:

```bash
docker compose run --rm run
```

The original exercise command is also supported:

```bash
docker-compose up run
```

With the current Compose plugin:

```bash
docker compose up run
```

For a one-time batch, `docker compose run --rm run` automatically removes the
stopped container afterward.

## Local execution

Docker is recommended, but the code can run with Python 3.10 or newer:

```bash
cd /Users/srinivasmalyala/Learning/Projects/data-engineering-python-lab/projects/polars_analytics
python -m pip install -r requirements.txt
python -m polars_analytics
```

Show help:

```bash
python -m polars_analytics --help
```

Use another data directory:

```bash
python -m polars_analytics --data-dir /path/to/data
```

The directory must contain exactly one top-level CSV.

## Verified source profile

The provided sample contains:

- 999 rides;
- 30 trip dates from June 1 through June 30, 2023;
- 999 unique ride IDs;
- no rides ending before they start;
- classic and electric bike types;
- member and casual rider categories.

Most station fields are null in this particular sample, but coordinates and
ride timestamps are available.

## Lazy processing design

`scan_trip_csv()` uses:

```python
pl.scan_csv(...)
```

This creates a query plan without loading the complete CSV into memory. Header
and schema metadata are inspected, but row data remains lazy.

Every transformation returns another `LazyFrame`:

```text
CSV scan
  -> semantic type conversion
  -> rides per day
      -> rides per week
          -> weekly statistics
      -> same-day-last-week self-join
```

The CLI materializes results only in `collect_analytics()`. It uses
`pl.collect_all(..., engine="streaming")` so Polars can optimize and execute
the related plans together.

## Data types

`cast_trip_types()` assigns types based on field meaning:

| Column | Polars type | Reason |
| --- | --- | --- |
| `ride_id` | `String` | Identifier, not numeric. |
| `rideable_type` | `Categorical` | Repeated bike category. |
| `started_at` | `Datetime("us")` | Typed trip-start timestamp. |
| `ended_at` | `Datetime("us")` | Typed trip-end timestamp. |
| station names | `String` | Nullable labels. |
| station IDs | `String` | Nullable identifiers. |
| latitude/longitude columns | `Float64` | Geographic coordinates. |
| `member_casual` | `Categorical` | Repeated rider category. |

Timestamp parsing is strict and uses:

```text
%Y-%m-%d %H:%M:%S
```

Malformed non-null timestamps or coordinates fail clearly during collection
instead of being silently changed to null.

## Analytics definitions

### Rides per day

Trips are grouped by the calendar date of `started_at`:

```text
trip_date,ride_count
```

The supplied data produces 30 daily rows whose counts total 999.

Example boundary values:

| Trip date | Ride count |
| --- | ---: |
| 2023-06-01 | 43 |
| 2023-06-02 | 40 |
| 2023-06-29 | 26 |
| 2023-06-30 | 51 |

### Rides per week

Weeks start on Monday. Dates are truncated to their Monday `week_start`, then
daily counts are summed:

| Week start | Weekly rides |
| --- | ---: |
| 2023-05-29 | 142 |
| 2023-06-05 | 210 |
| 2023-06-12 | 208 |
| 2023-06-19 | 286 |
| 2023-06-26 | 153 |

The first and last weeks are partial because the source contains June only.
They are intentionally included because the question asks for weeks represented
by the dataset, not only complete seven-day periods.

### Weekly average, maximum, and minimum

The statistics are calculated across the five weekly totals:

| Statistic | Rides |
| --- | ---: |
| Average | 199.8 |
| Maximum | 286 |
| Minimum | 142 |

Weekly counts reconcile to all 999 source rides.

### Same day compared with last week

The daily aggregate is joined to itself after shifting the previous side's
date forward by exactly seven days. This date-based join is safer than shifting
rows: if the source has a missing day, comparisons still match calendar dates
correctly.

Output columns:

```text
trip_date
ride_count
previous_week_ride_count
ride_difference_from_previous_week
```

The signed difference is:

```text
ride_count - previous_week_ride_count
```

- positive means the current day is above the same day last week;
- negative means it is below;
- zero means it is unchanged;
- null means the previous week's date is absent.

Polars row counts use unsigned `UInt32`. Both operands are explicitly cast to
`Int64` before subtraction so negative results cannot wrap into a large
positive integer.

Examples:

| Trip date | Current | Previous week | Difference |
| --- | ---: | ---: | ---: |
| 2023-06-26 | 21 | 58 | -37 |
| 2023-06-27 | 20 | 28 | -8 |
| 2023-06-28 | 35 | 29 | 6 |
| 2023-06-29 | 26 | 53 | -27 |
| 2023-06-30 | 51 | 45 | 6 |

## Python API

All processing is encapsulated in reusable functions:

```python
from pathlib import Path

from polars_analytics.main import (
    build_lazy_analytics,
    collect_analytics,
    scan_trip_csv,
)

source = scan_trip_csv(
    Path("data/202306-divvy-tripdata.csv")
)
plans = build_lazy_analytics(source)

# Nothing has read all CSV rows yet.
print(plans.daily_counts.explain())

results = collect_analytics(plans)
print(results.weekly_statistics)
```

Public functions:

- `discover_csv()`
- `scan_trip_csv()`
- `cast_trip_types()`
- `count_rides_per_day()`
- `count_rides_per_week()`
- `summarize_weekly_rides()`
- `compare_with_same_day_last_week()`
- `build_lazy_analytics()`
- `collect_analytics()`
- `run_pipeline()`

`LazyAnalytics` contains the unexecuted query plans. `AnalyticsResults`
contains the materialized result DataFrames.

## Unit tests

Run:

```bash
docker compose run --rm test
```

The 12 tests use isolated synthetic CSVs and DataFrames. They verify:

- exact single-CSV discovery;
- a true lazy CSV scan plan;
- semantic output types;
- one daily count per date;
- Monday-start weekly boundaries;
- weekly average, maximum, and minimum;
- signed week-over-week differences;
- missing-date robustness through a date join;
- all analytics remaining lazy before collection;
- reconciliation of source, daily, and weekly totals;
- invalid-header handling;
- CLI failure reporting.

Run one focused test:

```bash
docker compose run --rm test \
  python -m pytest -v \
  tests/test_main.py::test_same_day_comparison_does_not_depend_on_row_shift
```

## Project structure

```text
polars_analytics/
├── data/
│   └── 202306-divvy-tripdata.csv
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── src/
│   └── polars_analytics/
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

### `Expected exactly one CSV`

List the input directory:

```bash
ls -lh data/*.csv
```

Move unrelated CSV files elsewhere. Nested CSVs are intentionally ignored.

### Timestamp conversion failure

All non-null timestamps must match:

```text
YYYY-MM-DD HH:MM:SS
```

Strict conversion prevents malformed source data from silently entering the
analytics.

### Weekly values include May 29

June 1, 2023 falls in the Monday-start week beginning May 29. The partition is
named for its actual calendar week even though the CSV has no May rides.

### Why not use `shift(7)`?

A row shift assumes every calendar date exists exactly once. The implemented
self-join uses date arithmetic, so June 12 always compares with June 5 even if
another date is missing.
