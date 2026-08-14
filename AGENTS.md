# AGENTS.md

## Purpose

This repository is a hands-on Data Engineering workspace. Work in it should
produce readable, reliable, testable Python implementations that are useful for
learning as well as practical execution.

These instructions apply to the repository root and all subdirectories unless
a more specific `AGENTS.md` exists deeper in the directory tree.

## Current Projects

The repository contains independent data-engineering exercises. Each component
directory owns its source, tests, dependency metadata, and detailed README.

Key files:

- `projects/concurrent_downloader/` — Divvy CLI, two concurrent download engines, tests,
  dependencies, and detailed usage guide.
- `projects/weather_scraper/` — NOAA scraper, Pandas analysis, tests, dependencies, and
  detailed usage guide.
- `projects/commoncrawl_s3/` — Boto3 Common Crawl workflow, fake-S3 tests, dependencies,
  and streaming/memory guide.
- `projects/json_to_csv/` — standard-library converter, related `data/` fixtures, tests,
  dependency metadata, and flattening guide.
- Root `pyproject.toml` — aggregate pytest discovery only; component runtime
  dependencies belong in each component's `pyproject.toml`.
- Root `README.md` — workspace index and component quick-start guidance.
- `projects/postgres_ingestion/` — Dockerized PostgreSQL DDL and psycopg2 CSV ingestion exercise;
  its `README.md` documents the schema and integration commands.
- `projects/pyspark_aggregations/` — Dockerized PySpark ingestion and aggregation exercise that
  reads zipped Divvy CSV members and writes six local CSV reports.
- `projects/pyspark_sql_functions/` — Dockerized Backblaze enrichment exercise whose requested
  column logic uses built-in PySpark SQL functions without UDFs.
- `projects/duckdb_analytics/` — Dockerized electric-vehicle CSV ingestion and analytics exercise
  with typed DDL, transactional replacement, and partitioned Parquet output.
- `projects/polars_analytics/` — Dockerized Divvy analytics exercise using Polars LazyFrames,
  streaming collection, typed columns, and date-based weekly comparisons.
- `projects/great_expectations_quality/` — Dockerized GX Core quality gate for Spark ride
  durations that intentionally rejects the supplied 2099 anomalies.
- `.gitignore` — excludes environments, caches, package metadata, and data
  downloaded into `downloads/`.

The downloader supports two equivalent implementations:

- `async` uses `aiohttp` and `asyncio`; it is the CLI default.
- `threads` uses `requests` and `ThreadPoolExecutor`.

Both implementations:

- create `downloads/` from Python;
- derive filenames from HTTP or HTTPS URL paths;
- stream response bodies into temporary `.part` files;
- limit simultaneous downloads;
- extract CSV members only;
- reject ZIP path traversal;
- delete ZIP files after successful extraction;
- retain fully downloaded ZIP files after extraction failures;
- continue processing other URLs after an individual failure;
- return a nonzero process exit code if any item fails.

One configured URL contains `Divvy_Trips_2220_Q1.zip`. It is probably
intentionally invalid and is used to demonstrate partial batch failure. Do not
silently correct or remove it unless the user explicitly requests that change.

The NOAA scraper currently targets the documentation directory, matches
`LCD_sample_csv.csv` by timestamp `2023-08-16 15:07`, and analyzes
`HourlyDryBulbTemperatureF`. Preserve exact matching and the explicit not-found
error; do not guess a file when a requested timestamp is absent or ambiguous.

The Common Crawl workflow must never write its initial `wet.paths.gz` manifest
to disk or load the final WET content completely into memory. Use Boto3's
streaming response/download APIs and iterate the local gzip archive line by
line. Current Common Crawl S3 API access normally requires a signed AWS
identity but no special IAM grant; keep unsigned access explicit and optional.

The JSON-to-CSV workflow must preserve one output per JSON source in the same
directory. Use dotted dictionary paths, indexed list paths, deterministic
first-seen union headers for ragged root arrays, and atomic `.part` replacement.
Do not modify unrelated CSV files in the `data/` tree.

The PostgreSQL exercise uses the Compose service hostname `postgres` by default
and supports `POSTGRES_HOST=localhost` for host execution. Preserve transactional
DDL/loading, exact CSV schema validation, typed parsing, source referential
checks, dependency-order upserts, primary/foreign keys, and meaningful indexes.
Do not remove or recreate its persistent database volume during routine tests.

The PySpark exercise must leave source archives unchanged and ignore extracted
CSV folders. Preserve its schema normalization across the 2019 and 2020 Divvy
formats, derive duration when the newer schema omits it, and do not invent
gender or birth-year values for 2020 rows. Its final-two-weeks calculation is
anchored to the dataset's maximum date and includes 14 calendar days. Publish
each report as one real CSV file with a header, using temporary Spark output
before replacement.

The PySpark SQL functions exercise must also leave its Backblaze ZIP unchanged.
Python standard-library ZIP/CSV handling is permitted only for decoding the
unsupported ZIP container; requested derived columns must use
`pyspark.sql.functions`, never UDFs or Python row/string calculations. Preserve
the `(date, serial_number)` SHA-256 key definition, model-level dense capacity
ranking, typed `file_date`, and `unknown` brand rule for models without spaces.

The DuckDB exercise must preserve postal codes and census tracts as text
identifiers, keep `dol_vehicle_id` as the primary key, validate the exact CSV
header before mutation, and load transactionally so failures preserve the last
valid dataset. Keep deterministic make/model tie-breaking and replace only the
configured generated model-year Parquet directory during publication.

The Polars exercise must keep source processing lazy until final result
collection. Preserve Monday-start week semantics, include partial boundary
weeks, and compare the same calendar day by joining on a seven-day date offset
rather than shifting rows. Cast unsigned ride counts to `Int64` before
subtraction so below-last-week differences remain negative.

The Great Expectations exercise must validate before downstream aggregation
or publication. Preserve its strict 0–86,400-second duration contract, 99%
same-day warning threshold, explicit Spark schema, unique ride IDs, actionable
bounded failure samples, and nonzero CLI status for the intentionally corrupt
source. Do not weaken or bypass GX validation to make the supplied run pass.

## Environment Setup

Use Python 3.10 or newer. Change to the selected component directory and prefer
a project-local virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
```

On Windows PowerShell:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -e ".[test]"
```

When `.venv` already exists, use its interpreter:

```bash
.venv/bin/python
```

Do not commit `.venv`, downloaded datasets, caches, generated package metadata,
or secrets.

For the repository-wide lightweight suite, run the same setup commands from
the repository root. The root `.[test]` extra contains the combined dependencies
for the downloader, weather, Common Crawl, JSON, and PostgreSQL unit tests.

## Standard Commands

Run the asynchronous downloader:

```bash
cd projects/concurrent_downloader
python -m concurrent_downloader
```

Run the thread-pool downloader:

```bash
cd projects/concurrent_downloader
python -m concurrent_downloader --implementation threads
```

Set bounded concurrency:

```bash
cd projects/concurrent_downloader
python -m concurrent_downloader --implementation async --concurrency 2
```

Run all tests:

```bash
python -m pip install -e ".[test]"
python -m pytest
```

Run tests with individual test names:

```bash
python -m pytest -v
```

Run a focused test:

```bash
python -m pytest projects/concurrent_downloader/tests/test_main.py::test_name
```

Check syntax:

```bash
python -m compileall -q projects/*/src projects/*/tests
```

Do not add a persistent pytest `-q` option to `pyproject.toml`. It counteracts
the expected output from `pytest -v`.

## General Working Rules

Before changing code:

1. Read the relevant implementation, tests, configuration, and documentation.
2. Identify existing public behavior and failure semantics.
3. Preserve unrelated user changes and generated data.
4. Prefer the smallest cohesive change that fully satisfies the request.

When implementing:

1. Keep business logic separate from command-line parsing.
2. Make reusable behavior callable directly from Python.
3. Use explicit return values for results and exit statuses.
4. Preserve input order when returning batch results unless documented
   otherwise.
5. Isolate failures at the smallest useful unit, such as one source URL or one
   dataset partition.
6. Avoid hidden global mutation. Constants and fixed configuration may remain
   module-level.
7. Add or update tests and documentation in the same change.

After implementing:

1. Run focused tests during development.
2. Run the complete test suite.
3. Exercise CLI help if arguments changed.
4. Confirm no large data, archives, credentials, or temporary files were added
   to source-controlled paths.
5. Report what changed, how it was verified, and any expected limitations.

## Python Conventions

- Target Python 3.10 or newer.
- Use `pathlib.Path` for filesystem paths.
- Add type hints to public functions and meaningful internal helpers.
- Prefer immutable result objects such as frozen dataclasses when practical.
- Use context managers for files, archives, HTTP responses, sessions,
  executors, and other managed resources.
- Stream large inputs and outputs; do not read full production datasets into
  memory unless the operation genuinely requires it.
- Use descriptive names based on data-engineering concepts rather than generic
  names such as `data1`, `temp2`, or `process_stuff`.
- Keep functions focused on one responsibility.
- Write docstrings for modules, public functions, classes, and non-obvious
  safety logic.
- Catch exceptions at boundaries where the program can add context, clean up,
  or convert them into structured failures.
- Do not use a broad exception handler to hide programming errors. A broad
  handler is acceptable only as a final batch-isolation guard, and it must
  retain a useful error message.
- Send normal results to standard output and failures or diagnostics to
  standard error.
- Return conventional CLI exit codes: `0` for success, `1` for completed work
  containing operational failures, and `2` for invalid CLI input.

## Data Engineering Design Standards

### Repeatability and idempotency

Data workflows should be safe to rerun:

- create required directories programmatically;
- clearly define overwrite, append, merge, or skip behavior;
- avoid duplicating records unintentionally;
- use temporary output followed by atomic replacement when partial output
  would be misleading;
- clean incomplete temporary artifacts after handled failures;
- retain diagnostic artifacts only when doing so is intentional and
  documented.

### Data integrity

- Validate input shape before transforming or publishing data.
- Fail clearly on corrupt, incomplete, or unexpected input.
- Do not silently discard invalid records unless the requested design defines a
  quarantine or rejection policy.
- Preserve source identifiers, partition information, and lineage where useful.
- Make timestamp formats, time zones, encodings, delimiters, null handling, and
  schema assumptions explicit.
- Use deterministic ordering whenever output order matters to tests or
  downstream consumers.

### Resource usage

- Assume datasets may be larger than local memory.
- Prefer chunked reads, iterators, generators, streaming HTTP, or engine-native
  scans.
- Bound concurrency, queues, retries, and in-memory buffers.
- Close resources promptly.
- Avoid unnecessary copies of large files or tables.
- When introducing parallelism, document what is parallel, the default limit,
  and how failures are aggregated.

### Observability

For new pipelines or multi-stage jobs, expose enough information to understand:

- which source or partition is being processed;
- which stage succeeded or failed;
- row counts or file counts where meaningful;
- elapsed time for material operations;
- retry attempts, if retries exist;
- the final success/failure summary.

Use the standard `logging` module for a growing application. Simple CLI tools
may use concise `print` output when that is consistent with the current design.
Never log credentials, access tokens, connection strings, or sensitive row
contents.

### Configuration

- Keep safe, stable defaults in code.
- Use CLI arguments for normal user-controlled execution choices.
- Use environment variables or an approved secret manager for credentials.
- Never hard-code secrets.
- Validate configuration near program startup and give actionable errors.
- Do not add configuration layers that are not required by the task.

## Download and Filesystem Safety

Preserve the current downloader safeguards:

- accept only HTTP and HTTPS source URLs;
- derive the local filename from the URL path, never from unchecked response
  metadata;
- stream to `<filename>.part`;
- check HTTP status before treating a response as a file;
- replace the ZIP only after the transfer completes;
- remove partial files after handled network or write failures;
- validate all selected ZIP destinations before extracting any of them;
- ensure resolved destinations remain below the intended output directory;
- extract CSV files only;
- delete the ZIP only after extraction succeeds.

Do not use `extractall()` on untrusted archives without complete path
validation. If support for additional archive formats is added, implement
equivalent traversal and resource-exhaustion protections.

Do not run full real-data downloads merely to validate a code change unless the
user requests an integration run. The source files may be large, and one URL is
expected to fail. Prefer mocked tests for routine verification.

## Concurrency Rules

The async and thread-pool implementations are alternative engines with
equivalent observable behavior.

When changing either engine:

- preserve bounded concurrency;
- preserve per-URL result isolation;
- preserve result order according to the input URL list;
- keep response streaming;
- apply equivalent timeouts and cleanup behavior where the libraries allow;
- test the implementation independently;
- add parity tests when shared behavior changes.

Avoid blocking network operations inside async code. Small synchronous
filesystem operations are acceptable in the current downloader, but large or
CPU-intensive extraction work should be moved off the event loop if it becomes
a demonstrated bottleneck.

Do not share mutable, non-thread-safe client state among thread workers without
verifying library guarantees.

## Dependency Management

Declare direct dependencies in `pyproject.toml`:

- runtime dependencies belong in `[project].dependencies`;
- test-only or development dependencies belong in
  `[project.optional-dependencies].test`.

Guidelines:

- prefer the Python standard library when it provides a clear, maintainable
  solution;
- use established packages for complex formats, protocols, or execution
  engines;
- use compatible version ranges rather than unbounded dependencies;
- avoid adding a dependency for a trivial helper;
- update installation documentation when dependencies change;
- do not vendor downloaded packages into the repository.

If future tasks introduce tools such as pandas, PyArrow, DuckDB, Spark, Airflow,
dbt, or cloud SDKs, add only the packages needed by the requested workflow and
document the runtime assumptions.

## Testing Standards

All behavior changes require proportionate tests.

### Unit tests

- Use `pytest`.
- Keep tests deterministic and independent.
- Use `tmp_path` for filesystem behavior.
- Mock HTTP, cloud, database, and external service boundaries.
- Do not require internet access for the normal unit suite.
- Test public behavior rather than private implementation details when
  possible.
- Give tests descriptive names that state the scenario and expected outcome.

### Required scenario categories

For ingestion and download work, consider:

- normal success;
- empty input;
- missing source;
- authentication or authorization failure;
- timeout or connection interruption;
- partial writes and cleanup;
- malformed or corrupt input;
- unexpected schema or archive contents;
- unsafe filenames or traversal attempts;
- duplicate or existing output;
- one failed item in a larger batch;
- deterministic ordering;
- concurrency bounds;
- CLI selection and exit status.

For transformations, consider:

- null values;
- duplicate records;
- type coercion;
- malformed rows;
- boundary timestamps and time zones;
- empty partitions;
- schema evolution;
- deterministic output;
- row-count and key-integrity checks.

For database work, isolate unit tests from live databases. Put genuine
integration tests behind explicit configuration or markers, document their
requirements, and ensure routine `pytest` execution does not contact external
systems.

### Mocking expectations

Mocks should reproduce the protocol actually used by the implementation:

- synchronous and asynchronous context manager behavior;
- streamed chunks rather than a single convenience `.content` value;
- status validation;
- exceptions at realistic boundaries.

Do not weaken production behavior solely to make a mock easier to write.

### Verification baseline

Before handing off a typical Python change, run:

```bash
python -m pytest -v
python -m compileall -q projects/*/src projects/*/tests
```

If the project grows into packages or multiple applications, update these
commands to cover all relevant source directories.

## Documentation Standards

Keep `README.md` synchronized with user-visible behavior.

Update documentation when changing:

- installation or dependencies;
- commands or CLI flags;
- default behavior;
- input or output locations;
- file formats or schemas;
- overwrite and rerun semantics;
- cleanup and failure behavior;
- environment variables or credentials;
- testing commands;
- known expected failures.

Usage examples must state the directory from which they are runnable. Do not
claim that a live integration succeeded unless it was actually executed.
Clearly distinguish mocked test verification from real external-system
verification.

For a new substantial data-engineering component, document:

1. its purpose;
2. inputs and outputs;
3. setup requirements;
4. a quick-start command;
5. configuration;
6. processing and failure semantics;
7. testing;
8. troubleshooting.

## Future Project Organization

Independent exercises use self-contained component directories. Keep their
implementation, tests, README, dependency metadata, and related sample inputs
together.

When the repository gains multiple independent exercises or pipelines, prefer
clear component directories such as:

```text
projects/
└── component_name/
    ├── src/
    ├── tests/
    ├── README.md
    └── pyproject.toml
```

Alternatively, if components form one cohesive application, use a package:

```text
src/
└── de_project/
    ├── ingestion/
    ├── transformation/
    ├── quality/
    └── cli.py
tests/
```

Choose organization based on whether future requests are independent learning
exercises or parts of one pipeline. Preserve backward-compatible commands when
reorganizing existing work.

## Backward Compatibility

Unless the user requests a breaking change, preserve:

- `cd projects/concurrent_downloader && python -m concurrent_downloader`;
- `--implementation async|threads`;
- async as the default implementation;
- `--concurrency` with a default of four;
- the `download_uris` module variable;
- the `DownloadResult` result shape;
- the behavior and exit codes documented in
  `projects/concurrent_downloader/README.md`;
- direct Python calls to `download_with_asyncio()` and
  `download_with_threads()`.

If a breaking change becomes necessary:

1. explain why;
2. update tests and documentation;
3. provide a migration example;
4. retain a compatibility path when practical.

## Security and Privacy

- Never commit API keys, passwords, tokens, private certificates, or connection
  strings.
- Do not print secrets in logs, tests, exceptions, or documentation.
- Treat externally supplied paths, archive members, SQL identifiers, and URLs
  as untrusted input.
- Parameterize database values instead of interpolating them into SQL.
- Give examples with placeholder credentials.
- Use the minimum external permissions needed.
- Do not upload local datasets or user files to external services without
  explicit authorization.
- If a requested dataset may contain personal or regulated information, avoid
  including raw records in fixtures or diagnostics.

## Completion Checklist

Before considering a change complete, confirm:

- [ ] The implementation matches the request and preserves unrelated behavior.
- [ ] Required directories and outputs are created programmatically.
- [ ] Failure, retry, overwrite, and rerun behavior are explicit.
- [ ] External I/O is streamed or bounded where appropriate.
- [ ] Temporary artifacts are cleaned up safely.
- [ ] New behavior has deterministic tests.
- [ ] Routine tests do not require network access or production credentials.
- [ ] The full relevant test suite passes.
- [ ] CLI help and exit codes still behave correctly when applicable.
- [ ] `README.md` reflects user-visible changes.
- [ ] `pyproject.toml` reflects dependency changes.
- [ ] No large data, secrets, environment folders, or caches are included.
- [ ] The final handoff reports tests run and any validation not performed.
