# Concurrent Divvy ZIP Downloader

A Python command-line program for downloading Divvy trip-data ZIP archives,
extracting their CSV files, and removing archives after successful extraction.

The program provides two interchangeable concurrent download engines:

- **`async`** uses `aiohttp` and `asyncio`.
- **`threads`** uses `requests` with `ThreadPoolExecutor`.

The asynchronous engine is used by default. Both engines use the same URL list,
output directory, extraction rules, error handling, and command-line reporting.

## Contents

- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Command-line reference](#command-line-reference)
- [Input and output](#input-and-output)
- [Processing behavior](#processing-behavior)
- [Failure handling](#failure-handling)
- [Security safeguards](#security-safeguards)
- [Running the tests](#running-the-tests)
- [Project structure](#project-structure)
- [Using the module from Python](#using-the-module-from-python)
- [Troubleshooting](#troubleshooting)

## Features

- Creates `downloads/` automatically with Python.
- Derives each local ZIP filename from its source URL.
- Streams response bodies instead of loading entire archives into memory.
- Limits simultaneous downloads with configurable bounded concurrency.
- Extracts CSV files only; unrelated archive members are ignored.
- Preserves CSV names and nested folders found inside an archive.
- Overwrites an existing CSV when a newly extracted member has the same path.
- Deletes a ZIP only after all selected CSV members are extracted successfully.
- Uses temporary `.part` files to distinguish incomplete downloads from valid
  archives.
- Continues processing the batch if an individual URL fails.
- Returns a nonzero process exit code when the batch contains failures.
- Rejects ZIP members that would be extracted outside `downloads/`.

## Requirements

- Python 3.10 or newer
- Internet access when downloading the real datasets

Runtime packages:

- `aiohttp`
- `requests`

Test package:

- `pytest`

The dependencies and supported versions are declared in
[`pyproject.toml`](pyproject.toml).

## Installation

Run these commands from the project directory.

### 1. Create a virtual environment

macOS or Linux:

```bash
python3 -m venv .venv
```

Windows PowerShell:

```powershell
py -m venv .venv
```

### 2. Activate the environment

macOS or Linux:

```bash
source .venv/bin/activate
```

Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install the application

Install runtime dependencies:

```bash
python -m pip install -e .
```

Install runtime and test dependencies:

```bash
python -m pip install -e ".[test]"
```

The editable installation means changes to `src/concurrent_downloader/main.py` are immediately
used without reinstalling the project.

## Quick start

### Use the default asynchronous downloader

```bash
python -m concurrent_downloader
```

Equivalent explicit command:

```bash
python -m concurrent_downloader --implementation async
```

### Use requests with worker threads

```bash
python -m concurrent_downloader --implementation threads
```

### Change the concurrency limit

Run at most two downloads simultaneously:

```bash
python -m concurrent_downloader --implementation async --concurrency 2
```

The option works with either implementation:

```bash
python -m concurrent_downloader --implementation threads --concurrency 2
```

## Command-line reference

```text
usage: concurrent_downloader [-h] [--implementation {async,threads}]
                     [--concurrency CONCURRENCY]

Download and extract the Divvy trip data archives.

options:
  -h, --help
      Show the help message and exit.

  --implementation {async,threads}
      Select the download engine. The default is async.

  --concurrency CONCURRENCY
      Set the maximum number of simultaneous downloads. The default is 4.
      The value must be at least 1.
```

Show the built-in help at any time:

```bash
python -m concurrent_downloader --help
```

### Exit codes

| Code | Meaning |
| ---: | --- |
| `0` | Every URL downloaded and extracted successfully. |
| `1` | One or more downloads or extractions failed. |
| `2` | Invalid command-line input, such as `--concurrency 0`. |

Automation and shell scripts should check the exit code instead of relying only
on printed output.

macOS or Linux example:

```bash
python -m concurrent_downloader
status=$?
if [ "$status" -ne 0 ]; then
    echo "At least one dataset failed"
fi
```

## Input and output

### Source URLs

The fixed URL list is stored in `download_uris` inside
[`src/concurrent_downloader/main.py`](downloader.py):

```python
download_uris = [
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2018_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q2.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q3.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2020_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2220_Q1.zip",
]
```

To change the batch, edit this list and provide complete HTTP or HTTPS URLs
whose URL paths end in filenames.

The `Divvy_Trips_2220_Q1.zip` entry appears likely to be intentionally invalid.
If the server returns an error for it, the program reports that failure after
still processing the other URLs. The final process exit code will be `1`.

### Output directory

All runtime output is placed in:

```text
./downloads/
```

The path is relative to the directory from which the command is run. The
program creates it with:

```python
Path("downloads").mkdir(parents=True, exist_ok=True)
```

No manual directory creation is required.

Example output layout:

```text
downloads/
├── Divvy_Trips_2018_Q4.csv
├── Divvy_Trips_2019_Q1.csv
├── Divvy_Trips_2019_Q2.csv
└── ...
```

The exact CSV names come from the contents of the ZIP files and may differ from
the ZIP filenames.

## Processing behavior

Each URL goes through the following lifecycle:

1. Validate the URL and derive the filename from its path.
2. Download the response in chunks to `<filename>.part`.
3. Validate the HTTP response status.
4. Atomically rename the complete `.part` file to its original ZIP filename.
5. Open the ZIP and select file members ending in `.csv`, case-insensitively.
6. Validate every selected destination to prevent path traversal.
7. Extract the selected CSV files under `downloads/`.
8. Delete the ZIP after extraction completes successfully.
9. Record and print a structured success or failure result.

### Asynchronous implementation

The `async` engine creates one coroutine per URL and uses an
`asyncio.Semaphore` to enforce the concurrency limit. A shared
`aiohttp.ClientSession` handles connection pooling.

Choose this implementation for the default, efficient I/O-oriented workflow:

```bash
python -m concurrent_downloader --implementation async
```

### Thread-pool implementation

The `threads` engine submits one job per URL to a
`concurrent.futures.ThreadPoolExecutor`. Each job streams its HTTP response
with `requests`.

Choose this implementation when demonstrating or comparing conventional
synchronous HTTP code running in worker threads:

```bash
python -m concurrent_downloader --implementation threads
```

Results are returned and reported in the same order as the input URLs even
though individual downloads may finish in a different order.

### Concurrency guidance

The default of four simultaneous downloads is suitable for this small batch.
Increasing the value may improve throughput on a fast connection, but it also:

- opens more simultaneous network connections;
- increases disk-write contention;
- places more load on the remote server;
- can increase the frequency of throttling or transient failures.

Start with the default:

```bash
python -m concurrent_downloader --concurrency 4
```

Use `1` to process serially while retaining the selected implementation:

```bash
python -m concurrent_downloader --concurrency 1
```

## Failure handling

Failures are isolated per URL. A download or extraction failure does not cancel
the remaining batch.

### Network and HTTP failures

Examples include:

- DNS or connection errors;
- connection timeouts;
- HTTP `404`, `403`, or `500` responses;
- interrupted streaming responses;
- local write errors.

When one occurs:

- the temporary `.part` file is removed;
- the failure is recorded;
- the other URLs continue processing.

### Extraction failures

Examples include:

- a corrupt or non-ZIP response;
- an archive containing no CSV members;
- an unsafe archive path;
- an extraction-related filesystem error.

A fully downloaded ZIP is retained when extraction fails. This makes it
possible to inspect the archive and diagnose the issue. Successfully extracted
ZIP files are deleted.

If an old ZIP already exists and a new download completes successfully, the new
download replaces it before extraction.

### Console output

Successful item:

```text
OK   Divvy_Trips_2019_Q1.zip -> Divvy_Trips_2019_Q1.csv
```

Failed item:

```text
FAIL Divvy_Trips_2220_Q1.zip: 404, message='Not Found', ...
```

Mixed batch result:

```text
Completed with 1 failure(s).
```

Failure messages are sent to standard error. Successful messages are sent to
standard output.

### Rerunning after a failure

It is safe to rerun the same command:

- `downloads/` is reused.
- matching CSV output is overwritten.
- successful archives from the previous run are already removed.
- incomplete `.part` files are replaced or removed during the new attempt.

## Security safeguards

ZIP files can contain member names such as `../../outside.csv` or absolute
paths. Extracting those names without validation can write files outside the
intended directory.

Before writing any CSV, the downloader:

1. resolves its intended destination;
2. verifies the destination remains under `downloads/`;
3. rejects the archive if the destination escapes that directory.

All CSV destinations are validated before extraction begins. Non-CSV members
are ignored.

The downloader accepts only `http://` and `https://` URLs with a filename in
the URL path.

## Running the tests

Install the test dependency:

```bash
python -m pip install -e ".[test]"
```

Run the complete suite:

```bash
python -m pytest
```

Run with verbose test names:

```bash
python -m pytest -v
```

Run one test:

```bash
python -m pytest tests/test_main.py::test_async_download_success_and_failure
```

The tests use temporary directories and mocked HTTP responses. They do not
download the real Divvy datasets or require network access.

Coverage includes:

- URL filename extraction and validation;
- output-directory creation and reuse;
- CSV-only extraction;
- replacement of existing CSV output;
- archive deletion after success;
- path-traversal rejection;
- archives containing no CSV files;
- streamed `requests` downloads;
- asynchronous `aiohttp` downloads;
- HTTP failures and partial-file cleanup;
- corrupt ZIP reporting and retention;
- continued processing after an individual failure;
- input-order preservation for thread-pool results;
- bounded concurrency for both implementations;
- implementation selection and CLI exit codes.

At the time this guide was written:

```text
21 passed
```

## Project structure

```text
.
├── README.md
├── pyproject.toml
├── src/
│   └── concurrent_downloader/
│       ├── __init__.py
│       ├── __main__.py
│       └── main.py
└── tests/
    └── test_main.py
```

### `src/concurrent_downloader/main.py`

Contains:

- the fixed source URL list;
- shared filename and extraction helpers;
- the `aiohttp` implementation;
- the `requests`/thread-pool implementation;
- result reporting;
- CLI parsing and the program entry point.

### `tests/test_main.py`

Contains deterministic unit tests and fake HTTP response/session objects for
both download engines.

### `pyproject.toml`

Declares Python compatibility, application dependencies, test dependencies,
and pytest configuration.

## Using the module from Python

The functions can be called directly if command-line execution is not desired.

### Asynchronous API

```python
import asyncio
from pathlib import Path

from concurrent_downloader.main import download_with_asyncio


urls = [
    "https://example.com/archive-one.zip",
    "https://example.com/archive-two.zip",
]

results = asyncio.run(
    download_with_asyncio(
        urls,
        output_dir=Path("downloads"),
        concurrency=4,
    )
)

for result in results:
    print(result.filename, result.success, result.error)
```

Do not call `asyncio.run()` from an environment that already has a running
event loop. In that situation, await the coroutine directly:

```python
results = await download_with_asyncio(urls, Path("downloads"), concurrency=4)
```

### Thread-pool API

```python
from pathlib import Path

from concurrent_downloader.main import download_with_threads


urls = [
    "https://example.com/archive-one.zip",
    "https://example.com/archive-two.zip",
]

results = download_with_threads(
    urls,
    output_dir=Path("downloads"),
    concurrency=4,
)

for result in results:
    print(result.filename, result.success, result.error)
```

### Result object

Each URL produces a `DownloadResult`:

| Field | Type | Description |
| --- | --- | --- |
| `url` | `str` | Original source URL. |
| `filename` | `str` | ZIP filename derived from the URL. |
| `success` | `bool` | Whether download and extraction both succeeded. |
| `extracted_files` | `tuple[Path, ...]` | Extracted CSV paths on success. |
| `error` | `str \| None` | Failure message, or `None` on success. |

Example:

```python
failed = [result for result in results if not result.success]
if failed:
    for result in failed:
        print(f"{result.url}: {result.error}")
```

## Troubleshooting

### `ModuleNotFoundError: No module named 'aiohttp'`

Activate the intended virtual environment and install the project:

```bash
source .venv/bin/activate
python -m pip install -e ".[test]"
```

Confirm which Python is active:

```bash
python -c "import sys; print(sys.executable)"
```

### A download reports `404 Not Found`

Confirm that the URL exists and is spelled correctly. The supplied
`Divvy_Trips_2220_Q1.zip` URL is likely invalid. The other downloads will still
run, but the overall command will exit with code `1`.

### A ZIP remains in `downloads/`

The transfer completed but extraction failed. Review the matching `FAIL`
message. Common causes are a corrupt archive, no CSV files, or an unsafe member
path.

You may inspect the ZIP with:

```bash
python -m zipfile -l downloads/archive-name.zip
```

### A `.part` file appears

A `.part` suffix identifies an in-progress download. Network failures normally
remove it automatically. If a process was forcibly terminated, a stale `.part`
file may remain; a later run for the same URL will replace or clean it up.

### Permission denied

Run the command from a directory where your account can create `downloads/`
and write files. Also confirm that previously created output files are
writable.

### Downloads are slow or unstable

Reduce concurrency:

```bash
python -m concurrent_downloader --concurrency 1
```

You can also try the other engine:

```bash
python -m concurrent_downloader --implementation threads --concurrency 2
```

### The command succeeds but a non-CSV file is missing

This is intentional. The downloader extracts only archive members whose names
end in `.csv`. Other files are ignored.
