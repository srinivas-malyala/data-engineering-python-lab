# Recursive JSON-to-CSV Converter

## Purpose

`src/json_to_csv/main.py` recursively searches `data/` for JSON files, flattens nested
dictionaries and lists, and writes one CSV beside each JSON source.

It uses only Python standard-library packages for the conversion:

- `glob` for recursive discovery;
- `json` for loading input;
- `csv` for output;
- `pathlib` for safe path handling.

## Installation

From the `json_to_csv/` project directory:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
```

The converter has no third-party runtime dependencies. The optional `test`
extra installs `pytest`.

## Usage

From the `json_to_csv/` project directory:

```bash
python -m json_to_csv
```

Use another root directory:

```bash
python -m json_to_csv --data-dir path/to/data
```

Show CLI help:

```bash
python -m json_to_csv --help
```

## Input and output mapping

Each `.json` or `.JSON` file receives a same-directory `.csv` file:

```text
data/file-1.json
data/file-1.csv

data/some_folder/other_folder/file-2.json
data/some_folder/other_folder/file-2.csv
```

Unrelated files and CSVs without a JSON counterpart are not changed.

Existing matching CSV files are replaced after the new CSV has been written
successfully.

## Recursive discovery

The converter uses `glob.iglob()` with `recursive=True`:

```python
glob.iglob("**/*", root_dir=data_dir, recursive=True)
```

Discovered paths are filtered to regular files whose suffix equals `.json`
case-insensitively. Results are sorted to make processing and console output
deterministic.

## Flattening rules

### Dictionaries

Nested dictionary keys use dot notation.

Input:

```json
{
  "geolocation": {
    "type": "Point"
  }
}
```

CSV header:

```text
geolocation.type
```

### Lists

List positions use zero-based bracket notation.

Input:

```json
{
  "geolocation": {
    "coordinates": [-99.9, 16.88333]
  }
}
```

CSV headers and values:

```text
geolocation.coordinates[0] = -99.9
geolocation.coordinates[1] = 16.88333
```

Lists containing dictionaries are recursively flattened in the same way:

```text
items[0].name
items[1].name
```

### Empty containers

Empty dictionaries and lists are retained as JSON text:

```text
{}
[]
```

This prevents an explicitly empty field from disappearing completely.

### Null and Boolean values

Python's `csv` writer serializes null values as blank cells and Boolean values
as `True` or `False`.

## Root document shapes

### Root object

A root JSON object creates one CSV row:

```json
{"id": 1, "name": "example"}
```

```csv
id,name
1,example
```

### Root array

A root JSON array creates one CSV row per array item:

```json
[
  {"id": 1, "details": {"color": "red"}},
  {"id": 2, "details": {"size": "large"}}
]
```

The converter creates a union of fields in first-seen order:

```csv
id,details.color,details.size
1,red,
2,,large
```

This supports ragged records whose nested fields differ from row to row.

An empty root array is rejected because it cannot provide CSV columns.

## Atomic output

Each CSV is initially written as:

```text
<filename>.csv.part
```

After the header and all rows are written successfully, the temporary file
atomically replaces the final `.csv`.

Handled write failures remove the `.part` file, preventing an incomplete CSV
from appearing as a valid result.

## Batch failure behavior

One malformed JSON file does not stop other files from converting.

The script:

1. records the individual error;
2. continues processing remaining JSON files;
3. prints successful conversions to stdout;
4. prints errors to stderr;
5. exits with code `1` if any file failed.

Exit codes:

| Code | Meaning |
| ---: | --- |
| `0` | Every discovered JSON file converted successfully. |
| `1` | Missing directory, no JSON files, or one or more conversion failures. |
| `2` | Invalid CLI arguments. |

## Current data conversion

The current `data/` tree contains four JSON files. Each produced one row and
twelve columns:

```text
data/enough_already/file-4.csv
data/file-1.csv
data/other_folder/file-3.csv
data/some_folder/other_folder/file-2.csv
```

The geolocation columns are:

```text
geolocation.type
geolocation.coordinates[0]
geolocation.coordinates[1]
```

## Python API

Discover files:

```python
from pathlib import Path

from json_to_csv.main import discover_json_files


files = discover_json_files(Path("data"))
```

Flatten a value:

```python
from json_to_csv.main import flatten_json


flat = flatten_json(
    {
        "type": "Point",
        "coordinates": [-99.9, 16.88333],
    }
)
```

Convert one file:

```python
from pathlib import Path

from json_to_csv.main import convert_json_file


result = convert_json_file(Path("data/file-1.json"))
print(result.destination)
```

Convert the complete tree:

```python
from pathlib import Path

from json_to_csv.main import convert_directory


results, errors = convert_directory(Path("data"))
```

## Testing

Run the focused tests:

```bash
python -m pytest -v tests/test_main.py
```

Run the complete repository suite:

```bash
python -m pytest -v
```

Coverage includes:

- recursive discovery;
- uppercase and lowercase JSON suffixes;
- missing directories;
- nested dictionaries;
- nested and coordinate lists;
- empty containers and nulls;
- root arrays;
- ragged union headers;
- flattened CSV headers and values;
- atomic replacement;
- malformed JSON;
- continued batch processing;
- empty arrays;
- CLI summary and exit behavior.

Tests use temporary directories and do not modify the real `data/` tree.

## Troubleshooting

### No JSON files found

Confirm the requested directory exists and contains files ending in `.json` or
`.JSON`:

```bash
python -m json_to_csv --data-dir data
```

### A JSON file fails to parse

The error includes the source filename and JSON parser location. Correct the
invalid JSON and rerun the command. Other valid files will still be converted.

### Fields are blank in some rows

This is expected for ragged root arrays. The header contains the union of all
fields, and records without a particular field receive an empty cell.

### A matching CSV already exists

The converter intentionally replaces it after successfully writing the new
`.part` file. Unrelated CSV files remain untouched.
