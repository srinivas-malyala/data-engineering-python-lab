# NOAA Weather Scraper and Maximum Temperature Analyzer

## Purpose

`src/weather_scraper/main.py` performs a small end-to-end data-engineering workflow:

1. downloads an HTML directory listing from NOAA;
2. scrapes the table for a CSV with an exact `Last modified` timestamp;
3. safely builds the corresponding file URL;
4. streams the CSV into `downloads/`;
5. loads the file with Pandas;
6. finds every row tied for the highest `HourlyDryBulbTemperatureF`;
7. prints the discovery details and matching records to the terminal.

The default directory is the official NOAA National Centers for Environmental
Information (NCEI) Local Climatological Data documentation directory:

```text
https://www.ncei.noaa.gov/data/local-climatological-data/doc/
```

## Installation

From the `weather_scraper/` project directory:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
```

The scraper uses:

- `requests` for HTML and CSV downloads;
- `beautifulsoup4` for HTML table parsing;
- `pandas` for CSV loading and temperature analysis.

## Basic usage

Run with the requested default timestamp:

```bash
python -m weather_scraper
```

Equivalent explicit command:

```bash
python -m weather_scraper \
  --timestamp "2023-08-16 15:07"
```

The CSV is written to `./downloads/`. The directory is created by Python when
needed.

## Current NOAA source

The current defaults select NOAA's sample Local Climatological Data CSV:

| Setting | Value |
| --- | --- |
| Directory | `https://www.ncei.noaa.gov/data/local-climatological-data/doc/` |
| Last modified | `2023-08-16 15:07` |
| Matched file | `LCD_sample_csv.csv` |
| Temperature column | `HourlyDryBulbTemperatureF` |

The directory remains a live resource, so modification timestamps may change.
If that happens, inspect the current directory and supply the new timestamp:

```bash
python -m weather_scraper \
  --timestamp "CURRENT-YYYY-MM-DD HH:MM"
```

The scraper deliberately refuses to guess when a timestamp is absent or matches
multiple CSV files.

## Command-line reference

```text
usage: weather_scraper [-h] [--index-url INDEX_URL]
                          [--timestamp TIMESTAMP]
                          [--output-dir OUTPUT_DIR]

Scrape a NOAA directory for a timestamped CSV, download it, and print rows
with the highest hourly dry-bulb temperature.
```

### `--timestamp`

Exact value from the directory's `Last modified` column:

```bash
python -m weather_scraper --timestamp "2023-08-16 15:07"
```

Whitespace at the beginning, end, or between the date and time is normalized.
The timestamp value itself is not rounded or interpreted in another time zone.

The match must be unique:

- no matching CSV produces an error;
- one matching CSV is downloaded;
- multiple matching CSVs produce an ambiguity error listing their filenames.

### `--index-url`

Override the source directory:

```bash
python -m weather_scraper \
  --index-url "https://www.ncei.noaa.gov/data/local-climatological-data/access/2020/" \
  --timestamp "YYYY-MM-DD HH:MM"
```

The discovered file link must remain on the same origin and below the supplied
directory path.

### `--output-dir`

Choose a local download directory:

```bash
python -m weather_scraper \
  --timestamp "YYYY-MM-DD HH:MM" \
  --output-dir weather-data
```

Default:

```text
downloads/
```

### Exit codes

| Code | Meaning |
| ---: | --- |
| `0` | The file was found, downloaded, analyzed, and printed. |
| `1` | Scraping, matching, downloading, CSV loading, or analysis failed. |
| `2` | The command-line arguments were invalid. |

## How the scraper works

NOAA serves an Apache-style HTML table. Each data row contains:

```html
<tr>
  <td><a href="station.csv">station.csv</a></td>
  <td align="right">2023-08-16 15:07</td>
  <td align="right">123456</td>
  <td>&nbsp;</td>
</tr>
```

`parse_directory_entries()`:

1. parses the page with `BeautifulSoup`;
2. iterates over table rows;
3. requires at least two data cells;
4. reads the filename and `href` from the first cell;
5. reads the modification timestamp from the second cell;
6. retains CSV links only.

`find_entry_by_timestamp()` compares the normalized target with every scraped
CSV entry and requires exactly one match.

## Download behavior

After discovery, `build_file_url()` resolves the relative link with
`urllib.parse.urljoin`.

Before downloading it verifies that:

- the index uses HTTP or HTTPS;
- the resulting URL has the same scheme and host as the index;
- its path remains below the index directory;
- the URL filename matches the scraped filename;
- the resource ends in `.csv`.

The response is streamed in 64 KiB chunks to:

```text
downloads/<filename>.csv.part
```

After the complete response is written, the temporary file atomically replaces:

```text
downloads/<filename>.csv
```

Handled network or filesystem failures remove the `.part` file.

## Pandas analysis

The downloaded file is loaded with:

```python
pd.read_csv(csv_path, low_memory=False)
```

The CSV must contain:

```text
HourlyDryBulbTemperatureF
```

NOAA observations can contain quality flags such as:

```text
91s
```

The analysis extracts the leading signed numeric value and converts it with
`pandas.to_numeric`. Empty or malformed values become missing values and do not
participate in the maximum calculation.

The highest valid numeric value is calculated, and every row tied for that
value is returned:

```python
maximum_rows = weather.loc[numeric_temperature.eq(maximum)]
```

This is preferable to `idxmax()`, which would return only the first occurrence
and omit ties.

## Example output

For a successful live match, output follows this structure:

```text
Matched file: LCD_sample_csv.csv
Last modified: 2023-08-16 15:07
Download URL: https://www.ncei.noaa.gov/.../LCD_sample_csv.csv
Saved to: downloads/LCD_sample_csv.csv
Highest HourlyDryBulbTemperatureF: 67
Matching record(s): 2
<the complete matching Pandas rows>
```

The records retain all original CSV columns. The displayed
`HourlyDryBulbTemperatureF` values are numeric after quality-flag cleaning.

## Python API

Run the full workflow:

```python
from pathlib import Path

from weather_scraper.main import run


result = run(
    target_timestamp="YYYY-MM-DD HH:MM",
    output_dir=Path("downloads"),
)

print(result.entry.filename)
print(result.maximum_temperature)
print(result.records)
```

Analyze an existing NOAA CSV without downloading it:

```python
from pathlib import Path

from weather_scraper.main import find_maximum_temperature_records


maximum, records = find_maximum_temperature_records(
    Path("downloads/station.csv")
)
print(maximum)
print(records)
```

Parse saved or fixture HTML:

```python
from weather_scraper.main import find_entry_by_timestamp


entry = find_entry_by_timestamp(
    html,
    "2023-08-16 15:07",
)
print(entry.filename)
```

## Tests

The test suite does not contact NOAA or download real datasets:

```bash
python -m pytest -v
```

Run only the weather scraper tests:

```bash
python -m pytest -v tests/test_main.py
```

Coverage includes:

- parsing the actual table shape;
- filtering non-CSV links;
- whitespace normalization;
- missing and duplicate timestamps;
- safe URL construction;
- cross-origin, parent-directory, and filename mismatch rejection;
- streamed downloads and `.part` cleanup;
- missing and nonnumeric temperature data;
- NOAA-style quality flags;
- tied maximum-temperature records;
- complete workflow orchestration;
- session ownership;
- CLI output and failure exit codes.

## Troubleshooting

### The timestamp is not found

Open the index URL and confirm the timestamp still appears. NOAA can regenerate
historical station files, which changes their modification times.

Never choose a similarly timed file unless the station identity is known.

### Multiple files have the timestamp

Modification timestamps have only minute precision, so duplicates are possible.
The program refuses to select arbitrarily. Use another uniquely identifying
requirement or obtain the expected filename from the data provider.

### The CSV has no numeric temperature values

Confirm the downloaded file is a NOAA Local Climatological Data CSV and that it
contains usable `HourlyDryBulbTemperatureF` observations.

### A request times out

NOAA's directory is large and can respond slowly. The program allows 10 seconds
to connect and 120 seconds to read a response. Retry later and check local
network or proxy settings.

### The download leaves no CSV

Review the printed error. Failed transfers clean their `.part` files and do not
publish incomplete CSVs under the final filename.
