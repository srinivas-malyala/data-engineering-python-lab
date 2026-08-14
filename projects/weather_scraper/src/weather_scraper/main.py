"""Scrape NOAA's directory index and report maximum hourly temperatures."""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup


INDEX_URL = (
    "https://www.ncei.noaa.gov/data/local-climatological-data/doc/"
)
TARGET_TIMESTAMP = "2023-08-16 15:07"
OUTPUT_DIR = Path("downloads")
TEMPERATURE_COLUMN = "HourlyDryBulbTemperatureF"
CHUNK_SIZE = 64 * 1024
CONNECT_TIMEOUT_SECONDS = 10
READ_TIMEOUT_SECONDS = 120


class WeatherScraperError(Exception):
    """Base exception for expected scraper and data errors."""


class TimestampNotFoundError(WeatherScraperError):
    """Raised when the directory has no file with the requested timestamp."""


class AmbiguousTimestampError(WeatherScraperError):
    """Raised when multiple files have the requested timestamp."""


class WeatherDataError(WeatherScraperError):
    """Raised when a downloaded CSV cannot produce a maximum temperature."""


@dataclass(frozen=True)
class DirectoryEntry:
    """One file entry scraped from the NOAA directory table."""

    filename: str
    href: str
    last_modified: str


@dataclass(frozen=True)
class WeatherResult:
    """Output produced by one complete scrape, download, and analysis run."""

    entry: DirectoryEntry
    file_url: str
    local_path: Path
    maximum_temperature: float
    records: pd.DataFrame


def normalize_timestamp(value: str) -> str:
    """Normalize HTML whitespace without altering the timestamp itself."""

    return " ".join(value.split())


def parse_directory_entries(html: str) -> list[DirectoryEntry]:
    """Parse CSV file entries from NOAA's HTML directory table."""

    soup = BeautifulSoup(html, "html.parser")
    entries: list[DirectoryEntry] = []

    for row in soup.select("table tr"):
        cells = row.find_all("td")
        if len(cells) < 2:
            continue

        link = cells[0].find("a", href=True)
        if link is None:
            continue

        filename = link.get_text(strip=True)
        href = str(link["href"]).strip()
        last_modified = normalize_timestamp(cells[1].get_text(" ", strip=True))
        if (
            filename
            and filename.lower().endswith(".csv")
            and href
            and last_modified
        ):
            entries.append(
                DirectoryEntry(
                    filename=filename,
                    href=href,
                    last_modified=last_modified,
                )
            )

    return entries


def find_entry_by_timestamp(
    html: str,
    target_timestamp: str,
) -> DirectoryEntry:
    """Return the unique CSV entry matching target_timestamp."""

    normalized_target = normalize_timestamp(target_timestamp)
    matches = [
        entry
        for entry in parse_directory_entries(html)
        if entry.last_modified == normalized_target
    ]

    if not matches:
        raise TimestampNotFoundError(
            "No CSV file was found with Last Modified timestamp "
            f"{normalized_target!r}. The NOAA directory may have changed."
        )
    if len(matches) > 1:
        filenames = ", ".join(entry.filename for entry in matches)
        raise AmbiguousTimestampError(
            f"{len(matches)} CSV files have Last Modified timestamp "
            f"{normalized_target!r}: {filenames}"
        )
    return matches[0]


def build_file_url(index_url: str, entry: DirectoryEntry) -> str:
    """Build and validate a same-directory HTTP(S) URL for an entry."""

    base = urlparse(index_url)
    file_url = urljoin(index_url, entry.href)
    candidate = urlparse(file_url)
    expected_prefix = base.path if base.path.endswith("/") else f"{base.path}/"

    if (
        base.scheme not in {"http", "https"}
        or candidate.scheme != base.scheme
        or candidate.netloc != base.netloc
        or not candidate.path.startswith(expected_prefix)
        or Path(candidate.path).name != entry.filename
    ):
        raise WeatherScraperError(
            f"Unsafe or unexpected file link in directory: {entry.href!r}"
        )
    return file_url


def fetch_directory_html(
    session: requests.Session,
    index_url: str,
) -> str:
    """Fetch NOAA's HTML directory index."""

    with session.get(
        index_url,
        timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
    ) as response:
        response.raise_for_status()
        return response.text


def download_csv(
    session: requests.Session,
    file_url: str,
    output_dir: Path,
) -> Path:
    """Stream a CSV to disk using a temporary file and atomic replacement."""

    filename = Path(urlparse(file_url).path).name
    if not filename or not filename.lower().endswith(".csv"):
        raise WeatherScraperError(f"URL does not identify a CSV file: {file_url}")

    output_dir.mkdir(parents=True, exist_ok=True)
    destination = output_dir / filename
    partial = output_dir / f"{filename}.part"

    try:
        with session.get(
            file_url,
            stream=True,
            timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
        ) as response:
            response.raise_for_status()
            with partial.open("wb") as target:
                for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        target.write(chunk)
        partial.replace(destination)
    except (requests.RequestException, OSError):
        partial.unlink(missing_ok=True)
        raise

    return destination


def find_maximum_temperature_records(
    csv_path: Path,
) -> tuple[float, pd.DataFrame]:
    """Load a NOAA CSV and return all rows tied for maximum hourly temperature."""

    try:
        weather = pd.read_csv(csv_path, low_memory=False)
    except (OSError, pd.errors.ParserError, UnicodeError) as exc:
        raise WeatherDataError(f"Could not read {csv_path.name}: {exc}") from exc

    if TEMPERATURE_COLUMN not in weather.columns:
        raise WeatherDataError(
            f"CSV is missing required column {TEMPERATURE_COLUMN!r}"
        )

    # NOAA quality flags may append an "s" to an otherwise numeric value.
    temperature_text = weather[TEMPERATURE_COLUMN].astype("string").str.strip()
    cleaned = temperature_text.str.extract(
        r"^([+-]?(?:\d+(?:\.\d*)?|\.\d+))",
        expand=False,
    )
    numeric_temperature = pd.to_numeric(cleaned, errors="coerce")

    if not numeric_temperature.notna().any():
        raise WeatherDataError(
            f"Column {TEMPERATURE_COLUMN!r} contains no numeric values"
        )

    maximum = float(numeric_temperature.max())
    maximum_rows = weather.loc[numeric_temperature.eq(maximum)].copy()
    maximum_rows[TEMPERATURE_COLUMN] = numeric_temperature.loc[
        maximum_rows.index
    ]
    return maximum, maximum_rows


def run(
    index_url: str = INDEX_URL,
    target_timestamp: str = TARGET_TIMESTAMP,
    output_dir: Path = OUTPUT_DIR,
    session: requests.Session | None = None,
) -> WeatherResult:
    """Run the complete NOAA scrape, download, and Pandas analysis workflow."""

    owns_session = session is None
    active_session = session or requests.Session()
    try:
        html = fetch_directory_html(active_session, index_url)
        entry = find_entry_by_timestamp(html, target_timestamp)
        file_url = build_file_url(index_url, entry)
        local_path = download_csv(active_session, file_url, output_dir)
        maximum, records = find_maximum_temperature_records(local_path)
        return WeatherResult(
            entry=entry,
            file_url=file_url,
            local_path=local_path,
            maximum_temperature=maximum,
            records=records,
        )
    finally:
        if owns_session:
            active_session.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Scrape a NOAA directory for a timestamped CSV, download it, "
            "and print rows with the highest hourly dry-bulb temperature."
        )
    )
    parser.add_argument(
        "--index-url",
        default=INDEX_URL,
        help=f"NOAA directory URL (default: {INDEX_URL})",
    )
    parser.add_argument(
        "--timestamp",
        default=TARGET_TIMESTAMP,
        help=f"exact Last Modified value (default: {TARGET_TIMESTAMP})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=OUTPUT_DIR,
        help=f"download directory (default: {OUTPUT_DIR})",
    )
    return parser


def print_result(result: WeatherResult) -> None:
    """Print discovery details and all maximum-temperature records."""

    print(f"Matched file: {result.entry.filename}")
    print(f"Last modified: {result.entry.last_modified}")
    print(f"Download URL: {result.file_url}")
    print(f"Saved to: {result.local_path}")
    print(
        f"Highest {TEMPERATURE_COLUMN}: "
        f"{result.maximum_temperature:g}"
    )
    print(f"Matching record(s): {len(result.records)}")
    print(result.records.to_string(index=False))


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = run(
            index_url=args.index_url,
            target_timestamp=args.timestamp,
            output_dir=args.output_dir,
        )
    except (
        WeatherScraperError,
        requests.RequestException,
        OSError,
    ) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print_result(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
