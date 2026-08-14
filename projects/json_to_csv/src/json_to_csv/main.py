"""Recursively find JSON files, flatten their records, and write matching CSVs."""

from __future__ import annotations

import argparse
import csv
import glob
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence


DATA_DIR = Path("data")


class JsonConversionError(Exception):
    """Raised when a JSON file cannot be converted safely."""


@dataclass(frozen=True)
class ConversionResult:
    """The outcome of converting one JSON file."""

    source: Path
    destination: Path
    row_count: int
    column_count: int


def discover_json_files(data_dir: Path = DATA_DIR) -> list[Path]:
    """Find JSON files recursively with Python's glob package."""

    if not data_dir.is_dir():
        raise JsonConversionError(f"Data directory does not exist: {data_dir}")

    candidates = glob.iglob(
        "**/*",
        root_dir=data_dir,
        recursive=True,
    )
    return sorted(
        data_dir / relative_path
        for relative_path in candidates
        if (data_dir / relative_path).is_file()
        and Path(relative_path).suffix.lower() == ".json"
    )


def _child_key(parent_key: str, child: str) -> str:
    return f"{parent_key}.{child}" if parent_key else child


def flatten_json(value: Any, parent_key: str = "") -> dict[str, Any]:
    """Flatten nested dictionaries and lists into one CSV-compatible mapping."""

    flattened: dict[str, Any] = {}

    if isinstance(value, dict):
        if not value:
            flattened[parent_key or "value"] = json.dumps(value)
        else:
            for key, child_value in value.items():
                flattened.update(
                    flatten_json(
                        child_value,
                        _child_key(parent_key, str(key)),
                    )
                )
    elif isinstance(value, list):
        if not value:
            flattened[parent_key or "value"] = json.dumps(value)
        else:
            for index, child_value in enumerate(value):
                list_key = f"{parent_key}[{index}]" if parent_key else f"[{index}]"
                flattened.update(flatten_json(child_value, list_key))
    else:
        flattened[parent_key or "value"] = value

    return flattened


def records_from_json(document: Any) -> list[dict[str, Any]]:
    """Convert a JSON document into flattened rows."""

    if isinstance(document, list):
        return [flatten_json(record) for record in document]
    return [flatten_json(document)]


def union_headers(records: Iterable[dict[str, Any]]) -> list[str]:
    """Return all field names in deterministic first-seen order."""

    headers: list[str] = []
    seen: set[str] = set()
    for record in records:
        for field_name in record:
            if field_name not in seen:
                seen.add(field_name)
                headers.append(field_name)
    return headers


def _load_json(source: Path) -> Any:
    try:
        with source.open("r", encoding="utf-8") as input_file:
            return json.load(input_file)
    except (json.JSONDecodeError, OSError, UnicodeError) as exc:
        raise JsonConversionError(f"Could not read {source}: {exc}") from exc


def convert_json_file(source: Path) -> ConversionResult:
    """Convert one JSON document to a same-directory CSV file."""

    document = _load_json(source)
    records = records_from_json(document)
    headers = union_headers(records)
    if not headers:
        raise JsonConversionError(f"JSON produced no CSV columns: {source}")

    destination = source.with_suffix(".csv")
    partial = destination.with_name(f"{destination.name}.part")

    try:
        with partial.open("w", encoding="utf-8", newline="") as output_file:
            writer = csv.DictWriter(
                output_file,
                fieldnames=headers,
                extrasaction="raise",
            )
            writer.writeheader()
            writer.writerows(records)
        partial.replace(destination)
    except (csv.Error, OSError, ValueError) as exc:
        partial.unlink(missing_ok=True)
        raise JsonConversionError(
            f"Could not write {destination}: {exc}"
        ) from exc

    return ConversionResult(
        source=source,
        destination=destination,
        row_count=len(records),
        column_count=len(headers),
    )


def convert_directory(
    data_dir: Path = DATA_DIR,
) -> tuple[list[ConversionResult], list[str]]:
    """Convert every recursive JSON file and collect per-file failures."""

    json_files = discover_json_files(data_dir)
    if not json_files:
        raise JsonConversionError(f"No JSON files found under {data_dir}")

    results: list[ConversionResult] = []
    errors: list[str] = []
    for source in json_files:
        try:
            results.append(convert_json_file(source))
        except JsonConversionError as exc:
            errors.append(str(exc))
    return results, errors


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Recursively find JSON files, flatten nested values, and write "
            "one CSV beside each source file."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DATA_DIR,
        help=f"directory to crawl recursively (default: {DATA_DIR})",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        results, errors = convert_directory(args.data_dir)
    except JsonConversionError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    for result in results:
        print(
            f"Converted {result.source} -> {result.destination} "
            f"({result.row_count} row(s), {result.column_count} column(s))"
        )
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)

    print(
        f"Completed: {len(results)} converted, {len(errors)} failed.",
        file=sys.stderr if errors else sys.stdout,
    )
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
