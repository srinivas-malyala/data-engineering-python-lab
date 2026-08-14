"""Download and stream the first WET file listed in a Common Crawl manifest."""

from __future__ import annotations

import argparse
import gzip
import sys
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence, TextIO
from urllib.parse import urlparse

import boto3
from botocore import UNSIGNED
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError


BUCKET = "commoncrawl"
MANIFEST_KEY = "crawl-data/CC-MAIN-2022-05/wet.paths.gz"
AWS_REGION = "us-east-1"
OUTPUT_DIR = Path("downloads")
CHUNK_SIZE = 64 * 1024


class CommonCrawlError(Exception):
    """Base exception for expected manifest and archive errors."""


@dataclass(frozen=True)
class S3Object:
    """An S3 bucket and object key."""

    bucket: str
    key: str

    @property
    def uri(self) -> str:
        return f"s3://{self.bucket}/{self.key}"


@dataclass(frozen=True)
class CommonCrawlResult:
    """Summary of a completed Common Crawl streaming run."""

    manifest: S3Object
    wet_object: S3Object
    local_path: Path
    lines_printed: int


def create_s3_client(unsigned: bool = False):
    """Create an S3 client for Common Crawl, optionally without signing."""

    config_options = {
        "retries": {"max_attempts": 5, "mode": "standard"},
    }
    if unsigned:
        config_options["signature_version"] = UNSIGNED
    config = Config(**config_options)
    return boto3.client("s3", region_name=AWS_REGION, config=config)


def parse_s3_reference(reference: str, default_bucket: str) -> S3Object:
    """Parse a manifest line containing an object key or an s3:// URI."""

    value = reference.strip()
    if not value:
        raise CommonCrawlError("The first manifest line is empty")

    if value.startswith("s3://"):
        parsed = urlparse(value)
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        if parsed.params or parsed.query or parsed.fragment:
            raise CommonCrawlError(f"Unsupported S3 URI: {value!r}")
    elif "://" in value:
        raise CommonCrawlError(
            f"Manifest entry is not an S3 URI or object key: {value!r}"
        )
    else:
        bucket = default_bucket
        key = value.lstrip("/")

    if not bucket or not key or key.endswith("/"):
        raise CommonCrawlError(f"Invalid S3 object reference: {value!r}")
    return S3Object(bucket=bucket, key=key)


def read_first_manifest_object(
    s3_client,
    bucket: str = BUCKET,
    manifest_key: str = MANIFEST_KEY,
) -> S3Object:
    """Read the first decompressed manifest line without writing it to disk."""

    response = s3_client.get_object(Bucket=bucket, Key=manifest_key)
    body = response.get("Body")
    if body is None:
        raise CommonCrawlError("S3 manifest response did not contain a body")

    try:
        with closing(body):
            with gzip.GzipFile(fileobj=body, mode="rb") as manifest:
                first_line = manifest.readline()
    except (gzip.BadGzipFile, EOFError, OSError) as exc:
        raise CommonCrawlError(
            f"Could not decompress manifest s3://{bucket}/{manifest_key}: {exc}"
        ) from exc

    try:
        reference = first_line.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CommonCrawlError(
            "The first manifest line is not valid UTF-8"
        ) from exc
    return parse_s3_reference(reference, default_bucket=bucket)


def download_s3_object(
    s3_client,
    s3_object: S3Object,
    output_dir: Path = OUTPUT_DIR,
) -> Path:
    """Download an S3 object to a temporary file, then publish it atomically."""

    filename = Path(s3_object.key).name
    if not filename:
        raise CommonCrawlError(
            f"S3 key does not contain a filename: {s3_object.key!r}"
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    destination = output_dir / filename
    partial = output_dir / f"{filename}.part"

    try:
        with partial.open("wb") as target:
            s3_client.download_fileobj(
                s3_object.bucket,
                s3_object.key,
                target,
            )
        partial.replace(destination)
    except (BotoCoreError, ClientError, OSError):
        partial.unlink(missing_ok=True)
        raise

    return destination


def print_gzip_lines(
    archive_path: Path,
    output: TextIO | None = None,
) -> int:
    """Decompress archive_path incrementally and write each line to output."""

    active_output = output or sys.stdout
    lines_printed = 0
    try:
        with gzip.open(
            archive_path,
            mode="rt",
            encoding="utf-8",
            errors="replace",
            newline="",
        ) as wet_file:
            for line in wet_file:
                active_output.write(line)
                if not line.endswith(("\n", "\r")):
                    active_output.write("\n")
                lines_printed += 1
    except (gzip.BadGzipFile, EOFError, OSError) as exc:
        raise CommonCrawlError(
            f"Could not stream gzip file {archive_path}: {exc}"
        ) from exc
    return lines_printed


def run(
    bucket: str = BUCKET,
    manifest_key: str = MANIFEST_KEY,
    output_dir: Path = OUTPUT_DIR,
    s3_client=None,
    unsigned: bool = False,
    output: TextIO | None = None,
    diagnostics: TextIO | None = None,
) -> CommonCrawlResult:
    """Run the manifest lookup, WET download, and line streaming workflow."""

    active_client = s3_client or create_s3_client(unsigned=unsigned)
    active_diagnostics = diagnostics or sys.stderr
    manifest = S3Object(bucket=bucket, key=manifest_key)

    wet_object = read_first_manifest_object(
        active_client,
        bucket=bucket,
        manifest_key=manifest_key,
    )
    print(f"First WET object: {wet_object.uri}", file=active_diagnostics)

    local_path = download_s3_object(
        active_client,
        wet_object,
        output_dir=output_dir,
    )
    print(f"Saved WET archive: {local_path}", file=active_diagnostics)

    lines_printed = print_gzip_lines(local_path, output=output)
    print(f"Lines printed: {lines_printed}", file=active_diagnostics)
    return CommonCrawlResult(
        manifest=manifest,
        wet_object=wet_object,
        local_path=local_path,
        lines_printed=lines_printed,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Read a Common Crawl WET manifest from S3, download its first "
            "archive, and stream every decompressed line to stdout."
        )
    )
    parser.add_argument(
        "--bucket",
        default=BUCKET,
        help=f"manifest S3 bucket (default: {BUCKET})",
    )
    parser.add_argument(
        "--manifest-key",
        default=MANIFEST_KEY,
        help=f"gzip manifest object key (default: {MANIFEST_KEY})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=OUTPUT_DIR,
        help=f"WET archive download directory (default: {OUTPUT_DIR})",
    )
    parser.add_argument(
        "--unsigned",
        action="store_true",
        help=(
            "disable AWS request signing; current Common Crawl S3 policy "
            "normally requires an authenticated AWS identity"
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        run(
            bucket=args.bucket,
            manifest_key=args.manifest_key,
            output_dir=args.output_dir,
            unsigned=args.unsigned,
        )
    except (CommonCrawlError, BotoCoreError, ClientError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
