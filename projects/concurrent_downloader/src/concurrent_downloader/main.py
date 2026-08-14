"""Download and extract the Divvy trip data archives.

The default implementation uses aiohttp.  Pass ``--implementation threads``
to use requests with a ThreadPoolExecutor instead.
"""

from __future__ import annotations

import argparse
import asyncio
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence
from urllib.parse import unquote, urlparse
from zipfile import BadZipFile, ZipFile

import aiohttp
import requests


download_uris = [
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2018_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q2.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q3.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2020_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2220_Q1.zip",
]

DOWNLOAD_DIR = Path("downloads")
DEFAULT_CONCURRENCY = 4
CHUNK_SIZE = 64 * 1024
REQUEST_TIMEOUT_SECONDS = 60


@dataclass(frozen=True)
class DownloadResult:
    """The outcome of downloading and extracting one URL."""

    url: str
    filename: str
    success: bool
    extracted_files: tuple[Path, ...] = ()
    error: str | None = None


def filename_from_url(url: str) -> str:
    """Return a safe filename from an HTTP(S) URL."""

    parsed = urlparse(url)
    filename = Path(unquote(parsed.path)).name
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or not filename:
        raise ValueError(f"URL does not contain a valid HTTP filename: {url!r}")
    if filename in {".", ".."}:
        raise ValueError(f"Unsafe filename in URL: {url!r}")
    return filename


def create_download_dir(output_dir: Path = DOWNLOAD_DIR) -> Path:
    """Create the output directory if necessary and return it."""

    output_dir.mkdir(parents=True, exist_ok=True)
    return output_dir


def _safe_destination(output_dir: Path, member_name: str) -> Path:
    """Resolve a ZIP member under output_dir or reject path traversal."""

    destination = (output_dir / member_name).resolve()
    root = output_dir.resolve()
    try:
        destination.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"Unsafe path in ZIP archive: {member_name!r}") from exc
    return destination


def extract_csv_files(zip_path: Path, output_dir: Path) -> tuple[Path, ...]:
    """Extract CSV members safely and delete the ZIP after full success."""

    with ZipFile(zip_path) as archive:
        csv_members = [
            member
            for member in archive.infolist()
            if not member.is_dir() and Path(member.filename).suffix.lower() == ".csv"
        ]
        if not csv_members:
            raise ValueError(f"Archive contains no CSV files: {zip_path.name}")

        destinations = [
            _safe_destination(output_dir, member.filename) for member in csv_members
        ]

        extracted: list[Path] = []
        for member, destination in zip(csv_members, destinations):
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member) as source, destination.open("wb") as target:
                shutil.copyfileobj(source, target, length=CHUNK_SIZE)
            extracted.append(destination)

    zip_path.unlink()
    return tuple(extracted)


def _failure(url: str, filename: str, exc: BaseException) -> DownloadResult:
    try:
        message = str(exc).strip() or exc.__class__.__name__
    except Exception:
        # Exception formatters can depend on optional response metadata.
        message = exc.__class__.__name__
    return DownloadResult(url=url, filename=filename, success=False, error=message)


def _extract_result(url: str, filename: str, zip_path: Path) -> DownloadResult:
    try:
        extracted = extract_csv_files(zip_path, zip_path.parent)
    except (BadZipFile, OSError, ValueError) as exc:
        # Keep a completely downloaded ZIP when extraction fails for diagnosis.
        return _failure(url, filename, exc)
    return DownloadResult(
        url=url,
        filename=filename,
        success=True,
        extracted_files=extracted,
    )


def download_with_requests(
    url: str,
    output_dir: Path,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
) -> DownloadResult:
    """Download and extract one URL using requests."""

    filename = filename_from_url(url)
    zip_path = output_dir / filename
    part_path = output_dir / f"{filename}.part"

    try:
        with requests.get(url, stream=True, timeout=timeout) as response:
            response.raise_for_status()
            with part_path.open("wb") as target:
                for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        target.write(chunk)
        part_path.replace(zip_path)
    except (requests.RequestException, OSError) as exc:
        part_path.unlink(missing_ok=True)
        return _failure(url, filename, exc)

    return _extract_result(url, filename, zip_path)


def download_with_threads(
    urls: Sequence[str],
    output_dir: Path = DOWNLOAD_DIR,
    concurrency: int = DEFAULT_CONCURRENCY,
) -> list[DownloadResult]:
    """Download URLs concurrently with requests and ThreadPoolExecutor."""

    if concurrency < 1:
        raise ValueError("concurrency must be at least 1")
    create_download_dir(output_dir)
    results_by_index: dict[int, DownloadResult] = {}

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = {
            executor.submit(download_with_requests, url, output_dir): index
            for index, url in enumerate(urls)
        }
        for future in as_completed(futures):
            index = futures[future]
            try:
                results_by_index[index] = future.result()
            except Exception as exc:  # Guard the batch from an unexpected worker error.
                url = urls[index]
                results_by_index[index] = _failure(
                    url, filename_from_url(url), exc
                )

    return [results_by_index[index] for index in range(len(urls))]


async def _download_with_aiohttp(
    session: aiohttp.ClientSession,
    url: str,
    output_dir: Path,
    semaphore: asyncio.Semaphore,
) -> DownloadResult:
    filename = filename_from_url(url)
    zip_path = output_dir / filename
    part_path = output_dir / f"{filename}.part"

    try:
        async with semaphore:
            async with session.get(url) as response:
                response.raise_for_status()
                with part_path.open("wb") as target:
                    async for chunk in response.content.iter_chunked(CHUNK_SIZE):
                        if chunk:
                            target.write(chunk)
            part_path.replace(zip_path)
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
        part_path.unlink(missing_ok=True)
        return _failure(url, filename, exc)

    return _extract_result(url, filename, zip_path)


async def download_with_asyncio(
    urls: Sequence[str],
    output_dir: Path = DOWNLOAD_DIR,
    concurrency: int = DEFAULT_CONCURRENCY,
) -> list[DownloadResult]:
    """Download URLs concurrently using aiohttp."""

    if concurrency < 1:
        raise ValueError("concurrency must be at least 1")
    create_download_dir(output_dir)
    semaphore = asyncio.Semaphore(concurrency)
    timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        tasks = [
            _download_with_aiohttp(session, url, output_dir, semaphore)
            for url in urls
        ]
        return list(await asyncio.gather(*tasks))


def print_summary(results: Iterable[DownloadResult]) -> int:
    """Print per-file results and return a process exit code."""

    failures: list[DownloadResult] = []
    for result in results:
        if result.success:
            extracted = ", ".join(path.name for path in result.extracted_files)
            print(f"OK   {result.filename} -> {extracted}")
        else:
            failures.append(result)
            print(f"FAIL {result.filename}: {result.error}", file=sys.stderr)

    if failures:
        print(
            f"\nCompleted with {len(failures)} failure(s).",
            file=sys.stderr,
        )
        return 1
    print("\nAll downloads completed successfully.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Download and extract the Divvy trip data archives."
    )
    parser.add_argument(
        "--implementation",
        choices=("async", "threads"),
        default="async",
        help="download engine to use (default: async)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help=f"maximum simultaneous downloads (default: {DEFAULT_CONCURRENCY})",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.concurrency < 1:
        print("error: --concurrency must be at least 1", file=sys.stderr)
        return 2

    if args.implementation == "threads":
        results = download_with_threads(
            download_uris, DOWNLOAD_DIR, args.concurrency
        )
    else:
        results = asyncio.run(
            download_with_asyncio(download_uris, DOWNLOAD_DIR, args.concurrency)
        )
    return print_summary(results)


if __name__ == "__main__":
    raise SystemExit(main())
