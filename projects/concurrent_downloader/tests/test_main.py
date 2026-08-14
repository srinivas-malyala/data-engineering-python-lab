from __future__ import annotations

import asyncio
import io
from pathlib import Path
from zipfile import ZipFile

import aiohttp
import pytest
import requests

import concurrent_downloader.main as downloader


def zip_bytes(files: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        for name, contents in files.items():
            archive.writestr(name, contents)
    return buffer.getvalue()


class FakeRequestsResponse:
    def __init__(self, body: bytes = b"", error: Exception | None = None):
        self.body = body
        self.error = error

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def raise_for_status(self):
        if self.error:
            raise self.error

    def iter_content(self, chunk_size: int):
        for start in range(0, len(self.body), chunk_size):
            yield self.body[start : start + chunk_size]


class FakeAsyncContent:
    def __init__(self, body: bytes):
        self.body = body

    async def iter_chunked(self, chunk_size: int):
        for start in range(0, len(self.body), chunk_size):
            yield self.body[start : start + chunk_size]


class FakeAsyncResponse:
    def __init__(self, body: bytes = b"", error: Exception | None = None):
        self.content = FakeAsyncContent(body)
        self.error = error

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    def raise_for_status(self):
        if self.error:
            raise self.error


class FakeClientSession:
    responses: dict[str, FakeAsyncResponse] = {}

    def __init__(self, **_kwargs):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    def get(self, url: str):
        return self.responses[url]


def test_filename_from_url():
    assert (
        downloader.filename_from_url(
            "https://example.com/files/Divvy_Trips_2019_Q1.zip?download=1"
        )
        == "Divvy_Trips_2019_Q1.zip"
    )


@pytest.mark.parametrize(
    "url",
    ["", "ftp://example.com/file.zip", "https://example.com/"],
)
def test_filename_rejects_invalid_urls(url):
    with pytest.raises(ValueError):
        downloader.filename_from_url(url)


def test_create_download_dir_is_idempotent(tmp_path):
    output = tmp_path / "downloads"
    assert downloader.create_download_dir(output) == output
    assert output.is_dir()
    assert downloader.create_download_dir(output) == output


def test_extracts_only_csv_and_deletes_zip(tmp_path):
    archive_path = tmp_path / "data.zip"
    archive_path.write_bytes(
        zip_bytes({"nested/data.csv": b"a,b\n1,2\n", "notes.txt": b"ignore"})
    )

    extracted = downloader.extract_csv_files(archive_path, tmp_path)

    assert extracted == (tmp_path / "nested" / "data.csv",)
    assert extracted[0].read_bytes() == b"a,b\n1,2\n"
    assert not (tmp_path / "notes.txt").exists()
    assert not archive_path.exists()


def test_extract_overwrites_existing_csv(tmp_path):
    archive_path = tmp_path / "data.zip"
    csv_path = tmp_path / "data.csv"
    csv_path.write_bytes(b"old")
    archive_path.write_bytes(zip_bytes({"data.csv": b"new"}))

    downloader.extract_csv_files(archive_path, tmp_path)

    assert csv_path.read_bytes() == b"new"


def test_rejects_zip_path_traversal_and_keeps_zip(tmp_path):
    archive_path = tmp_path / "data.zip"
    archive_path.write_bytes(zip_bytes({"../escape.csv": b"bad"}))

    with pytest.raises(ValueError, match="Unsafe path"):
        downloader.extract_csv_files(archive_path, tmp_path)

    assert archive_path.exists()
    assert not (tmp_path.parent / "escape.csv").exists()


def test_archive_without_csv_is_rejected_and_kept(tmp_path):
    archive_path = tmp_path / "data.zip"
    archive_path.write_bytes(zip_bytes({"readme.txt": b"hello"}))

    with pytest.raises(ValueError, match="no CSV"):
        downloader.extract_csv_files(archive_path, tmp_path)

    assert archive_path.exists()


def test_requests_download_streams_extracts_and_removes_zip(tmp_path, monkeypatch):
    body = zip_bytes({"trips.csv": b"ride_id\n1\n"})
    monkeypatch.setattr(
        downloader.requests,
        "get",
        lambda *_args, **_kwargs: FakeRequestsResponse(body),
    )

    result = downloader.download_with_requests(
        "https://example.com/trips.zip", tmp_path
    )

    assert result.success
    assert (tmp_path / "trips.csv").read_bytes() == b"ride_id\n1\n"
    assert not (tmp_path / "trips.zip").exists()
    assert not (tmp_path / "trips.zip.part").exists()


def test_requests_http_error_removes_partial_file(tmp_path, monkeypatch):
    error = requests.HTTPError("404 Not Found")
    monkeypatch.setattr(
        downloader.requests,
        "get",
        lambda *_args, **_kwargs: FakeRequestsResponse(error=error),
    )

    result = downloader.download_with_requests(
        "https://example.com/missing.zip", tmp_path
    )

    assert not result.success
    assert "404" in result.error
    assert not (tmp_path / "missing.zip.part").exists()


def test_corrupt_zip_is_reported_and_zip_is_kept(tmp_path, monkeypatch):
    monkeypatch.setattr(
        downloader.requests,
        "get",
        lambda *_args, **_kwargs: FakeRequestsResponse(b"not a zip"),
    )

    result = downloader.download_with_requests(
        "https://example.com/broken.zip", tmp_path
    )

    assert not result.success
    assert (tmp_path / "broken.zip").exists()


def test_thread_batch_continues_and_preserves_input_order(tmp_path, monkeypatch):
    def fake_download(url, _output_dir):
        if "bad" in url:
            return downloader.DownloadResult(url, "bad.zip", False, error="bad")
        return downloader.DownloadResult(url, "good.zip", True)

    monkeypatch.setattr(downloader, "download_with_requests", fake_download)
    urls = ["https://example.com/good.zip", "https://example.com/bad.zip"]

    results = downloader.download_with_threads(urls, tmp_path, concurrency=2)

    assert [result.url for result in results] == urls
    assert [result.success for result in results] == [True, False]


def test_thread_pool_uses_requested_bound(monkeypatch, tmp_path):
    observed = {}

    class FakeExecutor:
        def __init__(self, max_workers):
            observed["max_workers"] = max_workers

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def submit(self, function, *args):
            class ImmediateFuture:
                def result(self):
                    return function(*args)

            return ImmediateFuture()

    monkeypatch.setattr(downloader, "ThreadPoolExecutor", FakeExecutor)
    monkeypatch.setattr(downloader, "as_completed", lambda futures: futures)
    monkeypatch.setattr(
        downloader,
        "download_with_requests",
        lambda url, _path: downloader.DownloadResult(url, "one.zip", True),
    )

    downloader.download_with_threads(
        ["https://example.com/one.zip"], tmp_path, concurrency=3
    )

    assert observed["max_workers"] == 3


def test_async_download_success_and_failure(tmp_path, monkeypatch):
    good_url = "https://example.com/good.zip"
    bad_url = "https://example.com/bad.zip"
    FakeClientSession.responses = {
        good_url: FakeAsyncResponse(zip_bytes({"good.csv": b"x\n1\n"})),
        bad_url: FakeAsyncResponse(error=aiohttp.ClientResponseError(
            request_info=None,
            history=(),
            status=404,
            message="Not Found",
        )),
    }
    monkeypatch.setattr(downloader.aiohttp, "ClientSession", FakeClientSession)

    results = asyncio.run(
        downloader.download_with_asyncio(
            [good_url, bad_url], tmp_path, concurrency=2
        )
    )

    assert [result.success for result in results] == [True, False]
    assert (tmp_path / "good.csv").exists()
    assert not (tmp_path / "good.zip").exists()
    assert not (tmp_path / "bad.zip.part").exists()


def test_async_uses_requested_semaphore_bound(tmp_path, monkeypatch):
    observed = {}
    real_semaphore = asyncio.Semaphore

    def recording_semaphore(value):
        observed["value"] = value
        return real_semaphore(value)

    url = "https://example.com/one.zip"
    FakeClientSession.responses = {
        url: FakeAsyncResponse(zip_bytes({"one.csv": b"x\n"}))
    }
    monkeypatch.setattr(downloader.asyncio, "Semaphore", recording_semaphore)
    monkeypatch.setattr(downloader.aiohttp, "ClientSession", FakeClientSession)

    asyncio.run(downloader.download_with_asyncio([url], tmp_path, concurrency=3))

    assert observed["value"] == 3


def test_print_summary_returns_nonzero_for_any_failure(capsys):
    results = [
        downloader.DownloadResult("good", "good.zip", True, (Path("good.csv"),)),
        downloader.DownloadResult("bad", "bad.zip", False, error="404"),
    ]

    assert downloader.print_summary(results) == 1
    captured = capsys.readouterr()
    assert "OK" in captured.out
    assert "FAIL bad.zip" in captured.err


def test_main_selects_thread_implementation(monkeypatch):
    called = {}
    expected = [downloader.DownloadResult("url", "file.zip", True)]

    def fake_threads(urls, output_dir, concurrency):
        called.update(
            urls=urls, output_dir=output_dir, concurrency=concurrency
        )
        return expected

    monkeypatch.setattr(downloader, "download_with_threads", fake_threads)
    monkeypatch.setattr(downloader, "print_summary", lambda results: 0)

    assert downloader.main(["--implementation", "threads", "--concurrency", "2"]) == 0
    assert called["urls"] == downloader.download_uris
    assert called["output_dir"] == downloader.DOWNLOAD_DIR
    assert called["concurrency"] == 2


def test_main_defaults_to_async(monkeypatch):
    called = {}

    async def fake_async(urls, output_dir, concurrency):
        called.update(
            urls=urls, output_dir=output_dir, concurrency=concurrency
        )
        return []

    monkeypatch.setattr(downloader, "download_with_asyncio", fake_async)
    monkeypatch.setattr(downloader, "print_summary", lambda results: 0)

    assert downloader.main([]) == 0
    assert called["urls"] == downloader.download_uris
    assert called["concurrency"] == downloader.DEFAULT_CONCURRENCY


@pytest.mark.parametrize("implementation", ["async", "threads"])
def test_main_rejects_invalid_concurrency(implementation, capsys):
    assert (
        downloader.main(
            ["--implementation", implementation, "--concurrency", "0"]
        )
        == 2
    )
    assert "at least 1" in capsys.readouterr().err
