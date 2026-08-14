from __future__ import annotations

import gzip
import io

import pytest
from botocore import UNSIGNED
from botocore.exceptions import ClientError

import commoncrawl_s3.main as commoncrawl_s3


FIRST_WET_KEY = (
    "crawl-data/CC-MAIN-2022-05/segments/1642320307933.8/"
    "wet/CC-MAIN-20220116093137-20220116123137-00000.warc.wet.gz"
)


def gzip_bytes(contents: bytes) -> bytes:
    output = io.BytesIO()
    with gzip.GzipFile(fileobj=output, mode="wb") as archive:
        archive.write(contents)
    return output.getvalue()


class TrackingBody(io.BytesIO):
    was_closed = False

    def close(self):
        self.was_closed = True
        super().close()


class FakeS3Client:
    def __init__(
        self,
        manifest: bytes,
        objects: dict[tuple[str, str], bytes] | None = None,
        download_error: Exception | None = None,
    ):
        self.manifest = manifest
        self.objects = objects or {}
        self.download_error = download_error
        self.get_calls: list[dict[str, str]] = []
        self.download_calls: list[tuple[str, str]] = []
        self.manifest_body: TrackingBody | None = None

    def get_object(self, **kwargs):
        self.get_calls.append(kwargs)
        self.manifest_body = TrackingBody(self.manifest)
        return {"Body": self.manifest_body}

    def download_fileobj(self, bucket, key, target):
        self.download_calls.append((bucket, key))
        if self.download_error:
            raise self.download_error
        contents = self.objects[(bucket, key)]
        for start in range(0, len(contents), 7):
            target.write(contents[start : start + 7])


def test_production_defaults_match_requested_common_crawl_objects():
    assert commoncrawl_s3.BUCKET == "commoncrawl"
    assert commoncrawl_s3.MANIFEST_KEY == (
        "crawl-data/CC-MAIN-2022-05/wet.paths.gz"
    )
    assert commoncrawl_s3.AWS_REGION == "us-east-1"


def test_create_s3_client_uses_region_and_standard_retries(monkeypatch):
    captured = {}
    expected_client = object()

    def fake_client(service_name, **kwargs):
        captured.update(service_name=service_name, **kwargs)
        return expected_client

    monkeypatch.setattr(commoncrawl_s3.boto3, "client", fake_client)

    result = commoncrawl_s3.create_s3_client()

    assert result is expected_client
    assert captured["service_name"] == "s3"
    assert captured["region_name"] == "us-east-1"
    assert captured["config"].signature_version != UNSIGNED
    assert captured["config"].retries["mode"] == "standard"


def test_create_s3_client_can_use_unsigned_access(monkeypatch):
    captured = {}

    def fake_client(_service_name, **kwargs):
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(commoncrawl_s3.boto3, "client", fake_client)

    commoncrawl_s3.create_s3_client(unsigned=True)

    assert captured["config"].signature_version == UNSIGNED


@pytest.mark.parametrize(
    ("reference", "expected"),
    [
        (
            FIRST_WET_KEY,
            commoncrawl_s3.S3Object("commoncrawl", FIRST_WET_KEY),
        ),
        (
            f"s3://other-public-bucket/{FIRST_WET_KEY}",
            commoncrawl_s3.S3Object("other-public-bucket", FIRST_WET_KEY),
        ),
    ],
)
def test_parse_s3_reference_accepts_keys_and_s3_uris(reference, expected):
    assert (
        commoncrawl_s3.parse_s3_reference(reference, "commoncrawl")
        == expected
    )


@pytest.mark.parametrize(
    "reference",
    ["", "https://data.commoncrawl.org/file.gz", "s3://bucket/"],
)
def test_parse_s3_reference_rejects_invalid_values(reference):
    with pytest.raises(commoncrawl_s3.CommonCrawlError):
        commoncrawl_s3.parse_s3_reference(reference, "commoncrawl")


def test_reads_only_first_decompressed_manifest_entry_and_closes_body():
    manifest = gzip_bytes(
        f"{FIRST_WET_KEY}\nignored-second-key.wet.gz\n".encode()
    )
    client = FakeS3Client(manifest)

    result = commoncrawl_s3.read_first_manifest_object(client)

    assert result == commoncrawl_s3.S3Object("commoncrawl", FIRST_WET_KEY)
    assert client.get_calls == [
        {
            "Bucket": "commoncrawl",
            "Key": "crawl-data/CC-MAIN-2022-05/wet.paths.gz",
        }
    ]
    assert client.manifest_body is not None
    assert client.manifest_body.was_closed


def test_invalid_manifest_gzip_is_rejected():
    client = FakeS3Client(b"not gzip")

    with pytest.raises(commoncrawl_s3.CommonCrawlError, match="decompress"):
        commoncrawl_s3.read_first_manifest_object(client)


def test_download_s3_object_streams_to_part_then_replaces(tmp_path):
    contents = gzip_bytes(b"one\ntwo\n")
    s3_object = commoncrawl_s3.S3Object("commoncrawl", FIRST_WET_KEY)
    client = FakeS3Client(
        manifest=b"",
        objects={("commoncrawl", FIRST_WET_KEY): contents},
    )

    result = commoncrawl_s3.download_s3_object(
        client, s3_object, output_dir=tmp_path
    )

    assert result == tmp_path / FIRST_WET_KEY.rsplit("/", 1)[-1]
    assert result.read_bytes() == contents
    assert client.download_calls == [("commoncrawl", FIRST_WET_KEY)]
    assert not (tmp_path / f"{result.name}.part").exists()


def test_download_failure_removes_partial_file(tmp_path):
    error = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}},
        "GetObject",
    )
    client = FakeS3Client(b"", download_error=error)
    s3_object = commoncrawl_s3.S3Object("commoncrawl", FIRST_WET_KEY)

    with pytest.raises(ClientError):
        commoncrawl_s3.download_s3_object(
            client, s3_object, output_dir=tmp_path
        )

    filename = FIRST_WET_KEY.rsplit("/", 1)[-1]
    assert not (tmp_path / f"{filename}.part").exists()
    assert not (tmp_path / filename).exists()


def test_print_gzip_lines_streams_each_line(tmp_path):
    archive = tmp_path / "sample.wet.gz"
    archive.write_bytes(gzip_bytes("first\nsecond\nthird".encode()))
    output = io.StringIO()

    count = commoncrawl_s3.print_gzip_lines(archive, output=output)

    assert count == 3
    assert output.getvalue() == "first\nsecond\nthird\n"


def test_run_executes_complete_workflow(tmp_path):
    wet_contents = gzip_bytes(b"WARC/1.0\nContent-Length: 5\n\nhello\n")
    client = FakeS3Client(
        manifest=gzip_bytes(f"{FIRST_WET_KEY}\nsecond\n".encode()),
        objects={("commoncrawl", FIRST_WET_KEY): wet_contents},
    )
    output = io.StringIO()
    diagnostics = io.StringIO()

    result = commoncrawl_s3.run(
        output_dir=tmp_path,
        s3_client=client,
        output=output,
        diagnostics=diagnostics,
    )

    assert result.wet_object.key == FIRST_WET_KEY
    assert result.local_path.exists()
    assert result.lines_printed == 4
    assert output.getvalue() == "WARC/1.0\nContent-Length: 5\n\nhello\n"
    assert "First WET object: s3://commoncrawl/" in diagnostics.getvalue()
    assert "Lines printed: 4" in diagnostics.getvalue()


def test_main_reports_expected_error(monkeypatch, capsys):
    def fail(**_kwargs):
        raise commoncrawl_s3.CommonCrawlError("bad manifest")

    monkeypatch.setattr(commoncrawl_s3, "run", fail)

    assert commoncrawl_s3.main([]) == 1
    assert "ERROR: bad manifest" in capsys.readouterr().err
