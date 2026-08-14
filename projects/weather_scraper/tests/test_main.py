from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
import requests

import weather_scraper.main as weather_scraper


TEST_INDEX_URL = "https://example.test/weather/"
TEST_TIMESTAMP = "2023-08-16 15:07"

SAMPLE_HTML = f"""
<!doctype html>
<html>
  <body>
    <table>
      <tr>
        <th>Name</th><th>Last modified</th><th>Size</th>
      </tr>
      <tr>
        <td><a href="11111111111.csv">11111111111.csv</a></td>
        <td align="right">2023-08-16 15:06</td><td>100</td>
      </tr>
      <tr>
        <td><a href="22222222222.csv">22222222222.csv</a></td>
        <td align="right"> 2023-08-16   15:07 </td><td>200</td>
      </tr>
      <tr>
        <td><a href="notes.txt">notes.txt</a></td>
        <td align="right">{TEST_TIMESTAMP}</td><td>20</td>
      </tr>
    </table>
  </body>
</html>
"""


class FakeResponse:
    def __init__(
        self,
        *,
        text: str = "",
        body: bytes = b"",
        error: Exception | None = None,
    ):
        self.text = text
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


class FakeSession:
    def __init__(self, responses: dict[str, FakeResponse]):
        self.responses = responses
        self.calls: list[tuple[str, dict]] = []
        self.closed = False

    def get(self, url: str, **kwargs):
        self.calls.append((url, kwargs))
        return self.responses[url]

    def close(self):
        self.closed = True


def test_production_defaults_match_current_noaa_source():
    assert weather_scraper.INDEX_URL == (
        "https://www.ncei.noaa.gov/data/local-climatological-data/doc/"
    )
    assert weather_scraper.TARGET_TIMESTAMP == "2023-08-16 15:07"
    assert (
        weather_scraper.TEMPERATURE_COLUMN
        == "HourlyDryBulbTemperatureF"
    )


def test_parse_directory_entries_ignores_non_csv_links():
    entries = weather_scraper.parse_directory_entries(SAMPLE_HTML)

    assert [entry.filename for entry in entries] == [
        "11111111111.csv",
        "22222222222.csv",
    ]
    assert entries[1].last_modified == TEST_TIMESTAMP


def test_find_entry_by_timestamp_normalizes_whitespace():
    entry = weather_scraper.find_entry_by_timestamp(
        SAMPLE_HTML, f" {TEST_TIMESTAMP}\t"
    )

    assert entry.filename == "22222222222.csv"
    assert entry.href == "22222222222.csv"


def test_missing_timestamp_has_actionable_error():
    with pytest.raises(
        weather_scraper.TimestampNotFoundError,
        match="directory may have changed",
    ):
        weather_scraper.find_entry_by_timestamp(
            SAMPLE_HTML, "2024-01-20 00:00"
        )


def test_duplicate_timestamp_is_rejected():
    duplicate_html = SAMPLE_HTML.replace(
        "2023-08-16 15:06", TEST_TIMESTAMP
    )

    with pytest.raises(
        weather_scraper.AmbiguousTimestampError,
        match="2 CSV files",
    ):
        weather_scraper.find_entry_by_timestamp(
            duplicate_html, TEST_TIMESTAMP
        )


def test_build_file_url_joins_relative_href():
    entry = weather_scraper.DirectoryEntry(
        "22222222222.csv",
        "22222222222.csv",
        TEST_TIMESTAMP,
    )

    assert weather_scraper.build_file_url(
        TEST_INDEX_URL, entry
    ) == f"{TEST_INDEX_URL}22222222222.csv"


@pytest.mark.parametrize(
    ("filename", "href"),
    [
        ("evil.csv", "https://attacker.example/evil.csv"),
        ("evil.csv", "../evil.csv"),
        ("expected.csv", "other.csv"),
    ],
)
def test_build_file_url_rejects_unsafe_or_mismatched_links(filename, href):
    entry = weather_scraper.DirectoryEntry(
        filename, href, TEST_TIMESTAMP
    )

    with pytest.raises(weather_scraper.WeatherScraperError):
        weather_scraper.build_file_url(TEST_INDEX_URL, entry)


def test_download_csv_streams_and_atomically_replaces(tmp_path):
    file_url = f"{TEST_INDEX_URL}22222222222.csv"
    session = FakeSession(
        {file_url: FakeResponse(body=b"a,b\n1,2\n")}
    )

    path = weather_scraper.download_csv(session, file_url, tmp_path)

    assert path == tmp_path / "22222222222.csv"
    assert path.read_bytes() == b"a,b\n1,2\n"
    assert not (tmp_path / "22222222222.csv.part").exists()
    assert session.calls[0][1]["stream"] is True


def test_download_failure_removes_partial_file(tmp_path):
    file_url = f"{TEST_INDEX_URL}broken.csv"
    error = requests.ConnectionError("connection lost")
    session = FakeSession(
        {file_url: FakeResponse(body=b"partial", error=error)}
    )
    partial = tmp_path / "broken.csv.part"
    tmp_path.mkdir(exist_ok=True)
    partial.write_bytes(b"stale")

    with pytest.raises(requests.ConnectionError):
        weather_scraper.download_csv(session, file_url, tmp_path)

    assert not partial.exists()


def test_find_maximum_temperature_returns_all_tied_rows(tmp_path):
    path = tmp_path / "weather.csv"
    pd.DataFrame(
        {
            "STATION": ["A", "A", "A", "A", "A"],
            "DATE": ["one", "two", "three", "four", "five"],
            weather_scraper.TEMPERATURE_COLUMN: [
                "75",
                "91s",
                "bad",
                91,
                None,
            ],
        }
    ).to_csv(path, index=False)

    maximum, records = weather_scraper.find_maximum_temperature_records(path)

    assert maximum == 91.0
    assert records["DATE"].tolist() == ["two", "four"]
    assert records[weather_scraper.TEMPERATURE_COLUMN].tolist() == [91.0, 91.0]


def test_missing_temperature_column_is_rejected(tmp_path):
    path = tmp_path / "weather.csv"
    pd.DataFrame({"DATE": ["2021-01-01"]}).to_csv(path, index=False)

    with pytest.raises(weather_scraper.WeatherDataError, match="missing"):
        weather_scraper.find_maximum_temperature_records(path)


def test_non_numeric_temperature_column_is_rejected(tmp_path):
    path = tmp_path / "weather.csv"
    pd.DataFrame(
        {weather_scraper.TEMPERATURE_COLUMN: [None, "bad"]}
    ).to_csv(path, index=False)

    with pytest.raises(
        weather_scraper.WeatherDataError,
        match="no numeric values",
    ):
        weather_scraper.find_maximum_temperature_records(path)


def test_run_performs_scrape_download_and_analysis(tmp_path):
    file_url = f"{TEST_INDEX_URL}22222222222.csv"
    csv_body = (
        f"DATE,{weather_scraper.TEMPERATURE_COLUMN}\n"
        "2021-01-01T01:00:00,80\n"
        "2021-01-01T02:00:00,95\n"
    ).encode(
        "utf-8"
    )
    session = FakeSession(
        {
            TEST_INDEX_URL: FakeResponse(text=SAMPLE_HTML),
            file_url: FakeResponse(body=csv_body),
        }
    )

    result = weather_scraper.run(
        index_url=TEST_INDEX_URL,
        target_timestamp=TEST_TIMESTAMP,
        output_dir=tmp_path,
        session=session,
    )

    assert result.entry.filename == "22222222222.csv"
    assert result.file_url == file_url
    assert result.local_path.exists()
    assert result.maximum_temperature == 95
    assert result.records["DATE"].tolist() == ["2021-01-01T02:00:00"]
    assert not session.closed


def test_run_closes_session_it_creates(tmp_path, monkeypatch):
    file_url = f"{TEST_INDEX_URL}22222222222.csv"
    session = FakeSession(
        {
            TEST_INDEX_URL: FakeResponse(text=SAMPLE_HTML),
            file_url: FakeResponse(
                body=(
                    f"{weather_scraper.TEMPERATURE_COLUMN}\n88\n"
                ).encode("utf-8")
            ),
        }
    )
    monkeypatch.setattr(
        weather_scraper.requests,
        "Session",
        lambda: session,
    )

    weather_scraper.run(
        index_url=TEST_INDEX_URL,
        target_timestamp=TEST_TIMESTAMP,
        output_dir=tmp_path,
    )

    assert session.closed


def test_main_prints_records(monkeypatch, capsys, tmp_path):
    entry = weather_scraper.DirectoryEntry(
        "station.csv", "station.csv", weather_scraper.TARGET_TIMESTAMP
    )
    result = weather_scraper.WeatherResult(
        entry=entry,
        file_url=f"{weather_scraper.INDEX_URL}station.csv",
        local_path=tmp_path / "station.csv",
        maximum_temperature=100.0,
        records=pd.DataFrame(
            {
                "DATE": ["2021-07-01T15:00:00"],
                weather_scraper.TEMPERATURE_COLUMN: [100.0],
            }
        ),
    )
    monkeypatch.setattr(weather_scraper, "run", lambda **_kwargs: result)

    assert weather_scraper.main([]) == 0
    output = capsys.readouterr().out
    assert "Matched file: station.csv" in output
    assert (
        f"Highest {weather_scraper.TEMPERATURE_COLUMN}: 100"
        in output
    )
    assert "2021-07-01T15:00:00" in output


def test_main_reports_expected_error(monkeypatch, capsys):
    def fail(**_kwargs):
        raise weather_scraper.TimestampNotFoundError("not found")

    monkeypatch.setattr(weather_scraper, "run", fail)

    assert weather_scraper.main([]) == 1
    assert "ERROR: not found" in capsys.readouterr().err
