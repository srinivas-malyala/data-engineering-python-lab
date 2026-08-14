from __future__ import annotations

import csv
import json

import pytest

import json_to_csv.main as json_to_csv


def read_csv(path):
    with path.open("r", encoding="utf-8", newline="") as input_file:
        return list(csv.DictReader(input_file))


def test_production_default_is_data_directory():
    assert json_to_csv.DATA_DIR.as_posix() == "data"


def test_discover_json_files_recurses_and_ignores_other_extensions(tmp_path):
    data_dir = tmp_path / "data"
    nested = data_dir / "one" / "two"
    nested.mkdir(parents=True)
    (data_dir / "root.json").write_text("{}", encoding="utf-8")
    (nested / "nested.JSON").write_text("{}", encoding="utf-8")
    (nested / "ignore.csv").write_text("a\n1\n", encoding="utf-8")

    discovered = json_to_csv.discover_json_files(data_dir)

    assert discovered == [
        data_dir / "one" / "two" / "nested.JSON",
        data_dir / "root.json",
    ]


def test_missing_data_directory_is_rejected(tmp_path):
    with pytest.raises(json_to_csv.JsonConversionError, match="does not exist"):
        json_to_csv.discover_json_files(tmp_path / "missing")


def test_flatten_json_uses_dots_for_dicts_and_indexes_for_lists():
    document = {
        "name": "Acapulco",
        "geolocation": {
            "type": "Point",
            "coordinates": [-99.9, 16.88333],
        },
    }

    assert json_to_csv.flatten_json(document) == {
        "name": "Acapulco",
        "geolocation.type": "Point",
        "geolocation.coordinates[0]": -99.9,
        "geolocation.coordinates[1]": 16.88333,
    }


def test_flatten_json_preserves_empty_containers_and_nulls():
    assert json_to_csv.flatten_json(
        {"empty_object": {}, "empty_list": [], "missing": None}
    ) == {
        "empty_object": "{}",
        "empty_list": "[]",
        "missing": None,
    }


def test_root_list_creates_one_flattened_row_per_item():
    records = json_to_csv.records_from_json(
        [
            {"id": 1, "details": {"color": "red"}},
            {"id": 2, "details": {"size": "large"}},
        ]
    )

    assert records == [
        {"id": 1, "details.color": "red"},
        {"id": 2, "details.size": "large"},
    ]


def test_union_headers_supports_ragged_records():
    records = [
        {"id": 1, "details.color": "red"},
        {"id": 2, "details.size": "large"},
        {"id": 3, "details.color": "blue", "active": True},
    ]

    assert json_to_csv.union_headers(records) == [
        "id",
        "details.color",
        "details.size",
        "active",
    ]


def test_convert_json_file_writes_header_and_flattened_values(tmp_path):
    source = tmp_path / "meteorite.json"
    source.write_text(
        json.dumps(
            {
                "name": "Acapulco",
                "geolocation": {
                    "type": "Point",
                    "coordinates": [-99.9, 16.88333],
                },
            }
        ),
        encoding="utf-8",
    )

    result = json_to_csv.convert_json_file(source)

    assert result.destination == tmp_path / "meteorite.csv"
    assert result.row_count == 1
    assert result.column_count == 4
    assert read_csv(result.destination) == [
        {
            "name": "Acapulco",
            "geolocation.type": "Point",
            "geolocation.coordinates[0]": "-99.9",
            "geolocation.coordinates[1]": "16.88333",
        }
    ]
    assert not (tmp_path / "meteorite.csv.part").exists()


def test_convert_ragged_array_uses_union_header_and_blank_cells(tmp_path):
    source = tmp_path / "ragged.json"
    source.write_text(
        json.dumps(
            [
                {"id": 1, "details": {"color": "red"}},
                {"id": 2, "details": {"size": "large"}},
            ]
        ),
        encoding="utf-8",
    )

    result = json_to_csv.convert_json_file(source)

    assert result.row_count == 2
    assert read_csv(result.destination) == [
        {"id": "1", "details.color": "red", "details.size": ""},
        {"id": "2", "details.color": "", "details.size": "large"},
    ]


def test_convert_file_overwrites_existing_csv_atomically(tmp_path):
    source = tmp_path / "record.json"
    destination = tmp_path / "record.csv"
    source.write_text('{"id": 7}', encoding="utf-8")
    destination.write_text("old\nvalue\n", encoding="utf-8")

    json_to_csv.convert_json_file(source)

    assert read_csv(destination) == [{"id": "7"}]
    assert not (tmp_path / "record.csv.part").exists()


def test_invalid_json_is_reported(tmp_path):
    source = tmp_path / "broken.json"
    source.write_text("{broken", encoding="utf-8")

    with pytest.raises(json_to_csv.JsonConversionError, match="Could not read"):
        json_to_csv.convert_json_file(source)


def test_convert_directory_continues_after_one_failure(tmp_path):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "good.json").write_text('{"id": 1}', encoding="utf-8")
    (data_dir / "bad.json").write_text("{bad", encoding="utf-8")

    results, errors = json_to_csv.convert_directory(data_dir)

    assert [result.source.name for result in results] == ["good.json"]
    assert len(errors) == 1
    assert "bad.json" in errors[0]
    assert (data_dir / "good.csv").exists()
    assert not (data_dir / "bad.csv").exists()


def test_empty_json_array_is_rejected(tmp_path):
    source = tmp_path / "empty.json"
    source.write_text("[]", encoding="utf-8")

    with pytest.raises(json_to_csv.JsonConversionError, match="no CSV columns"):
        json_to_csv.convert_json_file(source)


def test_main_prints_summary_and_returns_nonzero_for_partial_failure(
    tmp_path,
    capsys,
):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "good.json").write_text('{"id": 1}', encoding="utf-8")
    (data_dir / "bad.json").write_text("{bad", encoding="utf-8")

    assert json_to_csv.main(["--data-dir", str(data_dir)]) == 1
    captured = capsys.readouterr()
    assert "Converted" in captured.out
    assert "1 converted, 1 failed" in captured.err
