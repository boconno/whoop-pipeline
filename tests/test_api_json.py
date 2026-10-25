import json
from datetime import UTC, datetime

import pytest

from whoop_pipeline.db import connect
from whoop_pipeline.errors import UserInputError
from whoop_pipeline.ingest.api_json import API_FILES, load_api_json, saved_file_name
from whoop_pipeline.synthetic.generate import API_DIR_NAME, generate


def _save(api_dir, kind, day, records, full=False, endpoint=None):
    fetched_at = datetime(2026, 1, day, 7, 0, tzinfo=UTC)
    path = api_dir / kind / saved_file_name(fetched_at, full)
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "endpoint": endpoint or API_FILES[kind].endpoint,
        "fetched_at": fetched_at.isoformat(),
        "records": records,
    }
    path.write_text(json.dumps(doc))
    return path


def _ids(conn, table="raw.api_cycles"):
    rows = conn.execute(f"SELECT payload->>'id' FROM {table} ORDER BY ALL").fetchall()
    return [r[0] for r in rows]


def test_loads_one_row_per_record_with_metadata(tmp_path):
    generate(tmp_path / "csv", days=20)
    api_dir = tmp_path / "csv" / API_DIR_NAME
    with connect(tmp_path / "test.duckdb") as conn:
        loaded = load_api_json(conn, api_dir)
        source_file, endpoint, fetched_at, payload = conn.execute(
            "SELECT source_file, endpoint, fetched_at, payload FROM raw.api_cycles LIMIT 1"
        ).fetchone()
    [path] = (api_dir / "cycles").glob("*.json")
    doc = json.loads(path.read_text())
    assert loaded["raw.api_cycles"] == len(doc["records"])
    assert source_file == f"cycles/{path.name}"
    assert endpoint == "/v2/cycle"
    assert isinstance(fetched_at, datetime)
    assert json.loads(payload) == doc["records"][0]


def test_missing_folder_gives_empty_tables(tmp_path):
    with connect(tmp_path / "test.duckdb") as conn:
        loaded = load_api_json(conn, tmp_path / "does-not-exist")
    assert loaded == {f.table: 0 for f in API_FILES.values()}


def test_reloading_rebuilds_rather_than_appends(tmp_path):
    generate(tmp_path / "csv", days=20)
    api_dir = tmp_path / "csv" / API_DIR_NAME
    with connect(tmp_path / "test.duckdb") as conn:
        first = load_api_json(conn, api_dir)
        again = load_api_json(conn, api_dir)
    assert again == first


def test_loads_every_file_from_the_latest_full_fetch_on(tmp_path):
    api = tmp_path / "api"
    _save(api, "cycles", 1, [{"id": "a"}], full=True)
    _save(api, "cycles", 2, [{"id": "b"}])
    _save(api, "cycles", 3, [{"id": "c"}, {"id": "d"}], full=True)  # "a" and "b" deleted
    _save(api, "cycles", 4, [{"id": "d"}, {"id": "e"}])  # "d" again: dbt keeps the newest
    with connect(tmp_path / "test.duckdb") as conn:
        load_api_json(conn, api)
        assert _ids(conn) == ["c", "d", "d", "e"]


def test_without_a_full_fetch_every_file_loads(tmp_path):
    api = tmp_path / "api"
    _save(api, "sleeps", 1, [{"id": "a"}])
    _save(api, "sleeps", 2, [{"id": "b"}])
    with connect(tmp_path / "test.duckdb") as conn:
        load_api_json(conn, api)
        assert _ids(conn, "raw.api_sleeps") == ["a", "b"]


def test_temporary_and_oddly_named_files_are_skipped(tmp_path, caplog):
    api = tmp_path / "api"
    path = _save(api, "cycles", 1, [{"id": "a"}], full=True)
    path.with_name(path.name + ".tmp").write_text("{half-written")
    (api / "cycles" / "notes.json").write_text("{}")
    with connect(tmp_path / "test.duckdb") as conn:
        load_api_json(conn, api)
        assert _ids(conn) == ["a"]
    assert "skipped 1 file(s) in cycles/ with unexpected names" in caplog.text


def test_invalid_file_names_the_file_but_not_its_content(tmp_path):
    api = tmp_path / "api"
    path = _save(api, "cycles", 1, [])
    path.write_text('{"records": ["SECRET-VALUE"]}')
    with connect(tmp_path / "test.duckdb") as conn, pytest.raises(UserInputError) as err:
        load_api_json(conn, api)
    assert f"cycles/{path.name}" in err.value.message
    assert "SECRET-VALUE" not in err.value.message


def test_file_in_the_wrong_folder_is_refused(tmp_path):
    api = tmp_path / "api"
    _save(api, "cycles", 1, [{"id": "a"}], endpoint="/v2/activity/sleep")
    with connect(tmp_path / "test.duckdb") as conn, pytest.raises(UserInputError) as err:
        load_api_json(conn, api)
    assert "expected /v2/cycle" in err.value.message
