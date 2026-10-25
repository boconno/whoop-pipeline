import json
from datetime import datetime

from whoop_pipeline.db import connect
from whoop_pipeline.ingest.api_json import API_FILES, load_api_json
from whoop_pipeline.synthetic.generate import API_DIR_NAME, generate


def test_loads_one_row_per_record_with_metadata(tmp_path):
    generate(tmp_path / "csv", days=20)
    api_dir = tmp_path / "csv" / API_DIR_NAME
    with connect(tmp_path / "test.duckdb") as conn:
        loaded = load_api_json(conn, api_dir)
        endpoint, fetched_at, payload = conn.execute(
            "SELECT endpoint, fetched_at, payload FROM raw.api_cycles LIMIT 1"
        ).fetchone()
    doc = json.loads((api_dir / "cycles.json").read_text())
    assert loaded["raw.api_cycles"] == len(doc["records"])
    assert endpoint == "/v2/cycle"
    assert isinstance(fetched_at, datetime)
    assert json.loads(payload) == doc["records"][0]


def test_creates_empty_tables_when_no_api_data(tmp_path):
    with connect(tmp_path / "test.duckdb") as conn:
        loaded = load_api_json(conn, tmp_path / "does-not-exist")
    assert loaded == {f.table: 0 for f in API_FILES.values()}


def test_missing_files_keep_existing_rows(tmp_path):
    generate(tmp_path / "csv", days=20)
    with connect(tmp_path / "test.duckdb") as conn:
        first = load_api_json(conn, tmp_path / "csv" / API_DIR_NAME)
        again = load_api_json(conn, tmp_path / "does-not-exist")
    assert again == first


def test_reloading_replaces_rather_than_appends(tmp_path):
    generate(tmp_path / "csv", days=20)
    api_dir = tmp_path / "csv" / API_DIR_NAME
    with connect(tmp_path / "test.duckdb") as conn:
        first = load_api_json(conn, api_dir)
        again = load_api_json(conn, api_dir)
    assert again == first
