import pytest

from whoop_pipeline.db import connect
from whoop_pipeline.ingest.csv_export import load_csv_export
from whoop_pipeline.synthetic.generate import generate


def test_loads_each_file_into_a_raw_table(tmp_path):
    counts = generate(tmp_path / "csv", days=30)
    with connect(tmp_path / "test.duckdb") as conn:
        loaded = load_csv_export(conn, tmp_path / "csv")
        recovery_type = conn.execute(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = 'physiological_cycles' AND column_name = 'Recovery score %'"
        ).fetchone()[0]
    assert loaded == {
        "raw.physiological_cycles": counts["physiological_cycles.csv"],
        "raw.sleeps": counts["sleeps.csv"],
        "raw.workouts": counts["workouts.csv"],
    }
    assert recovery_type == "BIGINT"


def test_reloading_replaces_rather_than_appends(tmp_path):
    generate(tmp_path / "csv", days=10)
    with connect(tmp_path / "test.duckdb") as conn:
        load_csv_export(conn, tmp_path / "csv")
        loaded = load_csv_export(conn, tmp_path / "csv")
    assert loaded["raw.physiological_cycles"] == 10


def test_missing_files_raise_a_clear_error(tmp_path):
    with (
        connect(tmp_path / "test.duckdb") as conn,
        pytest.raises(FileNotFoundError, match="sleeps.csv"),
    ):
        load_csv_export(conn, tmp_path)
