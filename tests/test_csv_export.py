import csv

import pytest

from whoop_pipeline.db import connect
from whoop_pipeline.errors import UserInputError
from whoop_pipeline.ingest.csv_export import load_csv_export
from whoop_pipeline.synthetic.generate import generate


@pytest.fixture
def csv_dir(tmp_path):
    generate(tmp_path / "csv", days=20)
    return tmp_path / "csv"


def test_loads_each_file_into_a_raw_export_table(tmp_path, csv_dir):
    with connect(tmp_path / "test.duckdb") as conn:
        loaded = load_csv_export(conn, csv_dir)
    assert set(loaded) == {
        "raw.export_physiological_cycles",
        "raw.export_sleeps",
        "raw.export_workouts",
    }
    assert loaded["raw.export_physiological_cycles"] == 20


def test_keeps_original_headers_and_text_values(tmp_path, csv_dir):
    with connect(tmp_path / "test.duckdb") as conn:
        load_csv_export(conn, csv_dir)
        columns = conn.execute("DESCRIBE raw.export_physiological_cycles").fetchall()
    assert columns[3][0] == "Recovery score %"
    assert {col[1] for col in columns} == {"VARCHAR"}


def test_reloading_replaces_rather_than_appends(tmp_path, csv_dir):
    with connect(tmp_path / "test.duckdb") as conn:
        load_csv_export(conn, csv_dir)
        loaded = load_csv_export(conn, csv_dir)
    assert loaded["raw.export_physiological_cycles"] == 20


def test_drops_pre_phase_2_table_names(tmp_path, csv_dir):
    with connect(tmp_path / "test.duckdb") as conn:
        conn.execute("CREATE SCHEMA raw")
        conn.execute("CREATE TABLE raw.physiological_cycles AS SELECT 1 AS x")
        load_csv_export(conn, csv_dir)
        tables = {r[0] for r in conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
    assert "physiological_cycles" not in tables


def test_missing_files_raise_a_clear_error(tmp_path):
    with (
        connect(tmp_path / "test.duckdb") as conn,
        pytest.raises(UserInputError, match="sleeps.csv"),
    ):
        load_csv_export(conn, tmp_path)


def test_missing_columns_are_named_without_echoing_values(tmp_path, csv_dir):
    path = csv_dir / "sleeps.csv"
    with open(path, newline="") as f:
        rows = list(csv.reader(f))
    nap_index = rows[0].index("Nap")
    rows[1][0] = "SECRET-VALUE"
    with open(path, "w", newline="") as f:
        csv.writer(f).writerows([r[:nap_index] for r in rows])

    with (
        connect(tmp_path / "test.duckdb") as conn,
        pytest.raises(UserInputError, match=r"missing expected columns: \['Nap'\]") as err,
    ):
        load_csv_export(conn, csv_dir)
    assert "SECRET-VALUE" not in str(err.value)
