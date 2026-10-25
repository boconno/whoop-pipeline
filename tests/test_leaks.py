"""End-to-end check that planted values never appear in console output or logs.

Builds a sample database, plants a marker in values that every kind of check will trip
over, runs `whoop-pipeline dbt build` as a real subprocess, and searches everything it
printed or wrote.
"""

import os
import subprocess
import sys

import duckdb

from whoop_pipeline.errors import EXIT_CHECKS_FAILED
from whoop_pipeline.synthetic.generate import generate

MARKER = "LEAKCHECK4242"


def _plant_markers(db_path):
    con = duckdb.connect(str(db_path))
    cycles, sleeps, workouts = (
        "raw.export_physiological_cycles",
        "raw.export_sleeps",
        "raw.export_workouts",
    )
    con.execute(f"""UPDATE {cycles} SET "Recovery score %" = '{MARKER}' WHERE rowid = 1""")
    con.execute(f"""UPDATE {cycles} SET "Recovery score %" = '4242424' WHERE rowid = 2""")
    con.execute(f"""UPDATE {cycles} SET "Cycle timezone" = '{MARKER}' WHERE rowid = 3""")
    con.execute(f"""UPDATE {sleeps} SET "Nap" = '{MARKER}' WHERE rowid = 4""")
    con.execute(f"""UPDATE {sleeps} SET "Wake onset" = '{MARKER}' WHERE rowid = 5""")
    con.execute(f"""UPDATE {workouts} SET "Activity name" = '{MARKER}' WHERE rowid = 6""")
    con.close()


def _cli(*args, env):
    return subprocess.run(
        [sys.executable, "-m", "whoop_pipeline", *args],
        capture_output=True,
        text=True,
        env=env,
    )


def test_planted_values_never_reach_output_or_logs(tmp_path):
    env = {**os.environ, "WHOOP_LOG_DIR": str(tmp_path / "logs")}
    db = tmp_path / "db" / "sample.duckdb"
    generate(tmp_path / "csv")  # make sure the committed sample isn't needed
    assert _cli("build-sample-db", "--db", str(db), env=env).returncode == 0
    _plant_markers(db)

    for args in (["dbt", "--db", str(db), "build"], ["report", "--db", str(db)]):
        result = _cli(*args, env=env)
        assert result.returncode == EXIT_CHECKS_FAILED, result.stdout
        assert "ERROR" in result.stdout  # the planted problems were caught
        for text in (result.stdout, result.stderr):
            assert MARKER not in text and "4242424" not in text

    written = [p for p in tmp_path.rglob("*") if p.is_file() and p.suffix in {".log", ".json"}]
    assert any(p.name == "pipeline.log" for p in written)
    for path in written:
        text = path.read_text(errors="ignore")
        assert MARKER not in text and "4242424" not in text, f"marker found in {path.name}"
