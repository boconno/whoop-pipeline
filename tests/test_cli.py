import sys

import pytest

from whoop_pipeline import cli, config
from whoop_pipeline.errors import EXIT_BUG, EXIT_OK, EXIT_USER_ERROR
from whoop_pipeline.logs import log_file


def _run(monkeypatch, *args) -> int:
    monkeypatch.setattr(sys, "argv", ["whoop-pipeline", *args])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    return exit_info.value.code


def test_build_sample_db_loads_both_sources(tmp_path, monkeypatch, capsys):
    db = tmp_path / "sample.duckdb"
    assert _run(monkeypatch, "build-sample-db", "--db", str(db)) == EXIT_OK
    out = capsys.readouterr().out
    assert db.exists()
    assert "raw.export_physiological_cycles" in out and "raw.api_cycles" in out


def test_build_sample_db_refuses_paths_inside_data_dir(monkeypatch, capsys):
    code = _run(monkeypatch, "build-sample-db", "--db", str(config.DATA_DIR / "x.duckdb"))
    assert code == EXIT_USER_ERROR
    assert "inside data/" in capsys.readouterr().out


def test_bad_source_setting_is_a_user_error(monkeypatch, capsys):
    monkeypatch.setenv("WHOOP_SOURCE", "nope")
    assert _run(monkeypatch, "load") == EXIT_USER_ERROR
    assert "WHOOP_SOURCE must be one of" in capsys.readouterr().out


def test_dbt_without_raw_tables_says_what_to_run(tmp_path, monkeypatch, capsys):
    from whoop_pipeline.db import connect

    db = tmp_path / "empty.duckdb"
    connect(db).close()
    assert _run(monkeypatch, "dbt", "--db", str(db), "build") == EXIT_USER_ERROR
    out = capsys.readouterr().out
    assert "missing raw tables" in out and "hint:" in out


def test_report_without_a_previous_run_is_a_user_error(tmp_path, monkeypatch, capsys):
    assert _run(monkeypatch, "report", "--db", str(tmp_path / "x.duckdb")) == EXIT_USER_ERROR
    assert "no dbt run recorded" in capsys.readouterr().out


def _crash(args):
    raise ValueError("SECRET-VALUE 72 bpm")


def test_unexpected_errors_never_show_their_message(monkeypatch, capsys):
    monkeypatch.setattr(cli, "_generate_sample", _crash)
    assert _run(monkeypatch, "generate-sample") == EXIT_BUG
    out = capsys.readouterr().out
    assert "unexpected ValueError at whoop_pipeline/cli.py" in out
    assert "SECRET" not in out
    assert "SECRET" not in log_file().read_text()


def test_debug_writes_the_full_message_to_the_log_file_only(monkeypatch, capsys):
    monkeypatch.setattr(cli, "_generate_sample", _crash)
    assert _run(monkeypatch, "--debug", "generate-sample") == EXIT_BUG
    assert "SECRET" not in capsys.readouterr().out
    assert "SECRET-VALUE 72 bpm" in log_file().read_text()
