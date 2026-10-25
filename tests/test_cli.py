import sys

import pytest

from whoop_pipeline import cli, config


def _run(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["whoop-pipeline", *args])
    cli.main()


def test_build_sample_db_loads_both_sources(tmp_path, monkeypatch, capsys):
    db = tmp_path / "sample.duckdb"
    _run(monkeypatch, "build-sample-db", "--db", str(db))
    out = capsys.readouterr().out
    assert db.exists()
    assert "raw.export_physiological_cycles" in out and "raw.api_cycles" in out


def test_build_sample_db_refuses_paths_inside_data_dir(monkeypatch):
    with pytest.raises(SystemExit, match="inside data/"):
        _run(monkeypatch, "build-sample-db", "--db", str(config.DATA_DIR / "x.duckdb"))
