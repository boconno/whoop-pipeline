import pytest


@pytest.fixture(autouse=True)
def _log_to_tmp(tmp_path, monkeypatch):
    """Keep test runs out of data/logs/."""
    monkeypatch.setenv("WHOOP_LOG_DIR", str(tmp_path / "logs"))
