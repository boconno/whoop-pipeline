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


def test_credentials_tokens_and_api_bodies_never_reach_output_or_logs(monkeypatch, capsys):
    """auth status/check with secrets and an API body that all contain the marker."""
    import httpx
    import pytest

    from whoop_pipeline import cli
    from whoop_pipeline.logs import log_file
    from whoop_pipeline.whoop_api.tokens import Token, save_token

    monkeypatch.setenv("WHOOP_CLIENT_ID", f"id-{MARKER}")
    monkeypatch.setenv("WHOOP_CLIENT_SECRET", f"secret-{MARKER}")
    monkeypatch.setenv("WHOOP_REDIRECT_URI", "http://localhost:8080/callback")
    save_token(Token(f"access-{MARKER}", f"refresh-{MARKER}", 0, "offline read:cycles"))

    def handler(request):
        if request.url.path.endswith("/oauth2/token"):
            body = {
                "access_token": f"access2-{MARKER}",
                "refresh_token": f"r2-{MARKER}",
                "expires_in": 3600,
            }
            return httpx.Response(200, json=body)
        return httpx.Response(
            200, json={"records": [{"score": {"strain": MARKER}}], "next_token": MARKER}
        )

    monkeypatch.setattr(
        cli, "make_http_client", lambda: httpx.Client(transport=httpx.MockTransport(handler))
    )
    for command in (["auth", "check"], ["auth", "status"], ["--debug", "auth", "check"]):
        monkeypatch.setattr("sys.argv", ["whoop-pipeline", *command])
        with pytest.raises(SystemExit) as exit_info:
            cli.main()
        assert exit_info.value.code == 0
    out = capsys.readouterr().out
    assert "returned 1 record" in out
    assert MARKER not in out
    assert MARKER not in log_file().read_text()


def test_fetched_records_never_reach_output_or_logs(tmp_path, monkeypatch, capsys):
    """fetch with records, paging tokens and an error page that all contain the marker."""
    import time

    import httpx
    import pytest

    from whoop_pipeline import cli, config
    from whoop_pipeline.logs import log_file
    from whoop_pipeline.whoop_api.tokens import Token, save_token

    monkeypatch.setenv("WHOOP_CLIENT_ID", f"id-{MARKER}")
    monkeypatch.setenv("WHOOP_CLIENT_SECRET", f"secret-{MARKER}")
    monkeypatch.setenv("WHOOP_REDIRECT_URI", "http://localhost:8080/callback")
    monkeypatch.setitem(config.API_DIRS, "real", tmp_path / "api")
    save_token(Token(f"access-{MARKER}", f"refresh-{MARKER}", time.time() + 3600, "offline"))

    def handler(request):
        if request.url.path.endswith("/workout"):
            return httpx.Response(403, json={"error": MARKER})
        if request.url.params.get("nextToken"):
            return httpx.Response(200, json={"records": [{"note": MARKER}]})
        return httpx.Response(200, json={"records": [{"note": MARKER}], "next_token": MARKER})

    monkeypatch.setattr(
        cli, "make_http_client", lambda: httpx.Client(transport=httpx.MockTransport(handler))
    )
    for command in (["fetch"], ["--debug", "fetch", "--full"]):
        monkeypatch.setattr("sys.argv", ["whoop-pipeline", *command])
        with pytest.raises(SystemExit) as exit_info:
            cli.main()
        assert exit_info.value.code == 4  # workouts fail after the other kinds are saved
    out = capsys.readouterr().out
    assert "cycles" in out and "2 record(s)" in out
    assert MARKER not in out
    assert MARKER not in log_file().read_text()
    saved = next((tmp_path / "api" / "cycles").glob("*.json"))
    assert MARKER in saved.read_text()  # the data itself is saved, just never shown


def _dagster_text(result) -> str:
    """Every event Dagster stored for a run (messages, metadata, errors), as one string."""
    from dagster._serdes import serialize_value

    return "\n".join(serialize_value(e) for e in result.all_events)


def test_planted_values_never_reach_dagster_events(tmp_path, capfd):
    from dagster import AssetSelection, materialize

    from whoop_pipeline.orchestration.assets import raw_api_tables, raw_export_tables
    from whoop_pipeline.orchestration.dbt import whoop_dbt
    from whoop_pipeline.orchestration.definitions import ALL_ASSETS
    from whoop_pipeline.orchestration.resources import WhoopData

    resources = {"whoop": WhoopData(db_path=str(tmp_path / "sample.duckdb"))}
    raw = AssetSelection.assets(raw_export_tables, raw_api_tables)
    assert materialize(ALL_ASSETS, selection=raw, resources=resources).success
    _plant_markers(tmp_path / "sample.duckdb")

    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(whoop_dbt),
        resources=resources,
        raise_on_error=False,
    )
    assert not result.success
    [failure] = [e for e in result.all_events if e.is_step_failure]
    assert "dbt models or tests failed" in failure.step_failure_data.error.message
    assert "ERROR" in failure.step_failure_data.error.message  # the planted problems, by name
    out, err = capfd.readouterr()
    for text in (_dagster_text(result), out, err):
        assert MARKER not in text and "4242424" not in text


def test_unexpected_errors_reach_dagster_without_their_message(tmp_path, monkeypatch, capfd):
    from dagster import AssetSelection, materialize

    from whoop_pipeline.orchestration import assets
    from whoop_pipeline.orchestration.definitions import ALL_ASSETS
    from whoop_pipeline.orchestration.resources import WhoopData

    def broken_load(conn, api_dir):
        try:
            raise ValueError(f"cause {MARKER}")
        except ValueError as cause:
            raise KeyError(f"value {MARKER}") from cause

    monkeypatch.setattr(assets, "load_api_json", broken_load)
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(assets.raw_api_tables),
        resources={"whoop": WhoopData(db_path=str(tmp_path / "x.duckdb"))},
        raise_on_error=False,
    )
    [failure] = [e for e in result.all_events if e.is_step_failure]
    assert "unexpected KeyError at" in failure.step_failure_data.error.message
    out, err = capfd.readouterr()
    for text in (_dagster_text(result), out, err):
        assert MARKER not in text
