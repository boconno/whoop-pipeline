"""The pipeline-monitor status file: what goes in it, and that nothing else does."""

import json
import os
import re
import stat
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from dagster import (
    AssetKey,
    AssetSelection,
    DagsterInstance,
    build_run_status_sensor_context,
    materialize,
)

from whoop_pipeline import config, dbt_runner
from whoop_pipeline.errors import EXIT_CHECKS_FAILED, EXIT_EXTERNAL, EXIT_USER_ERROR
from whoop_pipeline.orchestration import assets, status
from whoop_pipeline.orchestration.dbt import whoop_dbt
from whoop_pipeline.orchestration.definitions import ALL_ASSETS, defs
from whoop_pipeline.orchestration.resources import WhoopData
from whoop_pipeline.orchestration.status import (
    MAX_RUNS,
    RunFacts,
    auth_state,
    build_status,
    dbt_summary,
    record_run,
    run_entry,
    write_status,
)
from whoop_pipeline.whoop_api.tokens import Token, save_token

MARKER = "LEAKCHECK4242"
NOW = datetime(2026, 1, 10, 14, 5, tzinfo=UTC)
T0 = NOW.timestamp() - 300
FETCHED = {
    "cycles": {"fetched": True, "records": 8},
    "recoveries": {"fetched": True, "records": 8},
    "sleeps": {"fetched": True, "records": 9},
    "workouts": {"fetched": True, "records": 2},
}
SAMPLE = {kind: {"fetched": False} for kind in FETCHED}
ISO_RE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?\+00:00$")


def facts(**overrides) -> RunFacts:
    base = dict(started=T0, finished=T0 + 120, status="success", tags={}, fetches=FETCHED)
    return RunFacts(**(base | overrides))


def auth_failure(code="invalid_grant", step="api_files__cycles", **overrides) -> RunFacts:
    failure = dict(
        status="failure",
        failed_step=step,
        exit_code=EXIT_USER_ERROR,
        error_type="WhoopAuthError",
        auth_error_code=code,
        fetches={},
    )
    return facts(**(failure | overrides))


def assert_contract_shaped(doc: dict) -> None:
    """The same rules pipeline-monitor enforces, written out: only known keys, identifiers,
    counts and UTC timestamps."""
    assert set(doc) == {
        "schema_version",
        "pipeline",
        "updated_at",
        "expected_interval_hours",
        "auth",
        "runs",
    }
    assert doc["pipeline"] == "whoop" and doc["expected_interval_hours"] == 24
    assert ISO_RE.match(doc["updated_at"])
    if doc["auth"] is not None:
        assert set(doc["auth"]) == {"ok", "checked_at", "error_code"}
        code = doc["auth"]["error_code"]
        assert code is None or status.IDENT_RE.fullmatch(code)
    assert len(doc["runs"]) <= MAX_RUNS
    starts = [datetime.fromisoformat(r["started_at"]) for r in doc["runs"]]
    assert starts == sorted(starts, reverse=True)
    for run in doc["runs"]:
        assert set(run) == status.RUN_KEYS
        assert ISO_RE.match(run["started_at"]) and ISO_RE.match(run["finished_at"])
        assert run["finished_at"] >= run["started_at"]
        for key in ("failed_step", "error_type"):
            assert run[key] is None or status.IDENT_RE.fullmatch(run[key])
        assert run["rows_synced"] is None or isinstance(run["rows_synced"], int)
        if run["dbt"] is not None:
            assert set(run["dbt"]) == {"pass", "warn", "error", "skip", "failed_tests"}
            assert all(status.IDENT_RE.fullmatch(t) for t in run["dbt"]["failed_tests"])


# --- one run -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "tags, expected",
    [
        ({"dagster/schedule_name": "whoop_daily_schedule"}, "schedule"),
        ({"dagster/parent_run_id": "abc"}, "retry"),
        ({}, "manual"),
    ],
)
def test_trigger(tags, expected):
    assert run_entry(facts(tags=tags), None)["trigger"] == expected


def test_success_entry_counts_records_over_every_kind():
    entry = run_entry(facts(), None)
    assert entry["status"] == "success" and entry["rows_synced"] == 27
    assert entry["failed_step"] is None and entry["error_type"] is None


def test_sample_run_has_no_row_count():
    assert run_entry(facts(fetches=SAMPLE), None)["rows_synced"] is None
    assert run_entry(facts(fetches={}), None)["rows_synced"] is None


def test_odd_record_counts_give_no_row_count():
    for odd in (True, -1, "8", None):
        fetches = FETCHED | {"sleeps": {"fetched": True, "records": odd}}
        assert run_entry(facts(fetches=fetches), None)["rows_synced"] is None


@pytest.mark.parametrize(
    "exit_code, error_type, expected",
    [
        (EXIT_CHECKS_FAILED, "ChecksFailedError", "ChecksFailedError"),
        (EXIT_USER_ERROR, "WhoopAuthError", "WhoopAuthError"),
        (EXIT_EXTERNAL, None, "ExternalServiceError"),  # no error_type: from the exit code
        (None, None, "UnexpectedError"),
        (EXIT_USER_ERROR, f"has spaces {MARKER}", "UserInputError"),  # not an identifier
    ],
)
def test_failure_entry(exit_code, error_type, expected):
    entry = run_entry(
        facts(
            status="failure",
            failed_step="whoop_dbt",
            exit_code=exit_code,
            error_type=error_type,
            fetches={},
        ),
        None,
    )
    assert (entry["failed_step"], entry["error_type"]) == ("whoop_dbt", expected)


def test_odd_step_names_are_dropped():
    entry = run_entry(facts(status="failure", failed_step="has spaces; and more"), None)
    assert entry["failed_step"] is None


# --- auth --------------------------------------------------------------------------------


def test_successful_fetch_means_auth_ok():
    auth = auth_state(facts(), None)
    assert auth["ok"] is True and auth["error_code"] is None


def test_login_error_on_a_fetch_step_means_auth_failing():
    assert auth_state(auth_failure(), None) == {
        "ok": False,
        "checked_at": datetime.fromtimestamp(T0 + 120, UTC).isoformat(),
        "error_code": "invalid_grant",
    }


def test_other_failures_keep_the_last_auth_state():
    previous = {"ok": True, "checked_at": "2026-01-09T14:00:00+00:00", "error_code": None}
    network = facts(
        status="failure",
        failed_step="api_files__cycles",
        exit_code=EXIT_EXTERNAL,
        error_type="ExternalServiceError",
        fetches={},
    )
    dbt_failed = facts(status="failure", failed_step="whoop_dbt", fetches={})
    not_a_fetch = auth_failure(step="raw_api_tables")
    odd_code = auth_failure(code=f"{MARKER} with spaces")
    for f in (network, dbt_failed, not_a_fetch, odd_code):
        assert auth_state(f, previous) is previous


def test_sample_runs_never_claim_auth():
    assert auth_state(facts(fetches=SAMPLE), None) is None


# --- dbt counts --------------------------------------------------------------------------


def _run_results(path: Path, results: list[dict], mtime: float) -> Path:
    path.write_text(json.dumps({"results": results}))
    os.utime(path, (mtime, mtime))
    return path


RESULTS = [
    {"unique_id": "model.whoop_pipeline.stg_api__cycles", "status": "success"},
    {"unique_id": "test.whoop_pipeline.not_null_fct_cycles_cycle_id.abc", "status": "pass"},
    {"unique_id": "test.whoop_pipeline.assert_sleep_stages.def", "status": "warn", "failures": 3},
    {"unique_id": "test.whoop_pipeline.unique_fct_sleeps_id.123", "status": "fail", "failures": 1},
]


def test_dbt_counts_for_this_run(tmp_path):
    path = _run_results(tmp_path / "run_results.json", RESULTS, T0 + 60)
    summary = dbt_summary(path, T0, T0 + 120)
    assert (summary["pass"], summary["warn"], summary["error"]) == (2, 1, 1)
    assert summary["failed_tests"] == ["assert_sleep_stages", "unique_fct_sleeps_id"]


def test_dbt_results_from_an_earlier_run_are_ignored(tmp_path):
    path = _run_results(tmp_path / "run_results.json", RESULTS, T0 - 86400)
    assert dbt_summary(path, T0, T0 + 120) is None


def test_missing_or_broken_run_results(tmp_path):
    assert dbt_summary(tmp_path / "none.json", T0, T0 + 120) is None
    broken = tmp_path / "broken.json"
    broken.write_text("{")
    os.utime(broken, (T0 + 1, T0 + 1))
    assert dbt_summary(broken, T0, T0 + 120) is None


# --- the file ----------------------------------------------------------------------------


def test_build_status_is_contract_shaped():
    doc = build_status(facts(), None, {}, NOW)
    assert_contract_shaped(doc)
    assert doc["auth"]["ok"] is True


def test_merge_keeps_newest_first_and_caps_history():
    previous = {}
    for day in range(MAX_RUNS + 5):
        start = T0 - (MAX_RUNS + 5 - day) * 86400
        previous = build_status(facts(started=start, finished=start + 60), None, previous, NOW)
    starts = [r["started_at"] for r in previous["runs"]]
    assert len(starts) == MAX_RUNS
    assert starts == sorted(starts, reverse=True)
    assert starts[0] == datetime.fromtimestamp(T0 - 86400, UTC).isoformat()


def test_same_run_twice_is_not_duplicated():
    doc = build_status(facts(), None, {}, NOW)
    assert len(build_status(facts(), None, doc, NOW)["runs"]) == 1


def test_a_clock_that_went_back_keeps_runs_in_order():
    """After a reboot the Pi's clock can lag: the next run seems to start before the last."""
    doc = build_status(facts(), None, {}, NOW)
    behind = facts(started=T0 - 3 * 86400, finished=T0 - 3 * 86400 + 60, status="failure")
    doc = build_status(behind, None, doc, NOW)
    assert_contract_shaped(doc)
    newest, older = doc["runs"]
    assert newest["status"] == "failure" and older["status"] == "success"
    assert newest["started_at"] > older["started_at"]


def test_malformed_previous_file_is_dropped_not_copied():
    previous = {
        "runs": [
            {"started_at": "x", "recovery_score": MARKER},
            dict.fromkeys(status.RUN_KEYS, None) | {"started_at": "not a time"},
            "junk",
        ],
        "auth": {"ok": True, "token": MARKER},
    }
    doc = build_status(facts(fetches={}), None, previous, NOW)
    assert len(doc["runs"]) == 1 and doc["auth"] is None
    assert MARKER not in json.dumps(doc)


def test_write_status_is_atomic_and_group_readable(tmp_path):
    old = os.umask(0o077)
    try:
        path = write_status(tmp_path, build_status(facts(), None, {}, NOW))
    finally:
        os.umask(old)
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert not (tmp_path / "status.json.tmp").exists()
    assert_contract_shaped(json.loads(path.read_text()))


def test_write_status_refuses_a_planted_symlink(tmp_path):
    target = tmp_path / "elsewhere"
    target.write_text("keep")
    (tmp_path / "status.json.tmp").symlink_to(target)
    with pytest.raises(OSError):
        write_status(tmp_path, build_status(facts(), None, {}, NOW))
    assert target.read_text() == "keep"


# --- end to end through Dagster ----------------------------------------------------------


def _context(instance, result, event):
    run = instance.get_run_by_id(result.run_id)
    return build_run_status_sensor_context(
        sensor_name="test", dagster_event=event, dagster_instance=instance, dagster_run=run
    )


@pytest.fixture
def status_dir(tmp_path, monkeypatch):
    out = tmp_path / "status"
    out.mkdir()
    monkeypatch.setenv(status.STATUS_DIR_ENV, str(out))
    return out


@pytest.fixture
def real_source(tmp_path, monkeypatch):
    """Real-source fetches against a fake WHOOP API; `handler` decides what it answers."""
    monkeypatch.setenv("WHOOP_CLIENT_ID", f"id-{MARKER}")
    monkeypatch.setenv("WHOOP_CLIENT_SECRET", f"secret-{MARKER}")
    monkeypatch.setenv("WHOOP_REDIRECT_URI", "http://localhost:8080/callback")
    monkeypatch.setitem(config.API_DIRS, "real", tmp_path / "api")

    def use(handler):
        monkeypatch.setattr(
            assets,
            "make_http_client",
            lambda: httpx.Client(transport=httpx.MockTransport(handler)),
        )
        return {"whoop": WhoopData(source="real", db_path=str(tmp_path / "real.duckdb"))}

    return use


FETCH_ASSETS = AssetSelection.assets(*[AssetKey(["api_files", k]) for k in FETCHED])


def test_sensors_are_registered_and_on_by_default():
    names = {s.name for s in defs.sensors}
    assert names == {
        "pipeline_status_on_success",
        "pipeline_status_on_failure",
        "pipeline_status_on_canceled",
    }
    for sensor in defs.sensors:
        assert sensor.default_status.value == "RUNNING"
        assert sensor.minimum_interval_seconds >= 60


def test_record_run_after_a_real_sample_run(tmp_path, status_dir):
    db = tmp_path / "db" / "sample.duckdb"
    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS, instance=instance, resources={"whoop": WhoopData(db_path=str(db))}
    )
    assert result.success
    run_results = dbt_runner.artifacts_dir(db) / "target" / "run_results.json"
    record_run(_context(instance, result, result.get_run_success_event()), "success", run_results)

    doc = json.loads((status_dir / "status.json").read_text())
    assert_contract_shaped(doc)
    [run] = doc["runs"]
    assert run["status"] == "success" and run["trigger"] == "manual"
    assert run["rows_synced"] is None  # sample data: nothing fetched
    assert run["dbt"]["pass"] > 0 and run["dbt"]["error"] == 0
    assert doc["auth"] is None  # sample data never talks to WHOOP


def test_record_run_after_a_failed_run(tmp_path, status_dir):
    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(whoop_dbt),
        instance=instance,
        resources={"whoop": WhoopData(db_path=str(tmp_path / "empty.duckdb"))},
        raise_on_error=False,
    )
    assert not result.success
    record_run(
        _context(instance, result, result.get_run_failure_event()), "failure", tmp_path / "x.json"
    )
    [run] = json.loads((status_dir / "status.json").read_text())["runs"]
    assert run["status"] == "failure"
    assert run["failed_step"] == "whoop_dbt" and run["error_type"] == "UserInputError"
    assert run["dbt"] is None


def test_record_run_after_a_real_fetch(tmp_path, status_dir, real_source):
    """Records, paging tokens and credentials all carry the marker; only counts get out."""
    save_token(Token(f"access-{MARKER}", f"refresh-{MARKER}", time.time() + 3600, "offline"))

    def handler(request):
        return httpx.Response(200, json={"records": [{"score": MARKER}, {"note": MARKER}]})

    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS, selection=FETCH_ASSETS, instance=instance, resources=real_source(handler)
    )
    assert result.success
    record_run(_context(instance, result, result.get_run_success_event()), "success", tmp_path)

    text = (status_dir / "status.json").read_text()
    assert MARKER not in text
    doc = json.loads(text)
    assert_contract_shaped(doc)
    assert doc["runs"][0]["rows_synced"] == 8  # 2 records x 4 kinds
    assert doc["auth"]["ok"] is True


def test_record_run_after_the_login_stopped_working(tmp_path, status_dir, real_source):
    """An expired token whose refresh WHOOP rejects: auth failing, with WHOOP's code only."""
    save_token(Token(f"access-{MARKER}", f"refresh-{MARKER}", 0, "offline"))

    def handler(request):
        if request.url.path.endswith("/oauth2/token"):
            body = {"error": "invalid_grant", "error_description": MARKER}
            return httpx.Response(400, json=body)
        return httpx.Response(200, json={"records": [{"score": MARKER}]})

    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS,
        selection=FETCH_ASSETS,
        instance=instance,
        resources=real_source(handler),
        raise_on_error=False,
    )
    assert not result.success
    record_run(_context(instance, result, result.get_run_failure_event()), "failure", tmp_path)

    text = (status_dir / "status.json").read_text()
    assert MARKER not in text
    doc = json.loads(text)
    assert_contract_shaped(doc)
    [run] = doc["runs"]
    assert run["failed_step"].startswith("api_files__")
    assert run["error_type"] == "WhoopAuthError"
    assert doc["auth"]["ok"] is False and doc["auth"]["error_code"] == "invalid_grant"


def test_record_run_without_a_login(tmp_path, status_dir, real_source):
    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS,
        selection=FETCH_ASSETS,
        instance=instance,
        resources=real_source(lambda request: httpx.Response(500)),
        raise_on_error=False,
    )
    record_run(_context(instance, result, result.get_run_failure_event()), "failure", tmp_path)
    doc = json.loads((status_dir / "status.json").read_text())
    assert doc["auth"]["error_code"] == "not_logged_in"


def test_unexpected_errors_are_reported_by_class_name(tmp_path, status_dir, monkeypatch):
    def broken_load(conn, api_dir):
        raise KeyError(MARKER)

    monkeypatch.setattr(assets, "load_api_json", broken_load)
    instance = DagsterInstance.ephemeral()
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(assets.raw_api_tables),
        instance=instance,
        resources={"whoop": WhoopData(db_path=str(tmp_path / "x.duckdb"))},
        raise_on_error=False,
    )
    record_run(_context(instance, result, result.get_run_failure_event()), "failure", tmp_path)
    text = (status_dir / "status.json").read_text()
    assert MARKER not in text
    [run] = json.loads(text)["runs"]
    assert (run["failed_step"], run["error_type"]) == ("raw_api_tables", "KeyError")


def test_nothing_written_without_the_setting(tmp_path, monkeypatch):
    monkeypatch.delenv(status.STATUS_DIR_ENV, raising=False)
    record_run(object(), "success")  # returns before touching the context
    assert not [p for p in tmp_path.iterdir() if p.name != "logs"]


def test_a_broken_status_folder_never_breaks_the_pipeline(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv(status.STATUS_DIR_ENV, str(tmp_path / "missing"))
    record_run(object(), "success")  # bad context and missing folder: logged, not raised
    assert "couldn't write the pipeline-monitor status file" in caplog.text


# --- optional: the real validator, when pipeline-monitor sits next to this repo ----------

MONITOR_SRC = Path(__file__).resolve().parents[2] / "pipeline-monitor" / "src"


@pytest.mark.skipif(not MONITOR_SRC.exists(), reason="pipeline-monitor isn't checked out here")
def test_pipeline_monitor_accepts_the_file(monkeypatch):
    monkeypatch.syspath_prepend(str(MONITOR_SRC))
    from pipeline_monitor.contract import parse_status

    previous = {}
    runs = [
        facts(started=T0 - 3 * 86400, finished=T0 - 3 * 86400 + 90),
        auth_failure(started=T0 - 2 * 86400, finished=T0 - 2 * 86400 + 30),
        facts(started=T0 - 86400, finished=T0 - 86400 + 30, status="canceled", fetches={}),
        facts(),
        facts(started=T0 - 9 * 86400, finished=T0 - 9 * 86400 + 60),  # a clock that went back
    ]
    for i, f in enumerate(runs):
        dbt = {"pass": 60, "warn": i, "error": 0, "skip": 0, "failed_tests": ["assert_x"]}
        previous = build_status(f, dbt, previous, NOW)
        parse_status(json.loads(json.dumps(previous)), expected_name="whoop")
    parsed = parse_status(json.loads(json.dumps(previous)), expected_name="whoop")
    assert len(parsed.runs) == len(runs) and parsed.auth.ok
    sys.modules.pop("pipeline_monitor.contract", None)
