"""Write a values-free status file for pipeline-monitor after every daily run.

The format is pipeline-monitor's status contract (its docs/status-contract.md): names,
counts, times and statuses only. pipeline-monitor rejects anything else, so this module
builds each field from codes and counts and drops anything that isn't an identifier.
Health data never goes in: no record values, no record dates, no IDs, no messages.

Run-status sensors call `record_run` when a daily run succeeds, fails or is canceled.
It merges that run into the last 30 kept in the file and writes it atomically. Nothing
is written unless WHOOP_STATUS_DIR is set (it is on the Pi: /var/lib/pipeline-status/whoop).
"""

from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import (
    DagsterEventType,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunStatusSensorContext,
    run_status_sensor,
)

from whoop_pipeline import config, dbt_runner
from whoop_pipeline.errors import (
    EXIT_BUG,
    EXIT_CHECKS_FAILED,
    EXIT_EXTERNAL,
    EXIT_USER_ERROR,
)
from whoop_pipeline.orchestration.resources import WhoopData
from whoop_pipeline.orchestration.schedule import daily_job

log = logging.getLogger(__name__)

STATUS_DIR_ENV = "WHOOP_STATUS_DIR"
PIPELINE = "whoop"
SCHEMA_VERSION = 1
EXPECTED_INTERVAL_HOURS = 24
MAX_RUNS = 30
MAX_FAILED_TESTS = 50
FETCH_PREFIX = "api_files"  # the fetch assets: api_files/<kind> (step keys api_files__<kind>)
SENSOR_INTERVAL_S = 120
CLOCK_STEP_S = 0.001  # how far past the newest run a run is moved if the clock went back

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.:/\-]{0,127}$")
ERROR_TYPES = {  # used when a failure carries no error_type of its own
    EXIT_CHECKS_FAILED: "ChecksFailedError",
    EXIT_USER_ERROR: "UserInputError",
    EXIT_EXTERNAL: "ExternalServiceError",
    EXIT_BUG: "UnexpectedError",
}
RUN_KEYS = {
    "started_at",
    "finished_at",
    "status",
    "trigger",
    "failed_step",
    "error_type",
    "rows_synced",
    "dbt",
}


def ident(value: object) -> str | None:
    """The value if it's a plain identifier, else None: nothing else may go in the file."""
    text = value if isinstance(value, str) else ""
    return text if IDENT_RE.fullmatch(text) else None


def iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=UTC).isoformat()


def _count(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


# --- what happened in one run ------------------------------------------------------------


@dataclass(frozen=True)
class RunFacts:
    """Everything the status file needs about a run, gathered from Dagster's records."""

    started: float
    finished: float
    status: str  # success, failure or canceled
    tags: dict[str, str]
    failed_step: str | None = None
    exit_code: int | None = None
    error_type: str | None = None
    auth_error_code: str | None = None
    # Materialization metadata of each fetch asset that ran, keyed by kind (counts only).
    fetches: dict[str, dict[str, Any]] = field(default_factory=dict)


def trigger(tags: dict[str, str]) -> str:
    if tags.get("dagster/parent_run_id"):
        return "retry"
    if tags.get("dagster/schedule_name"):
        return "schedule"
    return "manual"


def is_fetch_step(step: str | None) -> bool:
    return bool(step) and step.startswith(FETCH_PREFIX)


def rows_synced(fetches: dict[str, dict[str, Any]]) -> int | None:
    """Records fetched from the WHOOP API in this run, over every kind that was fetched.
    None when nothing was fetched (sample data, or the run stopped before fetching)."""
    total, fetched = 0, False
    for metadata in fetches.values():
        if metadata.get("fetched") is not True:
            continue
        records = _count(metadata.get("records"))
        if records is None:
            return None
        total += records
        fetched = True
    return total if fetched else None


def error_type(facts: RunFacts) -> str:
    return ident(facts.error_type) or ERROR_TYPES.get(facts.exit_code, "UnexpectedError")


def dbt_summary(run_results: Path, started: float, finished: float) -> dict[str, Any] | None:
    """dbt counts for this run, if dbt ran during it: the same counts the CLI prints."""
    try:
        modified = run_results.stat().st_mtime
    except OSError:
        return None
    if not started - 1 <= modified <= finished + 1:
        return None  # left over from an earlier run: dbt didn't run this time
    try:
        _, counts = dbt_runner.summarize(run_results)
        results = json.loads(run_results.read_text())["results"]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
    failed = []
    for result in results:
        status = str(result.get("status", "")).lower()
        unique_id = str(result.get("unique_id", ""))
        if unique_id.startswith("test.") and status in ("warn", "fail", "error"):
            parts = unique_id.split(".")
            name = ident(parts[2] if len(parts) >= 3 else None)
            if name and name not in failed:
                failed.append(name)
    return {
        "pass": counts["PASS"],
        "warn": counts["WARN"],
        "error": counts["ERROR"],
        "skip": counts["SKIP"],
        "failed_tests": failed[:MAX_FAILED_TESTS],
    }


def run_entry(facts: RunFacts, dbt: dict[str, Any] | None) -> dict[str, Any]:
    failed = facts.status == "failure"
    return {
        "started_at": iso(facts.started),
        "finished_at": iso(max(facts.finished, facts.started)),
        "status": facts.status,
        "trigger": trigger(facts.tags),
        "failed_step": ident(facts.failed_step) if failed else None,
        "error_type": error_type(facts) if failed else None,
        "rows_synced": rows_synced(facts.fetches),
        "dbt": dbt,
    }


def auth_state(facts: RunFacts, previous: dict | None) -> dict | None:
    """A fetch step that failed because you must log in again proves the login is broken;
    a successful fetch proves it works. Anything else leaves the last known state alone."""
    when = iso(max(facts.finished, facts.started))
    code = ident(facts.auth_error_code)
    if is_fetch_step(facts.failed_step) and code:
        return {"ok": False, "checked_at": when, "error_code": code}
    if rows_synced(facts.fetches) is not None:
        return {"ok": True, "checked_at": when, "error_code": None}
    return previous


# --- the file ----------------------------------------------------------------------------


def _previous_runs(doc: dict) -> list[dict]:
    """Runs this module wrote before. Anything malformed is dropped rather than repaired."""
    runs = doc.get("runs")
    if not isinstance(runs, list):
        return []
    kept = []
    for run in runs:
        if isinstance(run, dict) and set(run) == RUN_KEYS and isinstance(run["started_at"], str):
            try:
                datetime.fromisoformat(run["started_at"])
            except ValueError:
                continue
            kept.append(run)
    return kept


def _previous_auth(doc: dict) -> dict | None:
    auth = doc.get("auth")
    if isinstance(auth, dict) and set(auth) == {"ok", "checked_at", "error_code"}:
        return auth
    return None


def _after_clock_jumps(facts: RunFacts, runs: list[dict]) -> RunFacts:
    """The Pi has no battery-backed clock: after a reboot its time can lag until NTP syncs,
    so a new run can seem to start before the last one, and pipeline-monitor rejects runs
    out of order. Move such a run just after the newest one instead."""
    if not runs:
        return facts
    newest = max(datetime.fromisoformat(r["started_at"]).timestamp() for r in runs)
    if facts.started >= newest:
        return facts
    started = newest + CLOCK_STEP_S
    return replace(facts, started=started, finished=max(facts.finished, started))


def read_status(path: Path) -> dict:
    try:
        doc = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


def build_status(facts: RunFacts, dbt: dict | None, previous: dict, now: datetime) -> dict:
    runs = _previous_runs(previous)
    same_start = iso(facts.started)  # the same run recorded again replaces itself
    runs = [r for r in runs if r["started_at"] != same_start]
    facts = _after_clock_jumps(facts, runs)
    runs.append(run_entry(facts, dbt))
    runs.sort(key=lambda r: datetime.fromisoformat(r["started_at"]), reverse=True)
    return {
        "schema_version": SCHEMA_VERSION,
        "pipeline": PIPELINE,
        "updated_at": now.isoformat(),
        "expected_interval_hours": EXPECTED_INTERVAL_HOURS,
        "auth": auth_state(facts, _previous_auth(previous)),
        "runs": runs[:MAX_RUNS],
    }


def write_status(directory: Path, doc: dict) -> Path:
    """Atomic write, mode 0640 (the folder's setgid group lets pipeline-monitor read it)."""
    path = directory / "status.json"
    tmp = directory / "status.json.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o640)
    try:
        os.fchmod(fd, 0o640)  # the services run with UMask=0077
        with os.fdopen(fd, "w", closefd=False) as handle:
            json.dump(doc, handle, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
    finally:
        os.close(fd)
    os.replace(tmp, path)
    return path


def status_dir() -> Path | None:
    value = os.environ.get(STATUS_DIR_ENV)
    return Path(value) if value else None


# --- from Dagster ------------------------------------------------------------------------


def _metadata_value(entry) -> Any:
    return getattr(entry, "value", entry)


def gather_facts(context: RunStatusSensorContext, status: str) -> RunFacts:
    run = context.dagster_run
    instance = context.instance
    record = instance.get_run_record_by_id(run.run_id)
    started = (record.start_time or record.create_timestamp.timestamp()) if record else 0.0
    finished = (record.end_time or record.update_timestamp.timestamp()) if record else started

    failed_step = exit_code = err_type = auth_code = None
    for event in instance.get_records_for_run(
        run.run_id, of_type=DagsterEventType.STEP_FAILURE
    ).records:
        dagster_event = event.event_log_entry.dagster_event
        failed_step = dagster_event.step_key
        user_data = getattr(dagster_event.event_specific_data, "user_failure_data", None)
        metadata = getattr(user_data, "metadata", None) or {}
        code = _metadata_value(metadata.get("exit_code"))
        exit_code = code if isinstance(code, int) else EXIT_BUG
        err_type = ident(_metadata_value(metadata.get("error_type")))
        auth_code = ident(_metadata_value(metadata.get("auth_error_code")))

    fetches = {}
    for event in instance.get_records_for_run(
        run.run_id, of_type=DagsterEventType.ASSET_MATERIALIZATION
    ).records:
        materialization = event.event_log_entry.dagster_event.event_specific_data.materialization
        path = materialization.asset_key.path
        if len(path) == 2 and path[0] == FETCH_PREFIX:
            fetches[path[1]] = {
                k: _metadata_value(v)
                for k, v in materialization.metadata.items()
                if k in ("fetched", "records")  # counts only
            }

    return RunFacts(
        started=started,
        finished=finished,
        status=status,
        tags=dict(run.tags),
        failed_step=failed_step,
        exit_code=exit_code,
        error_type=err_type,
        auth_error_code=auth_code,
        fetches=fetches,
    )


def default_run_results() -> Path:
    db_path = WhoopData(source=config.current_source()).database()
    return dbt_runner.artifacts_dir(db_path) / "target" / "run_results.json"


def record_run(
    context: RunStatusSensorContext, status: str, run_results: Path | None = None
) -> None:
    directory = status_dir()
    if directory is None:
        return
    try:
        facts = gather_facts(context, status)
        run_results = run_results or default_run_results()
        dbt = dbt_summary(run_results, facts.started, facts.finished)
        path = directory / "status.json"
        write_status(directory, build_status(facts, dbt, read_status(path), datetime.now(UTC)))
        log.info("wrote the pipeline-monitor status file (%s)", status)
    except Exception as err:  # noqa: BLE001 - a status file must never break the pipeline
        log.warning("couldn't write the pipeline-monitor status file (%s)", type(err).__name__)


def _sensor(run_status: DagsterRunStatus, status: str):
    @run_status_sensor(
        name=f"pipeline_status_on_{status}",
        run_status=run_status,
        monitored_jobs=[daily_job],
        default_status=DefaultSensorStatus.RUNNING,
        minimum_interval_seconds=SENSOR_INTERVAL_S,
        description=f"Writes pipeline-monitor's status file when a daily run ends ({status}).",
    )
    def sensor(context: RunStatusSensorContext):
        record_run(context, status)

    return sensor


STATUS_SENSORS = [
    _sensor(DagsterRunStatus.SUCCESS, "success"),
    _sensor(DagsterRunStatus.FAILURE, "failure"),
    _sensor(DagsterRunStatus.CANCELED, "canceled"),
]
