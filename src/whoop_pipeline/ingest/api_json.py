"""Load saved WHOOP API responses into DuckDB `raw.api_*` tables.

Each raw table keeps one row per API record, exactly as received: the JSON payload plus
the file it came from, its endpoint and when it was fetched. Parsing happens later in dbt.

Saved files live in one folder per kind, one file per fetch, named by fetch time (UTC):
    <api dir>/cycles/2026-10-25T183000Z-full.json   a full-history fetch
    <api dir>/cycles/2026-10-26T070000Z.json        a later, recent-days-only fetch
Each file: {"endpoint": "/v2/cycle", "fetched_at": "<ISO-8601 UTC>", "records": [...]}

Files are never edited. A full fetch is a complete copy of everything WHOOP has, so files
older than the newest full fetch are skipped; that's how records deleted in WHOOP drop
out. The same record can appear in several files; dbt keeps the most recently fetched.

Every load rebuilds the tables from the files, so the database always matches them.
"""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

import duckdb

from whoop_pipeline.errors import UserInputError

log = logging.getLogger(__name__)


class ApiFile(NamedTuple):
    table: str
    endpoint: str


# Saved-file folder name -> raw table and WHOOP v2 endpoint.
API_FILES: dict[str, ApiFile] = {
    "cycles": ApiFile("raw.api_cycles", "/v2/cycle"),
    "recoveries": ApiFile("raw.api_recoveries", "/v2/recovery"),
    "sleeps": ApiFile("raw.api_sleeps", "/v2/activity/sleep"),
    "workouts": ApiFile("raw.api_workouts", "/v2/activity/workout"),
}

COLUMNS = "source_file VARCHAR, endpoint VARCHAR, fetched_at TIMESTAMP, payload JSON"
STAMP_FORMAT = "%Y-%m-%dT%H%M%SZ"
FULL_SUFFIX = "-full"


class SavedFile(NamedTuple):
    fetched_at: datetime  # UTC, from the file name
    full: bool
    path: Path


def saved_file_name(fetched_at: datetime, full: bool) -> str:
    stamp = fetched_at.astimezone(UTC).strftime(STAMP_FORMAT)
    return f"{stamp}{FULL_SUFFIX if full else ''}.json"


def _parse_name(path: Path) -> SavedFile | None:
    stem = path.name.removesuffix(".json")
    full = stem.endswith(FULL_SUFFIX)
    try:
        fetched_at = datetime.strptime(stem.removesuffix(FULL_SUFFIX), STAMP_FORMAT)
    except ValueError:
        return None
    return SavedFile(fetched_at.replace(tzinfo=UTC), full, path)


def saved_files(kind_dir: Path) -> list[SavedFile]:
    """Saved files in one kind's folder, oldest first. Other files are skipped (with a count)."""
    parsed = [(p, _parse_name(p)) for p in kind_dir.glob("*.json")]
    unexpected = sum(1 for _, f in parsed if f is None)
    if unexpected:
        log.warning("skipped %d file(s) in %s/ with unexpected names", unexpected, kind_dir.name)
    return sorted((f for _, f in parsed if f is not None), key=lambda f: f.fetched_at)


def files_to_load(files: list[SavedFile]) -> list[SavedFile]:
    """The newest full fetch and every file after it (all files if there's no full fetch)."""
    full = [i for i, f in enumerate(files) if f.full]
    return files[full[-1] :] if full else files


def _utc_naive(iso: str) -> datetime:
    return datetime.fromisoformat(iso).astimezone(UTC).replace(tzinfo=None)


def _read(saved: SavedFile, kind: str, expected_endpoint: str) -> tuple[datetime, list]:
    rel = f"{kind}/{saved.path.name}"
    try:
        doc = json.loads(saved.path.read_text())
        fetched_at, endpoint, records = (
            _utc_naive(doc["fetched_at"]),
            doc["endpoint"],
            doc["records"],
        )
        if not isinstance(records, list):
            raise TypeError("records is not a list")
    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as err:
        # Name the file and the problem type only; never the content.
        raise UserInputError(
            f"{rel} is not a valid saved API response ({type(err).__name__})",
            hint="expected keys: endpoint, fetched_at, records",
        ) from err
    if endpoint != expected_endpoint:
        raise UserInputError(f"{rel} holds {endpoint} records, expected {expected_endpoint}")
    return fetched_at, records


def load_api_json(conn: duckdb.DuckDBPyConnection, api_dir: Path) -> dict[str, int]:
    """Rebuild each raw.api_* table from the saved files under api_dir.

    A missing folder gives an empty table, so dbt can still run. Returns rows per table.
    """
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    row_counts = {}
    for kind, api_file in API_FILES.items():
        all_files = saved_files(api_dir / kind)
        files = files_to_load(all_files)
        skipped = len(all_files) - len(files)
        if skipped:
            log.info("%s: skipped %d file(s) older than the latest full fetch", kind, skipped)
        rows = []
        for saved in files:
            fetched_at, records = _read(saved, kind, api_file.endpoint)
            source_file = f"{kind}/{saved.path.name}"
            rows += [(source_file, api_file.endpoint, fetched_at, json.dumps(r)) for r in records]
        conn.execute(f"CREATE OR REPLACE TABLE {api_file.table} ({COLUMNS})")
        if rows:
            conn.executemany(f"INSERT INTO {api_file.table} VALUES (?, ?, ?, ?)", rows)
        row_counts[api_file.table] = len(rows)
    return row_counts
