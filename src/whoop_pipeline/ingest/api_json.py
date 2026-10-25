"""Load saved WHOOP API responses into DuckDB `raw.api_*` tables.

Each raw table keeps one row per API record, exactly as received: the JSON payload plus
the endpoint it came from and when it was fetched. Parsing happens later in dbt.

Saved-response file format (one file per endpoint):
    {"endpoint": "/v2/cycle", "fetched_at": "<ISO-8601 UTC>", "records": [{...}, ...]}

Until Phase 4 the only API data is the synthetic PLACEHOLDER fixture in
sample_data/api_placeholder/. If no files exist (e.g. real data before Phase 4), empty
tables are created so dbt can still run.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

import duckdb

from whoop_pipeline.errors import UserInputError


class ApiFile(NamedTuple):
    table: str
    endpoint: str


# PLACEHOLDER endpoint paths; verify against the WHOOP v2 docs in Phase 4.
API_FILES: dict[str, ApiFile] = {
    "cycles.json": ApiFile("raw.api_cycles", "/v2/cycle"),
    "recoveries.json": ApiFile("raw.api_recoveries", "/v2/recovery"),
    "sleeps.json": ApiFile("raw.api_sleeps", "/v2/activity/sleep"),
    "workouts.json": ApiFile("raw.api_workouts", "/v2/activity/workout"),
}

COLUMNS = "endpoint VARCHAR, fetched_at TIMESTAMP, payload JSON"


def _utc_naive(iso: str) -> datetime:
    return datetime.fromisoformat(iso).astimezone(UTC).replace(tzinfo=None)


def load_api_json(conn: duckdb.DuckDBPyConnection, api_dir: Path) -> dict[str, int]:
    """Replace each raw.api_* table from api_dir, or create it empty if its file is absent.

    Returns rows per table.
    """
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    row_counts = {}
    for file_name, api_file in API_FILES.items():
        path = api_dir / file_name
        if path.exists():
            try:
                doc = json.loads(path.read_text())
                fetched_at = _utc_naive(doc["fetched_at"])
                endpoint, records = doc["endpoint"], doc["records"]
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as err:
                # Name the file and the problem type only; never the content.
                raise UserInputError(
                    f"{file_name} is not a valid saved API response ({type(err).__name__})",
                    hint="expected keys: endpoint, fetched_at, records",
                ) from err
            conn.execute(f"CREATE OR REPLACE TABLE {api_file.table} ({COLUMNS})")
            conn.executemany(
                f"INSERT INTO {api_file.table} VALUES (?, ?, ?)",
                [(endpoint, fetched_at, json.dumps(r)) for r in records],
            )
        else:
            conn.execute(f"CREATE TABLE IF NOT EXISTS {api_file.table} ({COLUMNS})")
        row_counts[api_file.table] = conn.execute(
            f"SELECT count(*) FROM {api_file.table}"
        ).fetchone()[0]
    return row_counts
