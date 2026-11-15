"""Download WHOOP records into dated JSON files (the layout is described in api_json.py).

- First run, or `--full`: the whole history, saved as a "-full" file.
- Later runs: records that start after the previous fetch minus LOOKBACK. WHOOP can
  re-score recent sleeps and recoveries after the fact, so recent days are fetched again.
  The previous fetch time comes from the newest saved file name; there's no other state.
- Each kind is written only after all its pages arrived, to a temporary name that is then
  renamed, so a failure never leaves a partial or half-written file. Kinds already saved
  in a failed run are kept.
Logs only kinds, page counts and record counts.
"""

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

from whoop_pipeline.errors import ExternalServiceError
from whoop_pipeline.ingest.api_json import API_FILES, saved_file_name, saved_files
from whoop_pipeline.whoop_api.client import WhoopClient

LOOKBACK = timedelta(days=7)
PAGE_LIMIT = 25  # the most WHOOP returns per page
MAX_PAGES = 10_000  # safety stop: far more than years of history needs
TEMP_SUFFIX = ".tmp"

log = logging.getLogger(__name__)


class FetchResult(NamedTuple):
    pages: int
    records: int
    full: bool
    path: Path


def _api_time(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def fetch_pages(client: WhoopClient, endpoint: str, start: datetime | None) -> tuple[list, int]:
    """All records from one endpoint (newest first, as WHOOP sends them) and the page count."""
    records, pages, next_token, seen = [], 0, None, set()
    while True:
        params = {"limit": PAGE_LIMIT}
        if start is not None:
            params["start"] = _api_time(start)
        if next_token:
            params["nextToken"] = next_token
        body = client.get_json(endpoint, params)
        pages += 1
        page = body.get("records") if isinstance(body, dict) else None
        next_token = body.get("next_token") if isinstance(body, dict) else None
        if not isinstance(page, list) or not isinstance(next_token, str | None):
            raise ExternalServiceError(f"unexpected response shape from {endpoint}")
        records += page
        if not next_token:
            return records, pages
        if next_token in seen or pages >= MAX_PAGES:
            raise ExternalServiceError(f"{endpoint} kept returning more pages; stopped at {pages}")
        seen.add(next_token)


def write_atomic(path: Path, doc: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + TEMP_SUFFIX)
    temp.write_text(json.dumps(doc) + "\n")
    os.replace(temp, path)


def fetch_kind(
    client: WhoopClient, api_dir: Path, kind: str, full: bool = False, now: datetime | None = None
) -> FetchResult:
    """Fetch one kind from API_FILES into api_dir/<kind>/."""
    now = now or datetime.now(UTC)
    api_file = API_FILES[kind]
    kind_dir = api_dir / kind
    for leftover in kind_dir.glob(f"*{TEMP_SUFFIX}"):  # from an interrupted earlier run
        leftover.unlink()
    previous = None if full else saved_files(kind_dir)
    start = previous[-1].fetched_at - LOOKBACK if previous else None
    records, pages = fetch_pages(client, api_file.endpoint, start)
    path = kind_dir / saved_file_name(now, full=start is None)
    doc = {"endpoint": api_file.endpoint, "fetched_at": _api_time(now), "records": records}
    write_atomic(path, doc)
    span = "full history" if start is None else f"since {LOOKBACK.days} days before last fetch"
    log.info("%-10s %3d page(s), %5d record(s)  (%s)", kind, pages, len(records), span)
    return FetchResult(pages, len(records), start is None, path)


def fetch_all(
    client: WhoopClient, api_dir: Path, full: bool = False, now: datetime | None = None
) -> dict[str, FetchResult]:
    """Fetch every kind in API_FILES into api_dir/<kind>/. Returns a result per kind."""
    now = now or datetime.now(UTC)
    return {kind: fetch_kind(client, api_dir, kind, full, now) for kind in API_FILES}
