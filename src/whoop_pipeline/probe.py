"""Describe the saved API data without showing any values: `whoop-pipeline probe-api`.

Used to check the API staging models against real responses (Phase 4c). It prints:
1. Every JSON field path in each raw.api_* table, with its types and how many records
   have it / have it as null. Strings that contain digits (timestamps, offsets) are
   shown as a shape: digits -> 9, letters -> A, e.g. 9999-99-99A99:99:99.999A. UUIDs
   show as <uuid>, and a field with more than MAX_DISTINCT_SHAPES shapes lists none.
2. Counts per `score_state`, a WHOOP status code (e.g. SCORED), never a measurement.
3. A profile of each fct_cycles row that fails a range or not-null check: which source
   it came from and, per checked column, a category (null, zero, below, above, ok).
Field names that don't look like plain schema names are masked, as are unexpected
score_state values. Reads the database only; changes nothing.
"""

import json
import logging
import re
from collections import Counter, defaultdict
from pathlib import Path

import duckdb

from whoop_pipeline import config
from whoop_pipeline.db import connect
from whoop_pipeline.errors import UserInputError
from whoop_pipeline.ingest.api_json import API_FILES

log = logging.getLogger(__name__)

_SAFE_KEY = re.compile(r"[a-z][a-z0-9_]{0,40}")
_SAFE_STATE = re.compile(r"[A-Z_]{1,30}")
_UUID = re.compile(r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
MAX_SHAPES = 3
MAX_DISTINCT_SHAPES = 10  # more than this: likely ids or free text, so list no shapes

# fct_cycles checks to profile: column -> (min, max); None means "must not be null".
CYCLE_CHECKS: dict[str, tuple[float, float] | None] = {
    "cycle_date": None,
    "recovery_score_pct": (0, 100),
    "resting_hr_bpm": (25, 120),
    "hrv_ms": (1, 300),
    "day_strain": (0, 21),
    "max_hr_bpm": (30, 230),
    "avg_hr_bpm": (25, 200),
}


def shape(text: str) -> str:
    if _UUID.fullmatch(text):
        return "<uuid>"
    return re.sub(r"[A-Za-z]", "A", re.sub(r"[0-9]", "9", text))


def _type(value) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int | float):
        return "number"
    if isinstance(value, str):
        return "string"
    return "array" if isinstance(value, list) else "object"


class FieldStats:
    def __init__(self):
        self.present = 0
        self.nulls = 0
        self.types: Counter = Counter()
        self.shapes: Counter = Counter()
        self.text = 0  # strings without digits: no shape shown


def _walk(value, path: str, seen: dict[str, set], stats: dict[str, FieldStats]) -> None:
    field = stats[path]
    kinds = seen.setdefault(path, set())
    kind = _type(value)
    kinds.add(kind)
    field.types[kind] += 1
    if kind == "string":
        if any(ch.isdigit() for ch in value):
            field.shapes[shape(value)] += 1
        else:
            field.text += 1
    elif kind == "object":
        for key, child in value.items():
            name = key if _SAFE_KEY.fullmatch(key) else "<key>"
            _walk(child, f"{path}.{name}", seen, stats)
    elif kind == "array":
        for item in value:
            _walk(item, f"{path}[]", seen, stats)


def field_stats(payloads) -> tuple[int, dict[str, FieldStats]]:
    """Per field path: records that have it, records where it's null, types and shapes."""
    stats: dict[str, FieldStats] = defaultdict(FieldStats)
    records = 0
    for payload in payloads:
        records += 1
        seen: dict[str, set] = {}
        _walk(json.loads(payload), "$", seen, stats)
        for path, kinds in seen.items():
            stats[path].present += 1
            stats[path].nulls += kinds == {"null"}
    return records, stats


def _describe(field: FieldStats) -> str:
    types = "/".join(sorted(field.types))
    parts = [f"{types:<14}"]
    if len(field.shapes) > MAX_DISTINCT_SHAPES:
        parts.append(f"varied ({len(field.shapes)} shapes, not shown)")
    elif field.shapes:
        top = field.shapes.most_common(MAX_SHAPES)
        shown = ", ".join(f"{s} x{n}" for s, n in top)
        more = len(field.shapes) - len(top)
        parts.append(shown + (f" (+{more} other shapes)" if more else ""))
    if field.text:
        parts.append(f"text x{field.text}")
    return "  ".join(parts)


def _tables(conn: duckdb.DuckDBPyConnection) -> set[str]:
    rows = conn.execute("SELECT table_schema, table_name FROM information_schema.tables")
    return {f"{schema}.{name}" for schema, name in rows.fetchall()}


def probe_fields(conn: duckdb.DuckDBPyConnection, tables: set[str]) -> None:
    for kind, api_file in API_FILES.items():
        if api_file.table not in tables:
            log.info("%s: table missing (run load first)", api_file.table)
            continue
        cursor = conn.execute(f"SELECT payload FROM {api_file.table}")
        records, stats = field_stats(row[0] for row in iter(cursor.fetchone, None))
        log.info("")
        log.info("== %s (%s): %d records", api_file.table, kind, records)
        log.info("   %-46s %7s %6s  types / shapes", "path", "present", "null")
        for path in sorted(stats):
            field = stats[path]
            log.info("   %-46s %7d %6d  %s", path, field.present, field.nulls, _describe(field))


def probe_score_states(conn: duckdb.DuckDBPyConnection, tables: set[str]) -> None:
    log.info("")
    log.info("== score_state counts")
    for api_file in API_FILES.values():
        if api_file.table not in tables:
            continue
        rows = conn.execute(
            f"SELECT payload->>'score_state', count(*) FROM {api_file.table} GROUP BY ALL"
        ).fetchall()
        counts: Counter = Counter()
        for state, n in rows:
            label = "<missing>" if state is None else state
            counts[
                label if label == "<missing>" or _SAFE_STATE.fullmatch(label) else "<other>"
            ] += n
        shown = ", ".join(f"{state}={n}" for state, n in sorted(counts.items()))
        log.info("   %-22s %s", api_file.table, shown or "(no records)")


def _category(value, bounds: tuple[float, float] | None) -> str:
    if value is None:
        return "null"
    if bounds is None:
        return "ok"
    low, high = bounds
    if value == 0:
        return "zero" if low > 0 else "ok"
    return "below" if value < low else "above" if value > high else "ok"


def _fails(category: str, bounds: tuple[float, float] | None) -> bool:
    """Same rule as the dbt tests: range checks allow nulls, not-null checks don't."""
    return category in ("zero", "below", "above") or (category == "null" and bounds is None)


def probe_failing_cycles(conn: duckdb.DuckDBPyConnection, tables: set[str]) -> None:
    log.info("")
    log.info("== fct_cycles rows failing a check")
    if "marts.fct_cycles" not in tables:
        log.info("   marts.fct_cycles not built (run dbt build first)")
        return
    columns = ", ".join(f"f.{c}" for c in CYCLE_CHECKS)
    has_api = "raw.api_cycles" in tables
    score_state = (
        """(SELECT any_value(a.payload->>'score_state') FROM raw.api_cycles a
            WHERE date_trunc('minute', try_cast(regexp_replace(a.payload->>'start', 'Z$', '')
                  AS timestamp)) = f.cycle_start_at_utc)"""
        if has_api
        else "NULL"
    )
    rows = conn.execute(
        f"""
        SELECT f.source, f.is_in_progress, f.tz_offset IS NULL, f.tz_offset_is_inferred,
               f.sleep_start_at_utc IS NOT NULL, f.cycle_start_at_utc = max(f.cycle_start_at_utc)
               OVER (), {score_state}, {columns}
        FROM marts.fct_cycles f
        ORDER BY f.cycle_start_at_utc
        """
    ).fetchall()
    failing = []
    for row in rows:
        categories = {
            col: _category(value, bounds)
            for (col, bounds), value in zip(CYCLE_CHECKS.items(), row[7:], strict=True)
        }
        if any(_fails(c, CYCLE_CHECKS[col]) for col, c in categories.items()):
            failing.append((row[:7], categories))
    log.info("   %d of %d rows", len(failing), len(rows))
    for n, (info, categories) in enumerate(failing, 1):
        source, in_progress, tz_missing, tz_inferred, has_sleep, is_latest, state = info
        state = state if state is None or _SAFE_STATE.fullmatch(state) else "<other>"
        log.info(
            "   row %d: source=%s score_state=%s in_progress=%s latest=%s main_sleep=%s "
            "tz_offset_missing=%s tz_offset_inferred=%s",
            n, source, state or "<none>", in_progress, is_latest, has_sleep, tz_missing,
            tz_inferred,
        )  # fmt: skip
        log.info("          %s", " ".join(f"{col}={c}" for col, c in categories.items()))


def probe_api(db_path: Path) -> None:
    if not db_path.exists():
        raise UserInputError(f"no database at {config.show_path(db_path)}")
    with connect(db_path, read_only=True) as conn:
        tables = _tables(conn)
        log.info(
            "probe of %s (field names, types, shapes and counts only)", config.show_path(db_path)
        )
        probe_fields(conn, tables)
        probe_score_states(conn, tables)
        probe_failing_cycles(conn, tables)
