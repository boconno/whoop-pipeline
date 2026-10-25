"""Load WHOOP CSV export files into DuckDB `raw.export_*` tables.

The same loader handles the real export (data/raw/whoop_export/) and the synthetic
sample (sample_data/), because the sample is generated in the export's format.
Raw tables are kept exactly as received: original column names, every value as text.
Each run fully replaces them. Cleaning and type casting happen later in dbt.
"""

from pathlib import Path

import duckdb

from whoop_pipeline import config
from whoop_pipeline.errors import UserInputError

# File name -> expected columns, in export order (the WHOOP app's "Export data" CSVs).
EXPORT_FILES: dict[str, list[str]] = {
    "physiological_cycles.csv": [
        "Cycle start time",
        "Cycle end time",
        "Cycle timezone",
        "Recovery score %",
        "Resting heart rate (bpm)",
        "Heart rate variability (ms)",
        "Skin temp (celsius)",
        "Blood oxygen %",
        "Day Strain",
        "Energy burned (cal)",
        "Max HR (bpm)",
        "Average HR (bpm)",
        "Sleep onset",
        "Wake onset",
        "Sleep performance %",
        "Respiratory rate (rpm)",
        "Asleep duration (min)",
        "In bed duration (min)",
        "Light sleep duration (min)",
        "Deep (SWS) duration (min)",
        "REM duration (min)",
        "Awake duration (min)",
        "Sleep need (min)",
        "Sleep debt (min)",
        "Sleep efficiency %",
        "Sleep consistency %",
    ],
    "sleeps.csv": [
        "Cycle start time",
        "Cycle end time",
        "Cycle timezone",
        "Sleep onset",
        "Wake onset",
        "Sleep performance %",
        "Respiratory rate (rpm)",
        "Asleep duration (min)",
        "In bed duration (min)",
        "Light sleep duration (min)",
        "Deep (SWS) duration (min)",
        "REM duration (min)",
        "Awake duration (min)",
        "Sleep need (min)",
        "Sleep debt (min)",
        "Sleep efficiency %",
        "Sleep consistency %",
        "Nap",
    ],
    "workouts.csv": [
        "Cycle start time",
        "Cycle end time",
        "Cycle timezone",
        "Workout start time",
        "Workout end time",
        "Duration (min)",
        "Activity name",
        "Activity Strain",
        "Energy burned (cal)",
        "Max HR (bpm)",
        "Average HR (bpm)",
        "HR Zone 1 %",
        "HR Zone 2 %",
        "HR Zone 3 %",
        "HR Zone 4 %",
        "HR Zone 5 %",
        "GPS enabled",
    ],
}


# Table names used before Phase 2; dropped on load so stale copies don't linger.
LEGACY_TABLES = ["raw.physiological_cycles", "raw.sleeps", "raw.workouts"]


def table_name(file_name: str) -> str:
    """physiological_cycles.csv -> raw.export_physiological_cycles"""
    return f"raw.export_{Path(file_name).stem}"


def load_csv_export(conn: duckdb.DuckDBPyConnection, csv_dir: Path) -> dict[str, int]:
    """Replace the raw tables with the CSVs in csv_dir. Returns rows loaded per table."""
    unzip_hint = f"unzip all CSVs from your WHOOP export into {config.show_path(csv_dir)}/"
    if not csv_dir.is_dir():
        raise UserInputError(f"no folder at {config.show_path(csv_dir)}", hint=unzip_hint)
    missing = [name for name in EXPORT_FILES if not (csv_dir / name).exists()]
    if missing:
        raise UserInputError(f"missing export files: {missing}", hint=unzip_hint)

    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    row_counts = {}
    for file_name in EXPORT_FILES:
        table = table_name(file_name)
        conn.execute(
            f"CREATE OR REPLACE TABLE {table} AS "
            "SELECT * FROM read_csv(?, header = true, all_varchar = true)",
            [str(csv_dir / file_name)],
        )
        actual = {row[0] for row in conn.execute(f"DESCRIBE {table}").fetchall()}
        missing_cols = [col for col in EXPORT_FILES[file_name] if col not in actual]
        if missing_cols:
            # Column names only; never echo data values.
            raise UserInputError(
                f"{file_name} is missing expected columns: {missing_cols}",
                hint="the WHOOP export format may have changed; check the file's header row",
            )
        row_counts[table] = conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    for legacy in LEGACY_TABLES:
        conn.execute(f"DROP TABLE IF EXISTS {legacy}")
    return row_counts
