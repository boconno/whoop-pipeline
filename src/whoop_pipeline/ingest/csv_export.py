"""Load WHOOP CSV export files into DuckDB `raw` tables.

The same loader handles the real export (data/raw/whoop_export/) and the synthetic
sample (sample_data/), because the sample is generated in the export's format.
Raw tables keep the export's original column names; cleaning happens later in dbt.
"""

from pathlib import Path

import duckdb

# File name -> expected columns, in export order. Based on the WHOOP app's
# "Export data" CSVs; check against a real export (Phase 1b) and update if WHOOP changes it.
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


def table_name(file_name: str) -> str:
    """physiological_cycles.csv -> raw.physiological_cycles"""
    return f"raw.{Path(file_name).stem}"


def load_csv_export(conn: duckdb.DuckDBPyConnection, csv_dir: Path) -> dict[str, int]:
    """Replace the raw tables with the CSVs in csv_dir. Returns rows loaded per table."""
    missing = [name for name in EXPORT_FILES if not (csv_dir / name).exists()]
    if missing:
        raise FileNotFoundError(f"Missing {', '.join(missing)} in {csv_dir}")

    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    row_counts = {}
    for file_name in EXPORT_FILES:
        table = table_name(file_name)
        conn.execute(
            f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM read_csv(?, header = true)",
            [str(csv_dir / file_name)],
        )
        row_counts[table] = conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    return row_counts
