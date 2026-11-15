"""Project paths and the sample/real data switch.

The data source is chosen with the WHOOP_SOURCE environment variable ("sample" or "real").
Sample and real data use separate DuckDB files so they can never mix.
"""

import os
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"
DATA_DIR = PROJECT_ROOT / "data"  # git-ignored
DBT_DIR = PROJECT_ROOT / "transform"

SOURCES = ("sample", "real")
DEFAULT_SOURCE = "sample"

# Where the CSV export files for each source live.
CSV_DIRS = {
    "sample": SAMPLE_DATA_DIR,
    "real": DATA_DIR / "raw" / "whoop_export",  # unzip your WHOOP export here
}

# Where saved API responses for each source live (written by `whoop-pipeline fetch` for real data).
API_DIRS = {
    "sample": SAMPLE_DATA_DIR / "api",
    "real": DATA_DIR / "raw" / "api",
}

# One DuckDB file per source. Both live in data/, which is git-ignored.
DB_PATHS = {
    "sample": DATA_DIR / "sample.duckdb",
    "real": DATA_DIR / "whoop.duckdb",
}

# Throwaway sample database outside the repo, for development and CI.
TMP_SAMPLE_DB = Path(tempfile.gettempdir()) / "whoop-pipeline" / "sample.duckdb"

# Dagster's run history, event logs and captured output (see `whoop-pipeline ui`).
DAGSTER_HOME = DATA_DIR / "dagster"

# Overrides the database the dashboard and dbt read (set by `whoop-pipeline dbt`).
DB_PATH_ENV = "WHOOP_DUCKDB_PATH"


def current_source() -> str:
    """Return the data source selected by WHOOP_SOURCE, defaulting to sample data."""
    from whoop_pipeline.errors import UserInputError

    source = os.environ.get("WHOOP_SOURCE", DEFAULT_SOURCE)
    if source not in SOURCES:
        raise UserInputError(f"WHOOP_SOURCE must be one of {SOURCES}, got {source!r}")
    return source


def is_inside_data_dir(path: Path) -> bool:
    return path.resolve().is_relative_to(DATA_DIR.resolve())


def show_path(path: Path) -> str:
    """A path relative to the project when inside it, for shorter messages."""
    path = Path(path)
    resolved = path.resolve()
    if resolved.is_relative_to(PROJECT_ROOT):
        return str(resolved.relative_to(PROJECT_ROOT))
    return str(path)
