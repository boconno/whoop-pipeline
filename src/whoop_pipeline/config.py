"""Project paths and the sample/real data switch.

The data source is chosen with the WHOOP_SOURCE environment variable ("sample" or "real").
Sample and real data use separate DuckDB files so they can never mix.
"""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"
DATA_DIR = PROJECT_ROOT / "data"  # git-ignored

SOURCES = ("sample", "real")
DEFAULT_SOURCE = "sample"

# Where the CSV files for each source live.
CSV_DIRS = {
    "sample": SAMPLE_DATA_DIR,
    "real": DATA_DIR / "raw" / "whoop_export",  # unzip your WHOOP export here
}

# One DuckDB file per source. Both live in data/, which is git-ignored.
DB_PATHS = {
    "sample": DATA_DIR / "sample.duckdb",
    "real": DATA_DIR / "whoop.duckdb",
}


def current_source() -> str:
    """Return the data source selected by WHOOP_SOURCE, defaulting to sample data."""
    source = os.environ.get("WHOOP_SOURCE", DEFAULT_SOURCE)
    if source not in SOURCES:
        raise ValueError(f"WHOOP_SOURCE must be one of {SOURCES}, got {source!r}")
    return source
