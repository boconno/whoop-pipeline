"""Dagster's home folder: run history, event logs and captured output.

It lives in data/dagster/ (git-ignored), because a run's captured output is local-only.
`whoop-pipeline ui` writes dagster.yaml there on every start, so these settings always apply:
- telemetry off
- this package's log messages (values-free, like the CLI's) appear in each run's event log
"""

import os
from pathlib import Path

from whoop_pipeline import config

DEFINITIONS_MODULE = "whoop_pipeline.orchestration.definitions"

DAGSTER_YAML = """\
# Written by `whoop-pipeline ui` (or the Pi services) on every start; edits are overwritten.
telemetry:
  enabled: false
python_logs:
  managed_python_loggers: [whoop_pipeline]
  python_log_level: INFO
"""


def dagster_home() -> Path:
    return Path(os.environ.get("DAGSTER_HOME") or config.DAGSTER_HOME)


def prepare_dagster_home(home: Path) -> Path:
    home = home.resolve()  # Dagster requires an absolute path
    home.mkdir(parents=True, exist_ok=True)
    (home / "dagster.yaml").write_text(DAGSTER_YAML)
    return home


def dagster_dev_command() -> list[str]:
    return ["dagster", "dev", "--module-name", DEFINITIONS_MODULE]


if __name__ == "__main__":  # used by the Raspberry Pi services before Dagster starts
    prepare_dagster_home(dagster_home())
