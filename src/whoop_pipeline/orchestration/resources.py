"""The one setting every asset shares: which data to use."""

from pathlib import Path

from dagster import ConfigurableResource
from pydantic import Field

from whoop_pipeline import config
from whoop_pipeline.errors import UserInputError


class WhoopData(ConfigurableResource):
    """Sample or real data. Change `source` in the launchpad's `resources:` section."""

    source: str = Field(
        default=config.DEFAULT_SOURCE,
        description="sample (synthetic, the default) or real (your WHOOP data in data/)",
    )
    db_path: str | None = Field(
        default=None, description="any DuckDB file; leave empty for data/<source>.duckdb"
    )

    def checked_source(self) -> str:
        if self.source not in config.SOURCES:
            raise UserInputError(f"source must be one of {config.SOURCES}")
        return self.source

    def database(self) -> Path:
        return Path(self.db_path) if self.db_path else config.DB_PATHS[self.checked_source()]

    def csv_dir(self) -> Path:
        return config.CSV_DIRS[self.checked_source()]

    def api_dir(self) -> Path:
        return config.API_DIRS[self.checked_source()]
