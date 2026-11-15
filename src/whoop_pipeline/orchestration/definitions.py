"""Everything Dagster loads: `dagster dev --module-name whoop_pipeline.orchestration.definitions`.

Steps run one at a time in a single process (in_process_executor): they share one
DuckDB file, which allows only one writer, and the fetches share the WHOOP rate limit.
"""

from dagster import Definitions, in_process_executor

from whoop_pipeline import config
from whoop_pipeline.orchestration.assets import (
    API_FILE_ASSETS,
    EXPORT_CSV,
    raw_api_tables,
    raw_export_tables,
)
from whoop_pipeline.orchestration.dbt import whoop_dbt
from whoop_pipeline.orchestration.resources import WhoopData

ALL_ASSETS = [EXPORT_CSV, *API_FILE_ASSETS, raw_export_tables, raw_api_tables, whoop_dbt]

defs = Definitions(
    assets=ALL_ASSETS,
    resources={"whoop": WhoopData(source=config.current_source())},
    executor=in_process_executor,
)
