"""Assets for the saved API files and the raw tables, plus values-free error handling.

Asset metadata holds counts only. Errors are turned into a Dagster Failure whose text
is the same values-free message the CLI would print: Dagster would otherwise show the
full exception message and its causes, which can quote data (e.g. a database error).
"""

from collections.abc import Iterator
from contextlib import contextmanager

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    DagsterError,
    Failure,
    MaterializeResult,
    asset,
    multi_asset,
)

from whoop_pipeline.db import connect
from whoop_pipeline.errors import (
    EXIT_BUG,
    EXIT_CHECKS_FAILED,
    EXIT_USER_ERROR,
    PipelineError,
    WhoopAuthError,
    safe_location,
)
from whoop_pipeline.ingest.api_json import API_FILES, load_api_json, saved_files
from whoop_pipeline.ingest.csv_export import EXPORT_FILES, load_csv_export, table_name
from whoop_pipeline.orchestration.resources import WhoopData
from whoop_pipeline.whoop_api.client import WhoopClient, make_http_client
from whoop_pipeline.whoop_api.credentials import load_credentials
from whoop_pipeline.whoop_api.fetch import fetch_kind

# Failures a retry can't fix: failed dbt checks, and things you need to fix yourself.
NO_RETRY_EXIT_CODES = {EXIT_CHECKS_FAILED, EXIT_USER_ERROR}


@contextmanager
def safe_errors() -> Iterator[None]:
    """Re-raise any error as a Failure with a values-free message and no chained causes."""
    try:
        yield
    except DagsterError:
        raise  # Dagster's own errors name assets and steps, never data
    except PipelineError as err:
        hint = f" (hint: {err.hint})" if err.hint else ""
        # Identifiers only: the status file for pipeline-monitor reads these back.
        metadata = {"exit_code": err.exit_code, "error_type": type(err).__name__}
        if isinstance(err, WhoopAuthError):
            metadata["auth_error_code"] = err.auth_code  # e.g. invalid_grant, never the token
        raise Failure(
            err.message + hint,
            metadata=metadata,
            allow_retries=err.exit_code not in NO_RETRY_EXIT_CODES,
        ) from None
    except Exception as err:
        raise Failure(
            f"unexpected {type(err).__name__} at {safe_location(err)}: a bug in whoop-pipeline, "
            "not a problem with your data. Run the same step with the CLI and --debug for details.",
            metadata={"exit_code": EXIT_BUG, "error_type": type(err).__name__},
        ) from None


def raw_key(table: str) -> AssetKey:
    """raw.api_cycles -> api/api_cycles: the key dagster-dbt gives the matching dbt source."""
    name = table.split(".", 1)[1]
    return AssetKey([name.split("_", 1)[0], name])


EXPORT_CSV = AssetSpec(
    "export_csv_files",
    group_name="sources",
    description="The WHOOP app's CSV export. For real data, unzip it into data/raw/whoop_export/.",
)


def _api_files_asset(kind: str):
    @asset(
        key=["api_files", kind],
        group_name="sources",
        description=f"Saved {kind} responses from the WHOOP API ({API_FILES[kind].endpoint}).",
    )
    def _fetch(context: AssetExecutionContext, whoop: WhoopData) -> MaterializeResult:
        with safe_errors():
            if whoop.checked_source() == "sample":
                files = saved_files(whoop.api_dir() / kind)
                context.log.info("sample data: using the committed %s files", kind)
                return MaterializeResult(metadata={"fetched": False, "files": len(files)})
            with make_http_client() as http:
                result = fetch_kind(WhoopClient(load_credentials(), http), whoop.api_dir(), kind)
            return MaterializeResult(
                metadata={
                    "fetched": True,
                    "pages": result.pages,
                    "records": result.records,
                    "full_history": result.full,
                }
            )

    return _fetch


API_FILE_ASSETS = [_api_files_asset(kind) for kind in API_FILES]


@multi_asset(
    specs=[
        AssetSpec(raw_key(table_name(f)), deps=[EXPORT_CSV], group_name="raw") for f in EXPORT_FILES
    ],
    description="Loads the CSV export into raw.export_* (all three are rebuilt together).",
)
def raw_export_tables(whoop: WhoopData) -> Iterator[MaterializeResult]:
    with safe_errors():
        with connect(whoop.database()) as conn:
            counts = load_csv_export(conn, whoop.csv_dir())
        for table, rows in counts.items():
            yield MaterializeResult(asset_key=raw_key(table), metadata={"rows": rows})


@multi_asset(
    specs=[
        AssetSpec(raw_key(f.table), deps=[["api_files", kind]], group_name="raw")
        for kind, f in API_FILES.items()
    ],
    description="Loads every saved API file into raw.api_* (all four are rebuilt together).",
)
def raw_api_tables(whoop: WhoopData) -> Iterator[MaterializeResult]:
    with safe_errors():
        with connect(whoop.database()) as conn:
            counts = load_api_json(conn, whoop.api_dir())
        for table, rows in counts.items():
            yield MaterializeResult(asset_key=raw_key(table), metadata={"rows": rows})
