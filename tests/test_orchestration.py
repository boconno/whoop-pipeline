import time

import httpx
import pytest
from dagster import AssetKey, AssetSelection, materialize

from whoop_pipeline import cli, config
from whoop_pipeline.orchestration import assets, home
from whoop_pipeline.orchestration.assets import raw_export_tables
from whoop_pipeline.orchestration.dbt import whoop_dbt
from whoop_pipeline.orchestration.definitions import ALL_ASSETS, defs
from whoop_pipeline.orchestration.resources import WhoopData
from whoop_pipeline.whoop_api.tokens import Token, save_token


@pytest.fixture(scope="module")
def built_sample(tmp_path_factory):
    """Every asset materialized once on sample data, into a throwaway database."""
    db = tmp_path_factory.mktemp("dagster") / "sample.duckdb"
    result = materialize(ALL_ASSETS, resources={"whoop": WhoopData(db_path=str(db))})
    return db, result


def _keys(events) -> set[str]:
    return {e.asset_key.to_user_string() for e in events}


def test_definitions_load_with_lineage_from_fetch_to_marts():
    graph = defs.resolve_asset_graph()
    assert graph.get(AssetKey(["api", "api_cycles"])).parent_keys == {
        AssetKey(["api_files", "cycles"])
    }
    # The raw tables are the same assets as the dbt sources, so the graph connects.
    assert (
        AssetKey(["api", "api_cycles"])
        in graph.get(AssetKey(["staging", "stg_api__cycles"])).parent_keys
    )
    assert AssetKey(["marts", "fct_cycles"]) in graph.get_all_asset_keys()
    assert len(list(graph.asset_check_keys)) > 50  # the dbt tests


def test_materialize_everything_on_sample_data(built_sample):
    _, result = built_sample
    assert result.success
    materialized = _keys(result.get_asset_materialization_events())
    assert "marts/fct_cycles" in materialized and "api_files/cycles" in materialized
    assert "export_csv_files" not in materialized  # external: you supply the files
    rows = {
        e.asset_key.to_user_string(): e.materialization.metadata["rows"].value
        for e in result.get_asset_materialization_events()
        if "rows" in e.materialization.metadata
    }
    assert rows["api/api_cycles"] > 0 and rows["export/export_sleeps"] > 300
    checks = result.get_asset_check_evaluations()
    assert checks and all(c.passed for c in checks)


def test_materializing_one_model_runs_only_that_model(built_sample):
    db, _ = built_sample
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(AssetKey(["marts", "fct_cycles"])),
        resources={"whoop": WhoopData(db_path=str(db))},
    )
    assert _keys(result.get_asset_materialization_events()) == {"marts/fct_cycles"}
    checked = {c.asset_key.to_user_string() for c in result.get_asset_check_evaluations()}
    assert checked == {"marts/fct_cycles"}


def test_dbt_fails_with_a_hint_when_raw_tables_are_missing(tmp_path):
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(whoop_dbt),
        resources={"whoop": WhoopData(db_path=str(tmp_path / "empty.duckdb"))},
        raise_on_error=False,
    )
    assert not result.success
    [failure] = [e for e in result.all_events if e.is_step_failure]
    message = failure.step_failure_data.error.message
    assert "no database at" in message and "materialize the raw tables first" in message


def test_fetch_asset_on_real_source_saves_counts_only(tmp_path, monkeypatch):
    monkeypatch.setenv("WHOOP_CLIENT_ID", "id")
    monkeypatch.setenv("WHOOP_CLIENT_SECRET", "secret")
    monkeypatch.setenv("WHOOP_REDIRECT_URI", "http://localhost:8080/callback")
    monkeypatch.setitem(config.API_DIRS, "real", tmp_path / "api")
    save_token(Token("access", "refresh", time.time() + 3600, "offline"))

    def handler(request):
        return httpx.Response(200, json={"records": [{"id": 1}, {"id": 2}]})

    monkeypatch.setattr(
        assets, "make_http_client", lambda: httpx.Client(transport=httpx.MockTransport(handler))
    )
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(AssetKey(["api_files", "sleeps"])),
        resources={"whoop": WhoopData(source="real", db_path=str(tmp_path / "x.duckdb"))},
    )
    [event] = result.get_asset_materialization_events()
    metadata = {k: v.value for k, v in event.materialization.metadata.items()}
    assert metadata == {"fetched": True, "pages": 1, "records": 2, "full_history": True}
    assert len(list((tmp_path / "api" / "sleeps").glob("*-full.json"))) == 1


def test_unknown_source_is_a_values_free_failure(tmp_path):
    result = materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(raw_export_tables),
        resources={"whoop": WhoopData(source="bogus", db_path=str(tmp_path / "x.duckdb"))},
        raise_on_error=False,
    )
    [failure] = [e for e in result.all_events if e.is_step_failure]
    assert "source must be one of" in failure.step_failure_data.error.message
    assert "bogus" not in failure.step_failure_data.error.message


def test_dagster_home_turns_telemetry_off(tmp_path):
    dagster_home = home.prepare_dagster_home(tmp_path / "dagster")
    text = (dagster_home / "dagster.yaml").read_text()
    assert dagster_home.is_absolute()
    assert "telemetry:\n  enabled: false" in text
    assert "managed_python_loggers: [whoop_pipeline]" in text


def test_ui_command_starts_dagster_dev_with_a_local_home(tmp_path, monkeypatch):
    started = []
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path / "dh"))
    monkeypatch.setattr(cli.os, "execvp", lambda file, args: started.append(args))
    assert cli.run(cli.build_parser().parse_args(["ui"])) == 0
    assert started == [["dagster", "dev", "--module-name", home.DEFINITIONS_MODULE]]
    assert (tmp_path / "dh" / "dagster.yaml").exists()


def test_daily_schedule_runs_everything_and_starts_switched_off():
    from dagster import DefaultScheduleStatus

    schedule = defs.resolve_schedule_def("whoop_daily_schedule")
    assert schedule.cron_schedule == "0 9 * * *"
    assert schedule.execution_timezone == "America/New_York"
    assert schedule.default_status == DefaultScheduleStatus.STOPPED
    job = defs.resolve_job_def("whoop_daily")
    selected = {k.to_user_string() for k in job.asset_layer.selected_asset_keys}
    assert {"api_files/cycles", "export/export_sleeps", "marts/fct_cycles"} <= selected
    assert "export_csv_files" not in selected  # supplied by you, not built


@pytest.mark.parametrize(
    ("error", "attempts"),
    [("external", 2), ("user", 1)],  # outside-service failures are retried; your fixes aren't
)
def test_daily_job_retries_once_only_when_a_retry_can_help(tmp_path, monkeypatch, error, attempts):
    from dagster import Definitions, RetryPolicy, define_asset_job, in_process_executor

    from whoop_pipeline.errors import ExternalServiceError, UserInputError
    from whoop_pipeline.orchestration.schedule import daily_job

    calls = []

    def flaky(kind_dir):
        calls.append(kind_dir)
        raise (ExternalServiceError if error == "external" else UserInputError)("boom")

    monkeypatch.setattr(assets, "saved_files", flaky)
    policy = daily_job.op_retry_policy
    assert (policy.max_retries, policy.delay) == (1, 600)
    job = define_asset_job(
        "t",
        selection=AssetSelection.assets(AssetKey(["api_files", "cycles"])),
        op_retry_policy=RetryPolicy(max_retries=policy.max_retries),  # same, without the wait
    )
    test_defs = Definitions(
        assets=ALL_ASSETS,
        jobs=[job],
        resources={"whoop": WhoopData(db_path=str(tmp_path / "x.duckdb"))},
        executor=in_process_executor,
    )
    result = test_defs.resolve_job_def("t").execute_in_process(raise_on_error=False)
    assert not result.success
    assert len(calls) == attempts
