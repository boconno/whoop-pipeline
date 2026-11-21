"""Command-line entry point: `uv run whoop-pipeline <command>`.

Every command runs through `run()`, the single place where errors are caught, logged
without data values, and turned into an exit code (see errors.py).
"""

import argparse
import logging
import os
import shutil
import sys
import time
import webbrowser
from pathlib import Path

from whoop_pipeline import config, dbt_runner
from whoop_pipeline.db import connect
from whoop_pipeline.errors import (
    EXIT_BUG,
    EXIT_INTERRUPTED,
    EXIT_OK,
    PipelineError,
    UserInputError,
    safe_location,
    safe_traceback,
)
from whoop_pipeline.ingest.api_json import load_api_json
from whoop_pipeline.ingest.csv_export import load_csv_export
from whoop_pipeline.logs import FILE_ONLY_LOGGER_NAME, log_file, setup_logging
from whoop_pipeline.orchestration import home
from whoop_pipeline.probe import probe_api
from whoop_pipeline.synthetic.generate import generate
from whoop_pipeline.whoop_api import oauth
from whoop_pipeline.whoop_api.client import WhoopClient, make_http_client
from whoop_pipeline.whoop_api.credentials import load_credentials
from whoop_pipeline.whoop_api.fetch import fetch_all
from whoop_pipeline.whoop_api.tokens import delete_token, load_token, save_token, token_file

log = logging.getLogger("whoop_pipeline.cli")


def _source(args: argparse.Namespace) -> str:
    return args.source or config.current_source()


def _load_into(db_path: Path, source: str) -> None:
    with connect(db_path) as conn:
        counts = load_csv_export(conn, config.CSV_DIRS[source])
        counts |= load_api_json(conn, config.API_DIRS[source])
    for table, rows in counts.items():
        log.info("loaded %4d rows into %s", rows, table)
    log.info("database: %s", config.show_path(db_path))


def _generate_sample(args: argparse.Namespace) -> None:
    counts = generate(config.SAMPLE_DATA_DIR, days=args.days, seed=args.seed)
    for file_name, rows in counts.items():
        log.info("wrote %4d records to sample_data/%s", rows, file_name)


def _load(args: argparse.Namespace) -> None:
    source = _source(args)
    _load_into(config.DB_PATHS[source], source)


def _build_sample_db(args: argparse.Namespace) -> None:
    db_path = Path(args.db)
    if config.is_inside_data_dir(db_path):
        raise UserInputError(
            "refusing to put the throwaway sample database inside data/",
            hint="choose a path outside data/, or leave out --db",
        )
    _load_into(db_path, "sample")


def _target_db(args: argparse.Namespace) -> tuple[Path, str]:
    """The database a dbt/report command points at, and the command that builds it."""
    if args.tmp_sample:
        return config.TMP_SAMPLE_DB, "run `uv run whoop-pipeline build-sample-db` first"
    if args.db:
        return Path(args.db), "load data into that database first"
    source = _source(args)
    return config.DB_PATHS[source], f"run `uv run whoop-pipeline load --source {source}` first"


def _dbt(args: argparse.Namespace) -> None:
    db_path, load_hint = _target_db(args)
    dbt_runner.run_dbt(db_path, args.dbt_args, verbose=args.verbose, load_hint=load_hint)


def _report(args: argparse.Namespace) -> None:
    db_path, _ = _target_db(args)
    dbt_runner.report(db_path)


def _probe_api(args: argparse.Namespace) -> None:
    db_path, _ = _target_db(args)
    probe_api(db_path)


def _auth_login(args: argparse.Namespace) -> None:
    creds = load_credentials()
    state = oauth.new_state()
    url = oauth.authorize_url(creds, state)
    if args.no_browser or not webbrowser.open(url):
        # Printed, not logged: the address includes your client ID. Don't share it.
        print(f"Open this address in your browser to log in to WHOOP:\n{url}")
    log.info("waiting up to 5 minutes for the WHOOP login to finish")
    code = oauth.wait_for_callback(creds.redirect_uri, state, oauth.LOGIN_TIMEOUT_S)
    with make_http_client() as http:
        token = oauth.exchange_code(http, creds, code)
    save_token(token)
    where = "the token file ($WHOOP_TOKEN_FILE)" if token_file() else "the macOS Keychain"
    log.info("logged in; token saved to %s", where)
    _log_token_status()


def _log_token_status() -> None:
    token = load_token()
    if token is None:
        raise UserInputError("not logged in to WHOOP", hint=oauth.LOGIN_HINT)
    minutes = int(token.seconds_left() // 60)
    log.info("granted scopes: %s", " ".join(token.scopes) or "(none reported)")
    log.info(
        "access token: %s",
        f"valid for {minutes} more minutes" if minutes > 0 else "expired (refreshes on next use)",
    )
    log.info("refresh token: %s", "yes" if token.refresh_token else "no")
    missing = sorted(set(oauth.SCOPES) - set(token.scopes))
    if missing:
        log.warning("scopes not granted: %s", " ".join(missing))
    if not token.refresh_token:
        log.warning(
            "without a refresh token you'll need to log in again when the access token expires; "
            "check that the 'offline' scope is enabled for your app"
        )


def _auth_status(args: argparse.Namespace) -> None:
    _log_token_status()


def _auth_check(args: argparse.Namespace) -> None:
    with make_http_client() as http:
        body = WhoopClient(load_credentials(), http).get_json("/v2/cycle", {"limit": 1})
    records = body.get("records") if isinstance(body, dict) else None
    if not isinstance(records, list):
        raise UserInputError("the WHOOP API answered, but not with a list of records")
    log.info("WHOOP API reachable: /v2/cycle returned %d record(s)", len(records))


def _auth_logout(args: argparse.Namespace) -> None:
    if args.revoke:
        with make_http_client() as http:
            WhoopClient(load_credentials(), http).revoke_access()
        log.info("revoked this app's access to your WHOOP account")
    removed = delete_token()
    log.info("removed the saved token" if removed else "no saved token to remove")


def _fetch(args: argparse.Namespace) -> None:
    api_dir = config.API_DIRS["real"]
    with make_http_client() as http:
        fetch_all(WhoopClient(load_credentials(), http), api_dir, full=args.full)
    log.info("saved to %s", config.show_path(api_dir))
    log.info("next: run `load` to load the saved files into the database")


def _ui(args: argparse.Namespace) -> None:
    command = home.dagster_dev_command()
    if shutil.which(command[0]) is None:
        raise UserInputError("dagster isn't installed", hint="run `uv sync`")
    dagster_home = home.prepare_dagster_home(home.dagster_home())
    os.environ["DAGSTER_HOME"] = str(dagster_home)
    log.info("Dagster's history and logs: %s (local only)", config.show_path(dagster_home))
    log.info("starting the Dagster UI at http://localhost:3000 (Ctrl+C to stop)")
    os.execvp(command[0], command)  # hands this process over to Dagster


def _add_db_options(parser: argparse.ArgumentParser) -> None:
    target = parser.add_mutually_exclusive_group()
    target.add_argument(
        "--source", choices=config.SOURCES, help="sample or real (default: $WHOOP_SOURCE or sample)"
    )
    target.add_argument("--db", help="path to any DuckDB file")
    target.add_argument(
        "--tmp-sample", action="store_true", help="the database made by build-sample-db"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="whoop-pipeline")
    parser.add_argument(
        "--debug",
        action="store_true",
        help="also write full error details to the local log file (may contain data values)",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    gen = commands.add_parser("generate-sample", help="regenerate the synthetic sample data")
    gen.add_argument("--days", type=int, default=365)
    gen.add_argument("--seed", type=int, default=42)
    gen.set_defaults(func=_generate_sample)

    load = commands.add_parser("load", help="load CSV export + saved API data into DuckDB")
    load.add_argument(
        "--source", choices=config.SOURCES, help="sample or real (default: $WHOOP_SOURCE or sample)"
    )
    load.set_defaults(func=_load)

    sample_db = commands.add_parser(
        "build-sample-db", help="load sample_data/ into a throwaway database outside data/"
    )
    sample_db.add_argument("--db", default=str(config.TMP_SAMPLE_DB), help="default: %(default)s")
    sample_db.set_defaults(func=_build_sample_db)

    dbt = commands.add_parser("dbt", help="run a dbt command and print a paste-safe summary")
    _add_db_options(dbt)
    dbt.add_argument(
        "--verbose",
        action="store_true",
        help="show dbt's own output instead of the summary (not paste-safe)",
    )
    dbt.add_argument("dbt_args", nargs=argparse.REMAINDER, help="e.g. build, test, run")
    dbt.set_defaults(func=_dbt)

    rep = commands.add_parser("report", help="re-print the summary of the last dbt run")
    _add_db_options(rep)
    rep.set_defaults(func=_report)

    probe = commands.add_parser(
        "probe-api", help="describe the saved API data: field names, types and counts only"
    )
    _add_db_options(probe)
    probe.set_defaults(func=_probe_api)

    auth = commands.add_parser(
        "auth", help="log in to the WHOOP API (tokens go in the Keychain or $WHOOP_TOKEN_FILE)"
    )
    auth_commands = auth.add_subparsers(dest="auth_command", required=True)
    login = auth_commands.add_parser("login", help="log in through your browser")
    login.add_argument(
        "--no-browser",
        action="store_true",
        help="print the login address instead of opening a browser (e.g. over SSH)",
    )
    login.set_defaults(func=_auth_login)
    status = auth_commands.add_parser("status", help="show login state (never token values)")
    status.set_defaults(func=_auth_status)
    check = auth_commands.add_parser("check", help="fetch one cycle to prove the API works")
    check.set_defaults(func=_auth_check)
    logout = auth_commands.add_parser("logout", help="delete the saved token")
    logout.add_argument(
        "--revoke", action="store_true", help="also remove this app's access at WHOOP"
    )
    logout.set_defaults(func=_auth_logout)

    fetch = commands.add_parser(
        "fetch", help="download your WHOOP records into data/raw/api/ (real data only)"
    )
    fetch.add_argument(
        "--full", action="store_true", help="re-download the whole history, not just recent days"
    )
    fetch.set_defaults(func=_fetch)

    ui = commands.add_parser("ui", help="start Dagster's web UI to run and watch the pipeline")
    ui.set_defaults(func=_ui)
    return parser


def run(args: argparse.Namespace) -> int:
    """Run one command; never let an exception (or its message) reach the console."""
    started = time.monotonic()
    log.debug("start: %s", args.command)
    try:
        args.func(args)
        code = EXIT_OK
    except PipelineError as err:
        log.error(err.message)
        if err.hint:
            log.info("hint: %s", err.hint)
        code = err.exit_code
    except KeyboardInterrupt:
        log.error("interrupted")
        code = EXIT_INTERRUPTED
    except Exception as err:
        log.error("unexpected %s at %s", type(err).__name__, safe_location(err))
        log.info(
            "hint: this is a bug in whoop-pipeline, not a problem with your data. "
            "Re-run with --debug to write full details to %s (local only; may contain "
            "data values, so don't share it)",
            config.show_path(log_file()),
        )
        log.debug("traceback (messages removed):\n  %s", "\n  ".join(safe_traceback(err)))
        if args.debug:
            logging.getLogger(FILE_ONLY_LOGGER_NAME).error("full error", exc_info=err)
        code = EXIT_BUG
    log.debug("end: %s exit=%d in %.1fs", args.command, code, time.monotonic() - started)
    return code


def main() -> None:
    args = build_parser().parse_args()
    setup_logging()
    sys.exit(run(args))
