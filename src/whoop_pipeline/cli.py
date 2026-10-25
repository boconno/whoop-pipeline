"""Command-line entry point: `uv run whoop-pipeline <command>`.

Every command runs through `run()`, the single place where errors are caught, logged
without data values, and turned into an exit code (see errors.py).
"""

import argparse
import logging
import sys
import time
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
from whoop_pipeline.synthetic.generate import generate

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
