"""Command-line entry point: `uv run whoop-pipeline <command>`."""

import argparse
import os
import sys
from pathlib import Path

from whoop_pipeline import config
from whoop_pipeline.db import connect
from whoop_pipeline.ingest.api_json import load_api_json
from whoop_pipeline.ingest.csv_export import load_csv_export
from whoop_pipeline.synthetic.generate import generate


def _show(path: Path) -> str:
    return (
        str(path.relative_to(config.PROJECT_ROOT))
        if path.is_relative_to(config.PROJECT_ROOT)
        else str(path)
    )


def _load_into(db_path: Path, source: str) -> None:
    with connect(db_path) as conn:
        counts = load_csv_export(conn, config.CSV_DIRS[source])
        counts |= load_api_json(conn, config.API_DIRS[source])
    for table, rows in counts.items():
        print(f"loaded {rows:>4} rows into {table}")
    print(f"database: {_show(db_path)}")


def _generate_sample(args: argparse.Namespace) -> None:
    counts = generate(config.SAMPLE_DATA_DIR, days=args.days, seed=args.seed)
    for file_name, rows in counts.items():
        print(f"wrote {rows:>4} records to sample_data/{file_name}")


def _load(args: argparse.Namespace) -> None:
    _load_into(config.DB_PATHS[args.source], args.source)


def _build_sample_db(args: argparse.Namespace) -> None:
    db_path = Path(args.db)
    if config.is_inside_data_dir(db_path):
        sys.exit("refusing to build the throwaway sample database inside data/")
    _load_into(db_path, "sample")


def _dbt(args: argparse.Namespace) -> None:
    from dbt.cli.main import dbtRunner  # slow import; only needed here

    if not args.dbt_args:
        sys.exit("usage: whoop-pipeline dbt [--source S | --db PATH | --tmp-sample] <dbt command>")
    if args.tmp_sample:
        db_path = config.TMP_SAMPLE_DB
    elif args.db:
        db_path = Path(args.db)
    else:
        db_path = config.DB_PATHS[args.source]
    if not db_path.exists():
        sys.exit(f"no database at {_show(db_path)}; load it first")
    os.environ[config.DB_PATH_ENV] = str(db_path.resolve())
    dirs = ["--project-dir", str(config.DBT_DIR), "--profiles-dir", str(config.DBT_DIR)]
    result = dbtRunner().invoke([*args.dbt_args, *dirs])
    sys.exit(0 if result.success else 1)


def main() -> None:
    parser = argparse.ArgumentParser(prog="whoop-pipeline")
    commands = parser.add_subparsers(required=True)
    source_help = "sample or real (default: $WHOOP_SOURCE, else sample)"

    gen = commands.add_parser("generate-sample", help="regenerate the synthetic sample data")
    gen.add_argument("--days", type=int, default=365)
    gen.add_argument("--seed", type=int, default=42)
    gen.set_defaults(func=_generate_sample)

    load = commands.add_parser("load", help="load CSV export + saved API data into DuckDB")
    load.add_argument(
        "--source", choices=config.SOURCES, default=config.current_source(), help=source_help
    )
    load.set_defaults(func=_load)

    sample_db = commands.add_parser(
        "build-sample-db", help="load sample_data/ into a throwaway database outside data/"
    )
    sample_db.add_argument("--db", default=str(config.TMP_SAMPLE_DB), help="default: %(default)s")
    sample_db.set_defaults(func=_build_sample_db)

    dbt = commands.add_parser("dbt", help="run a dbt command against a database")
    target = dbt.add_mutually_exclusive_group()
    target.add_argument(
        "--source", choices=config.SOURCES, default=config.current_source(), help=source_help
    )
    target.add_argument("--db", help="path to any DuckDB file")
    target.add_argument(
        "--tmp-sample", action="store_true", help="the database made by build-sample-db"
    )
    dbt.add_argument("dbt_args", nargs=argparse.REMAINDER, help="e.g. build, test, run")
    dbt.set_defaults(func=_dbt)

    args = parser.parse_args()
    args.func(args)
