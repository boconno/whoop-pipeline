"""Command-line entry point: `uv run whoop-pipeline <command>`."""

import argparse

from whoop_pipeline import config
from whoop_pipeline.db import connect
from whoop_pipeline.ingest.csv_export import load_csv_export
from whoop_pipeline.synthetic.generate import generate


def _generate_sample(args: argparse.Namespace) -> None:
    counts = generate(config.SAMPLE_DATA_DIR, days=args.days, seed=args.seed)
    for file_name, rows in counts.items():
        print(f"wrote {rows:>4} rows to sample_data/{file_name}")


def _load(args: argparse.Namespace) -> None:
    db_path = config.DB_PATHS[args.source]
    with connect(db_path) as conn:
        counts = load_csv_export(conn, config.CSV_DIRS[args.source])
    for table, rows in counts.items():
        print(f"loaded {rows:>4} rows into {table}")
    print(f"database: {db_path.relative_to(config.PROJECT_ROOT)}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="whoop-pipeline")
    commands = parser.add_subparsers(required=True)

    gen = commands.add_parser("generate-sample", help="regenerate the synthetic sample CSVs")
    gen.add_argument("--days", type=int, default=365)
    gen.add_argument("--seed", type=int, default=42)
    gen.set_defaults(func=_generate_sample)

    load = commands.add_parser("load", help="load CSVs into DuckDB raw tables")
    load.add_argument(
        "--source",
        choices=config.SOURCES,
        default=config.current_source(),
        help="sample = sample_data/, real = data/raw/whoop_export/ "
        "(default: $WHOOP_SOURCE, else sample)",
    )
    load.set_defaults(func=_load)

    args = parser.parse_args()
    args.func(args)
