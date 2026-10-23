# whoop-pipeline

A personal data pipeline for WHOOP data: the official v2 API and the CSV data export
are loaded into DuckDB, transformed with dbt, and visualized in Streamlit.

> **All data in this repository is synthetic.** No real health data or credentials are
> ever committed. Real data stays on your machine in the git-ignored `data/` folder.

## Status

- [x] Phase 0: guardrails (gitignore, secret scanning, linting, CI)
- [x] Phase 1: synthetic data → DuckDB → first Streamlit chart
- [ ] Phase 2: dbt models and tests
- [ ] Phase 3: full dashboard
- [ ] Phase 4: WHOOP v2 API ingestion
- [ ] Phase 5: polish

## Setup

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run pre-commit install   # enables gitleaks, ruff, and file checks on every commit
```

## Quickstart (synthetic data, no WHOOP account needed)

```sh
uv run whoop-pipeline load                         # sample_data/*.csv -> data/sample.duckdb
uv run streamlit run src/whoop_pipeline/app.py     # opens the dashboard in your browser
```

## Using your own WHOOP data

1. In the WHOOP app, request a data export and download the zip.
2. Unzip its CSVs into `data/raw/whoop_export/` (git-ignored).
3. Load and view it:

```sh
uv run whoop-pipeline load --source real                       # -> data/whoop.duckdb
WHOOP_SOURCE=real uv run streamlit run src/whoop_pipeline/app.py
```

## Sample data

`sample_data/` is produced by a seeded generator (`src/whoop_pipeline/synthetic/generate.py`)
in the same format as the WHOOP export. A test checks the committed files match the generator
byte for byte, so they can only ever be synthetic. To regenerate:

```sh
uv run whoop-pipeline generate-sample
```

## Development

```sh
uv run ruff check .                 # lint
uv run ruff format .                # format
uv run pytest                       # tests
uv run pre-commit run --all-files   # run every hook, including gitleaks
```

## Data and secrets

- `sample_data/`: synthetic CSVs, committed. The only place CSV files are allowed in git.
- `data/`, `*.duckdb`, `*.parquet`, `*.zip`: git-ignored, for your real data.
- Credentials are read from environment variables. See `.env.example` for the names.
- OAuth tokens are stored in the macOS keychain (via `keyring`), never on disk in the repo.
- Secrets are scanned by [gitleaks](https://github.com/gitleaks/gitleaks) in pre-commit and in CI.
