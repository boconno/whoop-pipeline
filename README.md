# whoop-pipeline

A personal data pipeline for WHOOP data: the official v2 API and the CSV data export
are loaded into DuckDB, transformed with dbt, and visualized in Streamlit.

> **All data in this repository is synthetic.** No real health data or credentials are
> ever committed. Real data stays on your machine in the git-ignored `data/` folder.

## Status

- [x] Phase 0: guardrails (gitignore, secret scanning, linting, CI)
- [x] Phase 1: synthetic data → DuckDB → first Streamlit chart
- [x] Phase 2: dbt models and tests (API side is a PLACEHOLDER until Phase 4)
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
uv run whoop-pipeline load                         # sample_data/ -> data/sample.duckdb (raw)
uv run whoop-pipeline dbt build                    # raw -> staging -> marts, plus all tests
uv run streamlit run src/whoop_pipeline/app.py     # opens the dashboard in your browser
```

## Using your own WHOOP data

1. In the WHOOP app, request a data export and download the zip.
2. Unzip its CSVs into `data/raw/whoop_export/` (git-ignored).
3. Load and view it:

```sh
uv run whoop-pipeline load --source real                       # -> data/whoop.duckdb
uv run whoop-pipeline dbt --source real build
WHOOP_SOURCE=real uv run streamlit run src/whoop_pipeline/app.py
```

dbt test failures report only **counts** of failing rows and the test name (which includes
the column name), never the values. Lines like `Got 3 results, configured to fail if != 0`
and the final `Done. PASS=… WARN=… ERROR=…` summary are safe to share.

## How the data flows

```
CSV export ─┐                                   ┌─ fct_cycles   (one row per cycle)
            ├─ raw ─ staging ─ intermediate ────┼─ fct_sleeps   (incl. naps)
API JSON  ──┘  (as     (clean     (union;       └─ fct_workouts
               received) contract) API wins)
```

- **raw**: `raw.export_*` (CSV, original headers, all text, fully replaced on each load) and
  `raw.api_*` (one row per API record: JSON `payload`, `endpoint`, `fetched_at`).
- **staging** (`transform/models/staging/`): one set of models per source, both producing
  the same clean contract: snake_case names with units (`recovery_score_pct`, `hrv_ms`,
  `deep_sleep_min`), UTC timestamps plus the original offset and a local date, booleans,
  numbers, blanks as NULL, and a `source` column. The YAML files document every rename.
- **intermediate**: both sources combined. If a cycle (keyed on its start time) is in both,
  the API wins; the export fills in older history.
- **marts**: what the dashboard reads.

> **PLACEHOLDER:** the API staging models are built against a synthetic JSON fixture
> (`sample_data/api_placeholder/`), not real WHOOP responses. Field names and units (e.g.
> milliseconds, kilojoules) must be verified against real payloads in Phase 4.

## Developing against sample data

You can run everything against a throwaway sample database outside `data/`:

```sh
uv run whoop-pipeline build-sample-db              # prints where it was written ($TMPDIR)
uv run whoop-pipeline dbt --tmp-sample build
WHOOP_DUCKDB_PATH="$TMPDIR/whoop-pipeline/sample.duckdb" uv run streamlit run src/whoop_pipeline/app.py
```

## Sample data

`sample_data/` is produced by a seeded generator (`src/whoop_pipeline/synthetic/generate.py`)
in the same format as the WHOOP export, plus the placeholder API fixture. A test checks the
committed files match the generator byte for byte, so they can only ever be synthetic. To
regenerate:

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

- `sample_data/`: synthetic CSVs and the placeholder API JSON, committed. The only place CSV
  files are allowed in git.
- `data/`, `*.duckdb`, `*.parquet`, `*.zip`: git-ignored, for your real data.
- Credentials are read from environment variables. See `.env.example` for the names.
- OAuth tokens are stored in the macOS keychain (via `keyring`), never on disk in the repo.
- Secrets are scanned by [gitleaks](https://github.com/gitleaks/gitleaks) in pre-commit and in CI.
