# whoop-pipeline

A personal data pipeline for WHOOP data: the official v2 API and the CSV data export
are loaded into DuckDB, transformed with dbt, and visualized in Streamlit.

> **All data in this repository is synthetic.** No real health data or credentials are
> ever committed. Real data stays on your machine in the git-ignored `data/` folder.

## Status

- [x] Phase 0: guardrails (gitignore, secret scanning, linting, CI)
- [x] Phase 1: synthetic data → DuckDB → first Streamlit chart
- [x] Phase 2: dbt models and tests (API side is a PLACEHOLDER until Phase 4)
- [ ] Phase 3: dashboard (on hold: data sources first)
- [ ] Phase 4: WHOOP v2 API ingestion (4a login and 4b fetch done; 4c real API models next)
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

`whoop-pipeline dbt` prints a short summary instead of dbt's own output: only failing or
warning checks, each with a count of rows and the test name (which includes the column
name), then `Done. PASS=… WARN=… ERROR=…`. It never shows data values, so it is safe to
share. See [Errors, logs and what's safe to share](#errors-logs-and-whats-safe-to-share).

## How the data flows

```
CSV export ─┐                                   ┌─ fct_cycles   (one row per cycle)
            ├─ raw ─ staging ─ intermediate ────┼─ fct_sleeps   (incl. naps)
API JSON  ──┘  (as     (clean     (union;       └─ fct_workouts
               received) contract) API wins)
```

- **raw**: `raw.export_*` (CSV, original headers, all text, fully replaced on each load) and
  `raw.api_*` (one row per API record: JSON `payload`, `source_file`, `endpoint`,
  `fetched_at`; rebuilt from the saved API files on each load).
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

## Connecting the WHOOP API

Needs a WHOOP developer app (Developer Dashboard) with the redirect URL
`http://localhost:8080/callback` and the scopes `read:cycles read:recovery read:sleep
read:workout offline`. Set `WHOOP_CLIENT_ID`, `WHOOP_CLIENT_SECRET` and `WHOOP_REDIRECT_URI`
in your shell, or in the git-ignored `.env` (see `.env.example`), then:

```sh
uv run --env-file .env whoop-pipeline auth login    # opens your browser; saves tokens to the Keychain
uv run --env-file .env whoop-pipeline auth status   # scopes, minutes left, refresh token yes/no
uv run --env-file .env whoop-pipeline auth check    # fetches ONE cycle and prints only a count
uv run --env-file .env whoop-pipeline auth logout   # deletes the saved token (--revoke: also at WHOOP)
```

Then download your data and load it next to the export:

```sh
uv run --env-file .env whoop-pipeline fetch    # cycles, recoveries, sleeps, workouts -> data/raw/api/
uv run whoop-pipeline load --source real       # export + every saved API file -> data/whoop.duckdb
uv run whoop-pipeline dbt --source real build
```

`fetch` prints only page and record counts. The first run downloads your whole history;
later runs download from 7 days before the previous fetch, because WHOOP can re-score
recent sleeps and recoveries. Each run adds one new file per kind, named by when it ran
(`data/raw/api/cycles/2026-10-25T183000Z.json`); files are never changed afterwards. When a
record appears in several files, the most recently fetched copy wins.

Records you delete in WHOOP aren't reported by the API, so they stay until you run
`fetch --full`. That re-downloads everything into a `-full` file, and `load` then ignores
the older files (it doesn't delete them).

Tokens live in the macOS Keychain (item "whoop-pipeline"), never in files. Access tokens
expire after about an hour and are refreshed automatically; refresh tokens rotate, so each
new one is saved immediately. Credentials, tokens, login codes and API responses are never
printed or logged.

## Errors, logs and what's safe to share

Every command goes through one error handler (`run()` in `src/whoop_pipeline/cli.py`).
Messages name files, tables, columns and tests and give counts, but **never data values**,
so anything printed in the terminal is safe to paste.

| Exit code | Meaning |
|---|---|
| 0 | success (warnings are allowed) |
| 1 | dbt models or data checks failed |
| 2 | something you can fix: missing files, tables or settings (a `hint:` says what to run) |
| 3 | a bug in whoop-pipeline: the message gives only the error type and code location |
| 4 | an outside service failed (the WHOOP API or your network); usually worth retrying |

- **`data/logs/pipeline.log`** (git-ignored): the same messages with timestamps, plus code
  locations for unexpected errors.
- **`--debug`** (`uv run whoop-pipeline --debug <command>`): also writes the full error text
  to that log file. It **may contain data values**, so don't share the log after using it.
- **`dbt --verbose`**: shows dbt's own output instead of the summary. Not paste-safe.
- **`uv run whoop-pipeline report --source real`**: re-prints the last dbt summary.
- dbt's own files live next to each database, e.g. `data/dbt/whoop/{target,logs}`.
- `tests/test_leaks.py` plants marker values in a sample database, runs the pipeline, and
  fails if a marker shows up in any output or log. It runs in CI.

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

- `sample_data/`: synthetic CSVs and the placeholder API JSON (`api_placeholder/<kind>/`,
  in the same layout `fetch` uses), committed. The only place CSV files are allowed in git.
- `data/`, `*.duckdb`, `*.parquet`, `*.zip`: git-ignored, for your real data.
- Credentials are read from environment variables. See `.env.example` for the names.
- OAuth tokens are stored in the macOS keychain (via `keyring`), never on disk in the repo.
- Secrets are scanned by [gitleaks](https://github.com/gitleaks/gitleaks) in pre-commit and in CI.
