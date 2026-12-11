# whoop-pipeline

A personal data pipeline for my [WHOOP](https://www.whoop.com) fitness tracker. It
downloads sleep, recovery, strain and workout data from WHOOP's official API (and its CSV
export), stores it in [DuckDB](https://duckdb.org), cleans and combines it with
[dbt](https://www.getdbt.com), and charts it in [Streamlit](https://streamlit.io). It
runs daily on a Raspberry Pi, scheduled by [Dagster](https://dagster.io).

Because this is health data, much of the work went into keeping it private: tokens live
in the Keychain or an owner-only file, errors and logs never contain data values, and a
test plants marker values and fails if any of them leak into output. The Pi deployment
runs as its own sandboxed user ([`docs/security.md`](docs/security.md)). Its status
feeds my [pipeline-monitor](https://github.com/boconno/pipeline-monitor) dashboard, and
[amex-pipeline](https://github.com/boconno/amex-pipeline) follows the same design for
spending data.

**Built with:** Python, uv, WHOOP API (OAuth), DuckDB, dbt, Dagster, Streamlit, systemd.

> **All data in this repository is synthetic.** No real health data or credentials are
> ever committed. Real data stays on your machine in the git-ignored `data/` folder.

## Status

- [x] Phase 0: guardrails (gitignore, secret scanning, linting, CI)
- [x] Phase 1: synthetic data → DuckDB → first Streamlit chart
- [x] Phase 2: dbt models and tests
- [ ] Phase 3: dashboard (on hold: data sources first)
- [x] Phase 4: WHOOP v2 API ingestion (login, fetch, real API models; the planned overlap check was skipped)
- [x] Orchestration with Dagster (assets, dbt checks, daily schedule)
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

The API staging models were checked against real WHOOP responses with
`whoop-pipeline probe-api`, which prints field names, types and counts but never values.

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

## Running it with Dagster

[Dagster](https://dagster.io) runs the same steps as the commands above and shows them as
a graph of *assets*: the saved API files, the raw tables and every dbt model, with each
dbt test as a *check* on its model.

```sh
uv run whoop-pipeline ui                     # sample data; opens on http://localhost:3000
WHOOP_SOURCE=real uv run whoop-pipeline ui   # your data: fetches from WHOOP, loads, runs dbt
```

Then go to **Assets** and click **Materialize all**, or pick single assets to rebuild only
those. `ui` keeps running until you press Ctrl+C. Dagster reads `.env` from the project
folder by itself (it prints the variable names, never their values), so it doesn't need
`--env-file`. The source is fixed when `ui` starts.

- **Assets:** `api_files/<kind>` (fetch; on sample data they just use the committed
  files), `export/*` and `api/*` (the raw tables, loaded together), then `staging/*`,
  `intermediate/*` and `marts/*` (dbt). `export_csv_files` is the export you unzip yourself.
- **Daily schedule:** `whoop_daily_schedule` runs everything at 09:00 America/New_York
  (`TIMEZONE` in `src/whoop_pipeline/orchestration/schedule.py`; it only sets when the job
  runs, since timestamps are stored in UTC with their offset). It is created **off**:
  switch it on under **Automation**. It only runs while `ui` is running, so not while your
  laptop sleeps. A failed step is retried once, 10 minutes later, unless a retry can't
  help (failed dbt checks, or something you need to fix, such as a missing file or login).
- **History:** runs, event logs and captured output are kept in `data/dagster/`
  (git-ignored). `ui` writes `data/dagster/dagster.yaml` on every start, with Dagster's
  telemetry switched off.
- `whoop-pipeline fetch --full` has no Dagster equivalent; use the command.
- **Always on:** to run the schedule without depending on your laptop, run it on a
  Raspberry Pi as sandboxed systemd services: see
  [deploy/raspberry-pi/README.md](deploy/raspberry-pi/README.md).

**What's safe to share from the UI:** run and step status, asset metadata (row, page and
record counts), check names with pass/fail, failure messages, and the event log (the same
values-free messages as the CLI, including the `Done. PASS=…` summary). dbt runs quietly,
as with `whoop-pipeline dbt`, and errors are shown only by type and code location.
**Not safe to share:** a run's raw stdout/stderr ("compute logs") and anything in
`data/dagster/`.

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
in the same format as the WHOOP export, plus saved API responses with the same fields as real ones. A test checks the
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

- `sample_data/`: synthetic CSVs and synthetic API JSON (`api/<kind>/`,
  in the same layout `fetch` uses), committed. The only place CSV files are allowed in git.
- `data/`, `*.duckdb`, `*.parquet`, `*.zip`: git-ignored, for your real data.
- Credentials are read from environment variables. See `.env.example` for the names.
- OAuth tokens are stored in the macOS keychain (via `keyring`), or on machines without one
  in an owner-only file named by `WHOOP_TOKEN_FILE` (outside the repo); never in the repo.
- Secrets are scanned by [gitleaks](https://github.com/gitleaks/gitleaks) in pre-commit and in CI.
