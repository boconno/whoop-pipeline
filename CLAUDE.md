# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Python 3.13 project managed with [uv](https://docs.astral.sh/uv/). The Python version is pinned in `.python-version`; dependencies and metadata live in `pyproject.toml`.

## Commands

- Add a dependency: `uv add <package>` (dev-only: `uv add --dev <package>`). Never use `pip install`.
- Remove a dependency: `uv remove <package>`
- Run code: `uv run <command>`, e.g. `uv run whoop-pipeline` (the console script defined in `pyproject.toml`)
- Sync the environment from the lockfile: `uv sync`

## Layout

src layout: the importable package is `src/whoop_pipeline/`. Put new modules inside that package, not at the repo root.

## Data and secrets

- Never commit real health data or secrets (API keys, tokens, credentials, `.env` files).
- Sample data for demos belongs in `sample_data/` as CSV and is committed, so it must be synthetic, never real health data. The one exception to CSV is synthetic API JSON fixtures, which go in `sample_data/api/`.
- Local data belongs in the top-level `data/` folder or in `*.duckdb` / `*.parquet` files, all of which are git-ignored. Do not change `.gitignore` to un-ignore them.
- `.claude/settings.json` denies Claude Code reads of `.env` files and of `~/.ssh`, `~/.aws`, and `~/.config/gh`.
- Error messages and logs must never contain data values (only names and counts). Raise `PipelineError` subclasses from `src/whoop_pipeline/errors.py` for expected problems; the CLI's `run()` handles everything else.

## Security architecture

Full explanation: `docs/security.md`. To check a request or change, use the `security-review` skill. The rules:

- Develop and test against synthetic data only. Never read `.env*`, `data/`, `*.duckdb`, the user's WHOOP export, or Dagster's `data/dagster/`. Don't work around a blocked read (no copying, symlinks, alternate paths, or reading a file the user downloaded from a real run).
- The user runs every real-data command. Give the exact command and say which output is safe to paste (names, counts, statuses); see the table in `docs/security.md`.
- Credentials come from environment variables. The token lives in the macOS Keychain, or in an owner-only file named by `WHOOP_TOKEN_FILE` (Raspberry Pi). Never print or log either.
- Dagster: dbt runs through `dbt_runner` (quiet), never dagster-dbt's `DbtCliResource`. Asset errors go through `safe_errors`. Asset metadata holds counts only.
- The Raspberry Pi (`deploy/raspberry-pi/`) is the only machine that fetches from WHOOP. Its services run as the `whoop` user, sandboxed, with the web UI on 127.0.0.1 only. Don't weaken the sandbox, open ports, or add the user's own names or hostnames to committed files. Don't run commands on the Pi; give them to the user.
- Any change to logging, error handling, Dagster assets or the deployment needs the leak tests (`tests/test_leaks.py`) and deploy tests (`tests/test_deploy.py`) passing, plus gitleaks, before commit.
