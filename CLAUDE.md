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
- Sample data for demos belongs in `sample_data/` as CSV and is committed, so it must be synthetic, never real health data. The one exception to CSV is synthetic API JSON fixtures, which go in `sample_data/api_placeholder/`.
- Local data belongs in the top-level `data/` folder or in `*.duckdb` / `*.parquet` files, all of which are git-ignored. Do not change `.gitignore` to un-ignore them.
- `.claude/settings.json` denies Claude Code reads of `.env` files and of `~/.ssh`, `~/.aws`, and `~/.config/gh`.
- Error messages and logs must never contain data values (only names and counts). Raise `PipelineError` subclasses from `src/whoop_pipeline/errors.py` for expected problems; the CLI's `run()` handles everything else.
