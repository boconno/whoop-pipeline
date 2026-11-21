---
name: security-review
description: Check a request or change in whoop-pipeline against its security architecture. Use before running, writing or committing anything that touches WHOOP credentials or tokens, real health data (data/, *.duckdb, the CSV export, saved API JSON), logging or error messages, Dagster assets or logs, dbt output, the Raspberry Pi deployment (deploy/raspberry-pi/), network exposure or SSH; and whenever the user asks whether something is safe, or pastes output from a real-data run.
---

# Security review for whoop-pipeline

The architecture is in `docs/security.md`; the rules are in `CLAUDE.md`. This is the
procedure. Work through all four steps, then report.

## 1. Classify the request

Answer each question. Any "yes" in the second column means stop and follow its action.

| Question | Stop if… | Action |
|---|---|---|
| Does it need real data, or a file from a real run? | you would read it | Give the user the command, say which output is safe to paste. Never read `.env*`, `data/`, `*.duckdb`, the export, `data/dagster/`, a downloaded debug or log file, `token.json`, `secrets.env` |
| Was a read blocked? | you are about to try another way | Don't: no copies, symlinks, alternate paths, `cat` over SSH, or asking the user to paste the file |
| Does it run on the Raspberry Pi? | you would run it | Give the user the command instead |
| Does it involve credentials or the token? | a value could be printed, logged, committed or sent anywhere | Credentials from env vars only; token in the Keychain or `WHOOP_TOKEN_FILE` (0600); never in `repr`, logs, metadata or the repo |
| Does it publish anything (push, artifact, upload)? | the user hasn't approved it this time | Ask first; check step 3 before |

## 2. Check the change

For code changes, confirm each one that applies:

- **Messages and logs:** only names and counts. f-strings in `log.*`, `PipelineError`,
  `UserInputError`, `Failure` or `print` contain no data values, cell values, real
  timestamps, response bodies, tokens or URLs with query strings.
- **Errors:** expected problems raise a `PipelineError` subclass. Nothing bypasses `run()`
  (CLI) or `safe_errors` (Dagster). No `raise … from err` whose cause could reach a
  user-visible place unfiltered.
- **dbt:** runs through `dbt_runner` with `--log-level none`. Never dagster-dbt's
  `DbtCliResource`, `--verbose` in automation, or `store_failures`. New tests count
  failures; they don't select or print values.
- **Dagster:** asset and check metadata hold counts, booleans and durations only.
- **Data in git:** no new committed file under `data/`, no CSV outside `sample_data/`, no
  JSON fixtures other than synthetic ones in `sample_data/api/`. Sample data still comes
  from the generator.
- **Pi deployment:** the services still run as `whoop`, with every sandbox setting in
  `tests/test_deploy.py`. The web UI stays on `127.0.0.1`. No new open ports or firewall
  rules. Secrets stay in `secrets.env` (root, 0600); `settings.env` holds no secrets. The
  code stays owned by root.
- **Personal details:** no user names, hostnames, IP addresses, emails or timezones of
  the user added to committed files without the user asking.

## 3. Verify

Run, and report the results:
```sh
UV_CACHE_DIR="$TMPDIR/uv-cache" uv run pytest tests/test_leaks.py tests/test_deploy.py
UV_CACHE_DIR="$TMPDIR/uv-cache" uv run pytest
UV_CACHE_DIR="$TMPDIR/uv-cache" uv run ruff check .
gitleaks dir <each changed folder> --redact   # or: uv run pre-commit run gitleaks --all-files
```
If Claude Code's sandbox blocks reading `.env`, pytest fails at startup; run it from a
copy instead: `cp -R tests pyproject.toml "$TMPDIR/ptcopy/" && cd "$TMPDIR/ptcopy" &&
uv run --project <repo path> pytest`. For a new kind of output, add a leak test:
plant a marker value, run the code, assert the marker is absent from every output.

If the Pi services changed, give the user these commands (output is safe to paste):
```sh
sudo systemd-analyze verify /etc/systemd/system/whoop-dagster-*.service
systemd-analyze security whoop-dagster-daemon
```

## 4. Report

Tell the user, briefly:
- the classification from step 1 and anything you declined or handed to them
- which checks in step 2 applied, and any you couldn't verify
- the step 3 results, with exact commands and pass/fail counts
- for real-data commands: the command, and what is and isn't safe to paste back
