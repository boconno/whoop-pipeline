# Security architecture

This project handles personal health data and OAuth credentials, in a public repository.
This page describes what is protected, where it lives, how it is protected, and how to
check that a change keeps it that way. `CLAUDE.md` holds the short version of these rules
for AI coding sessions; the `security-review` skill (`.claude/skills/`) is the checklist.

## What is protected

| Asset | Sensitivity | Examples |
|---|---|---|
| Health data | **High**: personal, can't be "rotated" once leaked | WHOOP export CSVs, saved API JSON, `*.duckdb`, any value from them (recovery, HRV, sleep and wake times) |
| WHOOP OAuth token | **High**: gives read access to the WHOOP account | access token, refresh token |
| WHOOP app credentials | **High**: lets someone pose as this app | `WHOOP_CLIENT_ID`, `WHOOP_CLIENT_SECRET` |
| Synthetic sample data | Public | `sample_data/`, generated with a fixed seed |
| Code, dbt models, tests | Public | everything else in git |

## Where each asset lives

| Asset | Mac (development) | Raspberry Pi (always on) | GitHub (public) |
|---|---|---|---|
| Health data | `data/` (git-ignored) | `/opt/whoop-pipeline/data/`, owner `whoop`, 0700 | **never** |
| OAuth token | macOS Keychain, item `whoop-pipeline` | `/var/lib/whoop-pipeline/token.json`, owner `whoop`, 0600 | **never** |
| App credentials | `.env` (git-ignored) | `/etc/whoop-pipeline/secrets.env`, root, 0600 | **never** |
| Dagster run history and logs | `data/dagster/` | `/opt/whoop-pipeline/data/dagster/` | **never** |
| Status for pipeline-monitor (no data: times, statuses, counts, identifiers) | not written | `/var/lib/pipeline-status/whoop/status.json`, owner `whoop`, group `pipeline-status`, 0640 | **never** |

**One owner for the WHOOP login.** WHOOP rotates the refresh token each time it's used,
so exactly one machine fetches. Once the Pi is set up it is the owner, and the Mac is
logged out (`auth logout`, without `--revoke`).

## Controls

### Nothing sensitive reaches git
- `.gitignore` ignores `data/`, `*.duckdb`, `*.parquet`, `*.zip`, `.env*` (except
  `.env.example`) and every CSV outside `sample_data/`.
- gitleaks runs in pre-commit and in CI (full history).
- `sample_data/` is produced by a seeded generator, and a test checks that the committed
  files match its output byte for byte, so they can only be synthetic.
- Commits use the GitHub noreply email address.

### Nothing sensitive reaches output, logs or the UI
- **Values-free messages:** errors and logs name files, tables, columns and tests, and
  give counts, never data values (`errors.py`). Expected problems are `PipelineError`
  subclasses. Every other exception is reported by type and code location only, with no
  message and no chained causes, both in the CLI (`run()`) and in Dagster (`safe_errors`).
- **dbt runs quietly:** its own output, which can quote data in a database error, is
  replaced by a summary of test names, statuses and failing-row counts. Tests never store
  failing rows (`store_failures: false`).
- **dagster-dbt defines the assets but doesn't run dbt,** because it copies dbt's raw
  output into Dagster's logs.
- **Leak tests** (`tests/test_leaks.py`) plant marker values in data, credentials, tokens
  and API responses, run the CLI and Dagster, and fail if a marker appears in any output,
  log file or Dagster event. They run in CI.
- **Credentials and tokens** are never printed or logged, and their `repr` hides them.
  The one exception is the login address that `auth login` prints so you can open it: it
  contains the client ID and is printed (not logged), for your eyes only.

### Least access on the Raspberry Pi
- **SSH:** key only (no passwords, no root login), firewall (`ufw`) allowing SSH and
  mDNS from the home network only, automatic security updates.
- **A dedicated system user `whoop`,** with no password and no login shell, runs the
  pipeline and owns the data and the token. Your own account can't read them without
  `sudo`.
- **The code is owned by root,** so the service can't modify what it runs.
- **systemd sandboxing:**
  - read-only system (`ProtectSystem=strict`) and no home folders
  - writes only to `data/`, `transform/target/`, the token folder and pipeline-monitor's
    status folder
  - no capabilities, no new privileges, private `/tmp` and devices, `UMask=0077`
- **Secrets file:** `/etc/whoop-pipeline/secrets.env` can be read by root only. systemd
  passes its values to the service.
- **Dagster's UI has no login,** so it listens on `127.0.0.1` only. It is reached through
  an SSH tunnel, never opened on the network.
- **The token file** is written atomically with mode 0600, and the pipeline refuses to
  read it if other users can.

### AI coding sessions
- **Claude Code permission rules** (`.claude/settings.json`) block reading `.env`
  files, `data/`, `*.duckdb` and SSH, cloud and GitHub credentials. These are enforced,
  not just instructions.
- **Sessions develop and test against synthetic data only.** The user runs every
  real-data command and pastes back only output that is safe to share (see below).
  Sessions don't run commands on the Pi.

## What is safe to share

| Safe (names, counts, statuses) | Not safe (may contain values or secrets) |
|---|---|
| CLI output: `load`, `fetch`, `dbt`, `report`, `probe-api`, `auth status`/`check`; the pipeline-monitor status file and `pipelines` | `--debug` log entries, `dbt --verbose` |
| Dagster: run and step status, asset metadata, check results, event log | Dagster's raw stdout/stderr ("compute logs"), `data/dagster/` |
| `systemctl status`, `systemd-analyze` output, `ufw status`, `sshd -T` | `journalctl` output, until read first |
| Public SSH keys and their fingerprints | Private keys, `.env`, `secrets.env`, `token.json`, the printed login address |

## Known limits

- **No encryption at rest on the Pi.** Someone with physical access to the SD card can
  read the data and the token. File permissions protect against other accounts, not
  against the card being taken. If that happens, revoke the token (see below).
- **The Mac's `data/` folder** is protected by your macOS account and FileVault.
- **Backups** are not automated. A lost SD card means rebuilding: `fetch --full`
  downloads the API history again, and the export can be requested again from WHOOP.

## If something leaks

| What leaked | Do this |
|---|---|
| OAuth token | `whoop-pipeline auth logout --revoke` (or remove the app's access in WHOOP), then `auth login` again |
| Client secret | Regenerate it in the WHOOP Developer Dashboard and update `.env` / `secrets.env` |
| Health data or a secret committed to git | Don't just delete it in a new commit: the old commit keeps it. Rewrite the history (e.g. `git filter-repo`), force-push, and rotate any secret involved. Treat pushed data as public |

## Checking a change

The `security-review` skill walks through this. In short:
```sh
uv run pytest tests/test_leaks.py tests/test_deploy.py   # leak tests, deployment settings
uv run pytest                                            # everything
uv run pre-commit run --all-files                        # gitleaks, ruff, file checks
```
On the Pi, after changing the services:
`sudo systemd-analyze verify /etc/systemd/system/whoop-dagster-*.service` and
`systemd-analyze security whoop-dagster-daemon`.
