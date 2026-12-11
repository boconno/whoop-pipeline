# Running whoop-pipeline on a Raspberry Pi

The Pi runs the pipeline all the time, so the daily schedule doesn't depend on your Mac
being awake. Data stays in your home, on the Pi.

Needs a Raspberry Pi with a **64-bit** OS (`uname -m` prints `aarch64`; DuckDB has no
32-bit ARM build), Raspberry Pi OS / Debian 13, and about 1 GB of free memory.

## How it is set up

| What | Where | Who can read it |
|---|---|---|
| Code | `/opt/whoop-pipeline` (a `git clone`) | everyone; only root can change it |
| Data: saved API files, export CSVs, DuckDB, Dagster history | `/opt/whoop-pipeline/data/` | the `whoop` user only (0700) |
| WHOOP login (OAuth token) | `/var/lib/whoop-pipeline/token.json` | the `whoop` user only (0600) |
| WHOOP app credentials | `/etc/whoop-pipeline/secrets.env` | root only (0600); systemd hands them to the services |
| Non-secret settings | `/etc/whoop-pipeline/settings.env` (from `settings.env` here) | everyone |
| Status for pipeline-monitor: run times, results, counts | `/var/lib/pipeline-status/whoop/status.json` | `whoop` and the `pipeline-status` group (0640) |

- **`whoop`** is a system user with no password and no login shell. The pipeline runs as
  this user, so your own account (and anything it runs) can't read the token or the data
  without `sudo`.
- **Two systemd services** start at boot and restart if they crash:
  `whoop-dagster-daemon` (runs the daily schedule) and `whoop-dagster-web` (the UI, on
  `127.0.0.1:3000` only: it has no login, so you reach it through an SSH tunnel). Both
  are sandboxed: read-only system and code, no access to home folders, writes only to
  `data/`, `transform/target/` and the token folder.
- **`whoop-run`** runs one-off commands (`auth login`, `fetch --full`, ...) as the
  `whoop` user with the same settings: `sudo whoop-run <command>`.
- **The Pi is the only machine that logs in to WHOOP.** WHOOP replaces the refresh token
  each time it's used, so one machine owns the login. Your Mac stops fetching.

## Before you start: harden the Pi

Do these first, before any credentials or data go on the Pi:

1. SSH with a key only: `PasswordAuthentication no`, `KbdInteractiveAuthentication no`,
   `PermitRootLogin no` (check with `sudo sshd -T | grep -Ei 'passwordauth|kbdinter|permitroot'`).
2. Automatic security updates: `unattended-upgrades` installed and `active`.
3. Firewall: `ufw` active, allowing only SSH (and mDNS) from your home network.

Commands marked *on the Mac* run in the project folder on your Mac (`data/` and `.env`
are relative to it); everything else runs on the Pi, over SSH.

## 1. Install

The repo is private, so the Pi gets the code as a git bundle copied from the Mac and
never needs GitHub credentials. On the Mac:
```sh
git -C ~/projects/whoop-pipeline bundle create ~/whoop-pipeline.bundle main
scp ~/whoop-pipeline.bundle <user>@<pi>.local:
rm ~/whoop-pipeline.bundle
```
On the Pi:
```sh
sudo apt install -y git
sudo git clone -b main ~/whoop-pipeline.bundle /opt/whoop-pipeline
sudo /opt/whoop-pipeline/deploy/raspberry-pi/setup.sh
rm ~/whoop-pipeline.bundle
```
`setup.sh` runs as root, so read it first. It installs uv, creates the `whoop` user and
the folders above, installs the Python packages, and starts both services. Running it
again is safe.

## 2. Add the WHOOP app credentials

From your Mac (the project folder), copy your `.env` to the Pi, then move it into place
on the Pi and delete the copy:
```sh
scp .env <user>@<pi>.local:whoop-secrets.env                       # on the Mac
sudo install -o root -g root -m 600 ~/whoop-secrets.env /etc/whoop-pipeline/secrets.env  # on the Pi
rm ~/whoop-secrets.env                                                           # on the Pi
sudo systemctl restart whoop-dagster-daemon whoop-dagster-web
```
The file needs plain `NAME=value` lines (`WHOOP_CLIENT_ID`, `WHOOP_CLIENT_SECRET`,
`WHOOP_REDIRECT_URI`); systemd doesn't understand `export NAME=value`.

## 3. Log in to WHOOP from the Pi

The Pi has no browser, so the login page opens on your Mac and WHOOP's redirect to
`localhost:8080` is carried back to the Pi through SSH. The tunnel points at
`127.0.0.1`, not `localhost`: the login listener (like the UI) listens on IPv4 only, and
`localhost` would try IPv6 first (`channel 3: open failed: connect failed: Connection
refused`).
```sh
ssh -L 8080:127.0.0.1:8080 <user>@<pi>.local    # on the Mac
sudo whoop-run auth login --no-browser                       # in that SSH session
```
Open the printed address in your Mac's browser and approve. Then check it, and log the
Mac out so only the Pi uses the login (no `--revoke`: that would cut off the Pi too):
```sh
sudo whoop-run auth status                  # on the Pi: scopes, refresh token yes/no
uv run whoop-pipeline auth logout           # on the Mac
```

## 4. Copy your CSV export

```sh
ssh <user>@<pi>.local mkdir -p whoop_export                          # on the Mac
scp data/raw/whoop_export/*.csv <user>@<pi>.local:whoop_export/       # on the Mac
sudo install -o whoop -g whoop -m 600 ~/whoop_export/*.csv \
  /opt/whoop-pipeline/data/raw/whoop_export/                                      # on the Pi
rm -r ~/whoop_export                                                              # on the Pi
```

## 5. First run

On the Pi. Each command prints only counts and names, so the output is safe to share:
```sh
sudo whoop-run fetch --full      # your whole history from the API
sudo whoop-run load              # export + API files -> data/whoop.duckdb
sudo whoop-run dbt build         # paste-safe summary: Done. PASS=... WARN=... ERROR=...
```

## 6. Open the UI and switch the schedule on

```sh
ssh -N -L 3000:127.0.0.1:3000 <user>@<pi>.local    # on the Mac; leave it open
```
If it says `bind [127.0.0.1]:3000: Address already in use`, the Mac's own Dagster
(`whoop-pipeline ui`) is still running: stop it (Ctrl+C in its terminal), since the Pi now
owns the WHOOP login.
Go to http://localhost:3000, then **Automation** -> `whoop_daily_schedule` -> on. It runs
at 09:00 America/New_York every day and retries a failed step once, 10 minutes later.

## Day to day

| Task | Command (on the Pi) |
|---|---|
| Are the services running? | `systemctl status whoop-dagster-daemon whoop-dagster-web` |
| Update to the latest code | Mac: make the bundle and `scp` it (step 1), then `sudo /opt/whoop-pipeline/deploy/raspberry-pi/update.sh ~/whoop-pipeline.bundle` and `rm ~/whoop-pipeline.bundle` |
| Re-download everything | `sudo whoop-run fetch --full` |
| Service logs (local only) | `journalctl -u whoop-dagster-daemon -n 50` |

**Safe to share:** command output from `whoop-run`, `systemctl status`, and in the UI the
run status, asset metadata, check results and event log. **Not safe to share:** the
journal and the UI's raw stdout/stderr without reading them first, and anything in
`/opt/whoop-pipeline/data/`, `/var/lib/whoop-pipeline/` or `/etc/whoop-pipeline/secrets.env`.

## pipeline-monitor

After every daily run, three Dagster sensors write `/var/lib/pipeline-status/whoop/status.json`
for pipeline-monitor (the Mac dashboard). It holds run times, results, the failed step,
the error's class name, how many records were fetched, dbt PASS/WARN/ERROR counts with
failing test names, and whether the WHOOP login works (with WHOOP's error code, such as
`invalid_grant`, when you need to log in again). No health values, record dates, IDs,
tokens or messages. See `src/whoop_pipeline/orchestration/status.py`.

The folder is created by pipeline-monitor's `setup.sh`, so **run that first**, then update
whoop-pipeline (`update.sh` restarts the services). The sandbox only makes the folder
writable if it exists when the service starts; until then nothing is written and nothing
breaks. Deploy well away from the 09:00 run.

Check (Pi): `sudo ls -l /var/lib/pipeline-status/whoop/` after the next run, then
`sudo -u monitor pipelines`. *Safe to paste:* both.

## If the SD card dies

Nothing is lost for good: set up a new card, harden it, then repeat steps 1-5.
`fetch --full` downloads your whole history again, and the export can be requested again
from the WHOOP app.
