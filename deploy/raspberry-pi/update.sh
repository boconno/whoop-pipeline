#!/usr/bin/env bash
# Update the Pi to the latest code on GitHub, then re-run setup (which restarts the
# services):  sudo /opt/whoop-pipeline/deploy/raspberry-pi/update.sh
set -euo pipefail

[[ $EUID -eq 0 ]] || { echo "error: run with sudo" >&2; exit 2; }
git -C /opt/whoop-pipeline pull --ff-only
exec /opt/whoop-pipeline/deploy/raspberry-pi/setup.sh
