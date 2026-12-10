#!/usr/bin/env bash
# Update the Pi's code from a git bundle copied over from the Mac (see README.md), then
# re-run setup (which restarts the services). The repo is private, so the Pi never
# pulls from GitHub and needs no GitHub credentials:
#   sudo /opt/whoop-pipeline/deploy/raspberry-pi/update.sh ~/whoop-pipeline.bundle
set -euo pipefail

[[ $EUID -eq 0 ]] || { echo "error: run with sudo" >&2; exit 2; }
BUNDLE=${1:?usage: update.sh <path to whoop-pipeline.bundle>}
git -C /opt/whoop-pipeline bundle verify "$BUNDLE" >/dev/null
git -C /opt/whoop-pipeline pull --ff-only "$BUNDLE" main
exec /opt/whoop-pipeline/deploy/raspberry-pi/setup.sh
