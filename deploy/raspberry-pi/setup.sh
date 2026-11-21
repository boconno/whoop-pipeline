#!/usr/bin/env bash
# Set up (or update) whoop-pipeline on a Raspberry Pi: 64-bit Raspberry Pi OS / Debian 13.
# Runs as root, so read it first. Safe to run again: update.sh runs it after `git pull`.
#
#   sudo git clone https://github.com/<you>/whoop-pipeline.git /opt/whoop-pipeline
#   sudo /opt/whoop-pipeline/deploy/raspberry-pi/setup.sh
#
# Layout it creates (see README.md in this folder):
#   /opt/whoop-pipeline                 the code, owned by root: the service can't change it
#   /opt/whoop-pipeline/data            your data, owned by the "whoop" user, mode 0700
#   /var/lib/whoop-pipeline/token.json  the WHOOP login, owned by "whoop", mode 0600
#   /etc/whoop-pipeline/secrets.env     WHOOP app credentials, root-only (0600)
set -euo pipefail

APP=/opt/whoop-pipeline
ETC=/etc/whoop-pipeline
HERE="$APP/deploy/raspberry-pi"
SERVICE_USER=whoop
UV_VERSION=0.13.5 # the version the project is developed with
SERVICES=(whoop-dagster-daemon whoop-dagster-web)

[[ $EUID -eq 0 ]] || { echo "error: run with sudo" >&2; exit 2; }
[[ $(uname -m) == aarch64 ]] || { echo "error: needs a 64-bit OS (aarch64)" >&2; exit 2; }
[[ -f $APP/pyproject.toml ]] || { echo "error: clone the repo to $APP first" >&2; exit 2; }

echo "== packages"
apt-get install -y --no-install-recommends git curl ca-certificates python3

echo "== uv $UV_VERSION"
if [[ $(uv --version 2>/dev/null | awk '{print $2}') != "$UV_VERSION" ]]; then
  curl -LsSf "https://astral.sh/uv/$UV_VERSION/install.sh" |
    env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
fi

echo "== service user: $SERVICE_USER (no login shell, no home folder)"
if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --user-group --no-create-home \
    --home-dir /var/lib/whoop-pipeline --shell /usr/sbin/nologin "$SERVICE_USER"
fi

echo "== code: owned by root, read-only for the service (data folders excluded)"
find "$APP" \( -path "$APP/data" -o -path "$APP/transform/target" \) -prune -o \
  -exec chown root:root {} + -exec chmod go-w {} +
(cd "$APP" && UV_PYTHON_DOWNLOADS=never uv sync --locked --no-dev)

echo "== data folders: owned by $SERVICE_USER, private"
for dir in "$APP/data" "$APP/data/raw" "$APP/data/raw/whoop_export" "$APP/transform/target"; do
  install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 "$dir"
done

echo "== settings and secrets"
install -d -o root -g root -m 0755 "$ETC"
install -o root -g root -m 0644 "$HERE/settings.env" "$ETC/settings.env"
if [[ ! -f $ETC/secrets.env ]]; then
  install -o root -g root -m 0600 /dev/null "$ETC/secrets.env"
  echo "   created an empty $ETC/secrets.env: add your WHOOP app credentials (see README)"
fi
chmod 0600 "$ETC/secrets.env"

echo "== services and the whoop-run helper"
install -o root -g root -m 0755 "$HERE/whoop-run" /usr/local/bin/whoop-run
for service in "${SERVICES[@]}"; do
  install -o root -g root -m 0644 "$HERE/$service.service" "/etc/systemd/system/$service.service"
done
systemctl daemon-reload
systemctl enable "${SERVICES[@]/%/.service}"
systemctl restart "${SERVICES[@]/%/.service}"

echo "== done"
systemctl --no-pager --lines=0 status "${SERVICES[@]/%/.service}" || true
