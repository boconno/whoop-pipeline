"""Checks on the Raspberry Pi deployment files (they can't run here, so check what we can)."""

import shutil
import subprocess
from pathlib import Path

import pytest

from whoop_pipeline import config

DEPLOY = config.PROJECT_ROOT / "deploy" / "raspberry-pi"
SERVICES = ["whoop-dagster-daemon.service", "whoop-dagster-web.service"]
SCRIPTS = ["setup.sh", "update.sh", "whoop-run"]


def _settings(path: Path) -> dict[str, list[str]]:
    settings: dict[str, list[str]] = {}
    for line in path.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#") and not line.startswith("["):
            key, _, value = line.partition("=")
            settings.setdefault(key.strip(), []).append(value.strip())
    return settings


@pytest.mark.parametrize("service", SERVICES)
def test_services_run_sandboxed_as_the_service_user(service):
    unit = _settings(DEPLOY / service)
    assert unit["User"] == ["whoop"]
    for key, value in {
        "NoNewPrivileges": "yes",
        "ProtectSystem": "strict",
        "ProtectHome": "yes",
        "PrivateTmp": "yes",
        "UMask": "0077",
        "CapabilityBoundingSet": "",
    }.items():
        assert unit[key] == [value], key
    assert unit["EnvironmentFile"] == [
        "/etc/whoop-pipeline/settings.env",
        "/etc/whoop-pipeline/secrets.env",
    ]


def test_web_ui_listens_on_the_pi_only():
    [command] = _settings(DEPLOY / "whoop-dagster-web.service")["ExecStart"]
    assert "--host 127.0.0.1" in command


def test_settings_hold_no_secrets():
    settings = _settings(DEPLOY / "settings.env")
    assert settings["WHOOP_SOURCE"] == ["real"]
    assert not [k for k in settings if "SECRET" in k or "CLIENT" in k]


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("script", SCRIPTS)
def test_scripts_parse_and_fail_fast(script):
    path = DEPLOY / script
    assert path.read_text().startswith("#!/usr/bin/env bash")
    assert "set -euo pipefail" in path.read_text()
    subprocess.run(["bash", "-n", str(path)], check=True)


def test_updates_come_from_a_bundle_not_github():
    # The repo is private: the Pi must never need GitHub credentials.
    script = (DEPLOY / "update.sh").read_text()
    assert 'pull --ff-only "$BUNDLE" main' in script
    assert "bundle verify" in script
    readme = (DEPLOY / "README.md").read_text()
    assert "github.com/<you>" not in readme
