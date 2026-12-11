"""OAuth tokens: in the macOS Keychain, or in a private file on machines without one.

The token is a small JSON document: access token, refresh token, expiry time and
granted scopes. Where it lives:
- macOS (default): one Keychain item (service "whoop-pipeline", account "oauth-token"),
  stored via `keyring`. You can see or delete it in the Keychain Access app.
- Elsewhere, e.g. a Raspberry Pi with no keychain: set WHOOP_TOKEN_FILE to a path outside
  the repo. The file is created readable by its owner only (0600) and is refused if
  anyone else can read it, like SSH does with private keys. Protect it with file
  permissions and a dedicated user (see deploy/raspberry-pi/).
Never on disk in the repo, and never logged.
"""

import json
import os
import stat
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import keyring
import keyring.errors

from whoop_pipeline.errors import UserInputError, WhoopAuthError

KEYCHAIN_SERVICE = "whoop-pipeline"
KEYCHAIN_ACCOUNT = "oauth-token"
_KEYCHAIN_HINT = "allow access if macOS asks, or check the Keychain Access app"
TOKEN_FILE_ENV = "WHOOP_TOKEN_FILE"


@dataclass(frozen=True)
class Token:
    access_token: str = field(repr=False)
    refresh_token: str | None = field(repr=False)
    expires_at: float  # Unix time, seconds
    scope: str

    @classmethod
    def from_response(cls, data: dict, now: float | None = None) -> "Token":
        """Build from a token endpoint response (access_token, expires_in, ...)."""
        now = time.time() if now is None else now
        return cls(
            access_token=data["access_token"],
            refresh_token=data.get("refresh_token"),
            expires_at=now + float(data.get("expires_in", 0)),
            scope=data.get("scope", ""),
        )

    def seconds_left(self, now: float | None = None) -> float:
        return self.expires_at - (time.time() if now is None else now)

    @property
    def scopes(self) -> list[str]:
        return sorted(self.scope.split())


def token_file() -> Path | None:
    """The token file from WHOOP_TOKEN_FILE, or None to use the macOS Keychain."""
    path = os.environ.get(TOKEN_FILE_ENV, "").strip()
    return Path(path) if path else None


def _parse(stored: str) -> Token:
    try:
        return Token(**json.loads(stored))
    except (ValueError, TypeError) as err:
        raise WhoopAuthError(
            "the saved WHOOP login is unreadable",
            "token_unreadable",
            hint="run `whoop-pipeline auth login` again",
        ) from err


# --- token file -------------------------------------------------------------------------


def _read_file(path: Path) -> str | None:
    try:
        mode = path.stat().st_mode
    except FileNotFoundError:
        return None
    if mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise UserInputError(
            f"the token file {TOKEN_FILE_ENV} points to can be read by other users",
            hint='make it private: chmod 600 "$WHOOP_TOKEN_FILE"',
        )
    return path.read_text()


def _write_file(path: Path, text: str) -> None:
    """Write atomically, so a crash never leaves a half-written token."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.chmod(temp, 0o600)  # also when the .tmp file was left over with other permissions
    os.replace(temp, path)


# --- public API -------------------------------------------------------------------------


def load_token() -> Token | None:
    path = token_file()
    if path is not None:
        stored = _read_file(path)
    else:
        try:
            stored = keyring.get_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
        except keyring.errors.KeyringError as err:
            raise UserInputError("could not read the macOS Keychain", hint=_KEYCHAIN_HINT) from err
    return _parse(stored) if stored else None


def save_token(token: Token) -> None:
    text = json.dumps(asdict(token))
    path = token_file()
    if path is not None:
        _write_file(path, text)
        return
    try:
        keyring.set_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT, text)
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not save to the macOS Keychain", hint=_KEYCHAIN_HINT) from err


def delete_token() -> bool:
    """Remove the saved token. Returns False if there was none."""
    path = token_file()
    if path is not None:
        try:
            path.unlink()
        except FileNotFoundError:
            return False
        return True
    try:
        keyring.delete_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
    except keyring.errors.PasswordDeleteError:
        return False
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not update the macOS Keychain", hint=_KEYCHAIN_HINT) from err
    return True
