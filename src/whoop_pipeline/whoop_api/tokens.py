"""OAuth tokens, stored in the macOS Keychain via `keyring` (never on disk in the repo).

One Keychain item (service "whoop-pipeline", account "oauth-token") holds a small JSON
document: access token, refresh token, expiry time and granted scopes. You can see or
delete it in the Keychain Access app.
"""

import json
import time
from dataclasses import asdict, dataclass, field

import keyring
import keyring.errors

from whoop_pipeline.errors import UserInputError

KEYCHAIN_SERVICE = "whoop-pipeline"
KEYCHAIN_ACCOUNT = "oauth-token"
_KEYCHAIN_HINT = "allow access if macOS asks, or check the Keychain Access app"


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


def load_token() -> Token | None:
    try:
        stored = keyring.get_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not read the macOS Keychain", hint=_KEYCHAIN_HINT) from err
    if not stored:
        return None
    try:
        return Token(**json.loads(stored))
    except (ValueError, TypeError) as err:
        raise UserInputError(
            "the saved WHOOP login is unreadable", hint="run `whoop-pipeline auth login` again"
        ) from err


def save_token(token: Token) -> None:
    try:
        keyring.set_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT, json.dumps(asdict(token)))
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not save to the macOS Keychain", hint=_KEYCHAIN_HINT) from err


def delete_token() -> bool:
    """Remove the saved token. Returns False if there was none."""
    try:
        keyring.delete_password(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
    except keyring.errors.PasswordDeleteError:
        return False
    except keyring.errors.KeyringError as err:
        raise UserInputError("could not update the macOS Keychain", hint=_KEYCHAIN_HINT) from err
    return True
