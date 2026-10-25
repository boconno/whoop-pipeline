"""Your WHOOP app's credentials, read from environment variables only.

Set WHOOP_CLIENT_ID, WHOOP_CLIENT_SECRET and WHOOP_REDIRECT_URI in your shell, or keep
them in a git-ignored .env file and run commands with `uv run --env-file .env ...`.
The values are never logged or printed.
"""

import os
from dataclasses import dataclass, field
from urllib.parse import urlparse

from whoop_pipeline.errors import UserInputError

ENV_CLIENT_ID = "WHOOP_CLIENT_ID"
ENV_CLIENT_SECRET = "WHOOP_CLIENT_SECRET"
ENV_REDIRECT_URI = "WHOOP_REDIRECT_URI"


@dataclass(frozen=True)
class AppCredentials:
    client_id: str = field(repr=False)
    client_secret: str = field(repr=False)
    redirect_uri: str


def load_credentials() -> AppCredentials:
    names = (ENV_CLIENT_ID, ENV_CLIENT_SECRET, ENV_REDIRECT_URI)
    values = {name: os.environ.get(name, "").strip() for name in names}
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise UserInputError(
            f"missing environment variables: {missing}",
            hint="set them in your shell, or run `uv run --env-file .env whoop-pipeline ...`",
        )
    return AppCredentials(
        client_id=values[ENV_CLIENT_ID],
        client_secret=values[ENV_CLIENT_SECRET],
        redirect_uri=values[ENV_REDIRECT_URI],
    )


def local_callback_address(redirect_uri: str) -> tuple[int, str]:
    """(port, path) for a http://localhost:<port>/<path> redirect URI."""
    parsed = urlparse(redirect_uri)
    if parsed.scheme != "http" or parsed.hostname not in ("localhost", "127.0.0.1"):
        raise UserInputError(
            f"{ENV_REDIRECT_URI} must be a http://localhost:<port>/<path> address",
            hint="register one in the WHOOP Developer Dashboard, e.g. http://localhost:8080/callback",
        )
    if parsed.port is None:
        raise UserInputError(f"{ENV_REDIRECT_URI} needs an explicit port, e.g. :8080")
    return parsed.port, parsed.path or "/"
