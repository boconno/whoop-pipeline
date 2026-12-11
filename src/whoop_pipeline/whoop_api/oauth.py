"""WHOOP OAuth 2.0 login (authorization code flow) and token refresh.

Flow: open WHOOP's login page in your browser -> WHOOP redirects to a tiny one-shot
server on http://localhost:<port>/<path> with a one-time code -> exchange the code for
tokens. Codes, state values and tokens are never logged.

From WHOOP's docs: `state` must be 8 characters; a refresh token is only issued with
the `offline` scope; refresh tokens rotate (each refresh returns a new one and the old
one stops working). The token request format isn't documented, so this uses the OAuth
standard: a form-encoded POST with the client credentials in the body.
"""

import re
import secrets
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

from whoop_pipeline.errors import ExternalServiceError, UserInputError, WhoopAuthError
from whoop_pipeline.whoop_api.credentials import AppCredentials, local_callback_address
from whoop_pipeline.whoop_api.tokens import Token

AUTHORIZE_URL = "https://api.prod.whoop.com/oauth/oauth2/auth"
TOKEN_URL = "https://api.prod.whoop.com/oauth/oauth2/token"
SCOPES = ["read:cycles", "read:recovery", "read:sleep", "read:workout", "offline"]
LOGIN_TIMEOUT_S = 300
LOGIN_HINT = "run `uv run --env-file .env whoop-pipeline auth login`"

_PAGE = (
    "<html><body style='font-family: sans-serif'><h3>{}</h3>"
    "<p>You can close this tab and return to the terminal.</p></body></html>"
)


def new_state() -> str:
    """A random 8-character state value (WHOOP requires exactly 8)."""
    return secrets.token_urlsafe(6)


def authorize_url(creds: AppCredentials, state: str) -> str:
    query = {
        "response_type": "code",
        "client_id": creds.client_id,
        "redirect_uri": creds.redirect_uri,
        "scope": " ".join(SCOPES),
        "state": state,
    }
    return f"{AUTHORIZE_URL}?{urlencode(query)}"


def _short_code(value: str | None) -> str:
    """An OAuth error code like 'access_denied' is safe to show; anything else isn't."""
    return value if value and re.fullmatch(r"[a-z_]{1,40}", value) else "unknown"


class _CallbackHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 (name required by BaseHTTPRequestHandler)
        parsed = urlparse(self.path)
        if parsed.path != self.server.expected_path:
            self.send_response(404)
            self.end_headers()
            return
        self.server.params = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        ok = "code" in self.server.params
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        title = "WHOOP login received." if ok else "WHOOP login was not completed."
        self.wfile.write(_PAGE.format(title).encode())

    def log_message(self, *args) -> None:
        pass  # the default logs the request URL, which contains the one-time code


def wait_for_callback(redirect_uri: str, expected_state: str, timeout_s: float) -> str:
    """Serve one redirect on localhost and return the authorization code."""
    port, path = local_callback_address(redirect_uri)
    try:
        server = HTTPServer(("127.0.0.1", port), _CallbackHandler)
    except OSError as err:
        raise UserInputError(
            f"could not listen on localhost port {port}",
            hint="another program may be using it; close it and try again",
        ) from err
    server.expected_path = path
    server.params = None
    server.timeout = 1
    deadline = time.monotonic() + timeout_s
    try:
        while server.params is None and time.monotonic() < deadline:
            server.handle_request()
    finally:
        server.server_close()

    params = server.params
    if params is None:
        raise UserInputError(f"no login response within {int(timeout_s)} seconds", hint=LOGIN_HINT)
    if "error" in params:
        raise UserInputError(
            f"WHOOP login was not completed ({_short_code(params['error'])})", hint=LOGIN_HINT
        )
    if not secrets.compare_digest(params.get("state", ""), expected_state):
        raise UserInputError("the login response didn't match this login attempt", hint=LOGIN_HINT)
    if not params.get("code"):
        raise UserInputError("the login response had no authorization code", hint=LOGIN_HINT)
    return params["code"]


def _token_request(http: httpx.Client, form: dict[str, str], what: str) -> Token:
    try:
        response = http.post(TOKEN_URL, data=form, headers={"Accept": "application/json"})
    except httpx.HTTPError as err:
        raise ExternalServiceError(
            f"could not reach WHOOP to {what} ({type(err).__name__})",
            hint="check your internet connection and try again",
        ) from err
    if response.status_code in (400, 401):
        try:
            code = _short_code(response.json().get("error"))
        except ValueError:
            code = "unknown"
        raise WhoopAuthError(
            f"WHOOP rejected the request to {what} (HTTP {response.status_code}, {code})",
            code,
            hint=LOGIN_HINT,
        )
    if not response.is_success:
        raise ExternalServiceError(f"WHOOP token service returned HTTP {response.status_code}")
    try:
        return Token.from_response(response.json())
    except (ValueError, KeyError) as err:
        raise ExternalServiceError(f"unexpected response when trying to {what}") from err


def exchange_code(http: httpx.Client, creds: AppCredentials, code: str) -> Token:
    form = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": creds.redirect_uri,
        "client_id": creds.client_id,
        "client_secret": creds.client_secret,
    }
    return _token_request(http, form, "log in")


def refresh(http: httpx.Client, creds: AppCredentials, refresh_token: str) -> Token:
    form = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": creds.client_id,
        "client_secret": creds.client_secret,
        "scope": "offline",
    }
    return _token_request(http, form, "refresh the login")
