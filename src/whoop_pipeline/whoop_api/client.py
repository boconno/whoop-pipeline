"""Authenticated requests to the WHOOP v2 API.

- Uses the saved token, refreshing it shortly before it expires or after a 401.
  Refresh tokens rotate, so the new token is saved right away (see tokens.py).
- 429 Too Many Requests: waits for X-RateLimit-Reset seconds (default limits are
  100 requests/minute and 10,000/day), up to a cap, then retries.
- 5xx and network errors: a few retries with a growing pause.
Logs only API paths, status codes and counts; never tokens, query values or bodies.
"""

import logging
import time
from collections.abc import Callable

import httpx

from whoop_pipeline.errors import ExternalServiceError, WhoopAuthError
from whoop_pipeline.whoop_api import oauth
from whoop_pipeline.whoop_api.credentials import AppCredentials
from whoop_pipeline.whoop_api.tokens import Token, load_token, save_token

API_BASE = "https://api.prod.whoop.com/developer"
REFRESH_MARGIN_S = 60  # refresh when less than this much time is left
MAX_ATTEMPTS = 4
MAX_RATE_LIMIT_WAIT_S = 120

log = logging.getLogger(__name__)


def make_http_client() -> httpx.Client:
    return httpx.Client(timeout=30, follow_redirects=False)


class WhoopClient:
    def __init__(
        self,
        creds: AppCredentials,
        http: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.creds = creds
        self.http = http or make_http_client()
        self.sleep = sleep

    # --- tokens ---------------------------------------------------------------------

    def _current_token(self) -> Token:
        token = load_token()
        if token is None:
            raise WhoopAuthError("not logged in to WHOOP", "not_logged_in", hint=oauth.LOGIN_HINT)
        if token.seconds_left() < REFRESH_MARGIN_S:
            token = self._refresh(token)
        return token

    def _refresh(self, token: Token) -> Token:
        if not token.refresh_token:
            raise WhoopAuthError(
                "the WHOOP login has expired and there is no refresh token",
                "no_refresh_token",
                hint="the app may lack the 'offline' scope; " + oauth.LOGIN_HINT,
            )
        log.debug("refreshing the WHOOP access token")
        new = oauth.refresh(self.http, self.creds, token.refresh_token)
        if new.refresh_token is None:  # keep the old one if WHOOP didn't send a new one
            new = Token(new.access_token, token.refresh_token, new.expires_at, new.scope)
        save_token(new)  # save before use: the old refresh token no longer works
        return new

    # --- requests -------------------------------------------------------------------

    def request(self, method: str, path: str, params: dict | None = None) -> httpx.Response:
        """Send one API request with retries. `path` like '/v2/cycle'."""
        token = self._current_token()
        refreshed = False
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                response = self.http.request(
                    method,
                    API_BASE + path,
                    params=params,
                    headers={"Authorization": f"Bearer {token.access_token}"},
                )
            except httpx.HTTPError as err:
                if attempt == MAX_ATTEMPTS:
                    raise ExternalServiceError(
                        f"could not reach the WHOOP API ({type(err).__name__})",
                        hint="check your internet connection and try again",
                    ) from err
                self._pause(2**attempt, f"network error on {path}")
                continue

            status = response.status_code
            log.debug("%s %s -> HTTP %d", method, path, status)
            if status == 401 and not refreshed:
                token, refreshed = self._refresh(token), True
                continue
            if status == 401:
                raise WhoopAuthError(
                    "WHOOP did not accept the login", "http_401", hint=oauth.LOGIN_HINT
                )
            if status == 429 and attempt < MAX_ATTEMPTS:
                wait = _reset_seconds(response)
                if wait > MAX_RATE_LIMIT_WAIT_S:
                    raise ExternalServiceError(
                        "WHOOP API rate limit reached (likely the daily limit)",
                        hint=f"try again in about {wait // 60} minutes",
                    )
                self._pause(wait, f"rate limited on {path}")
                continue
            if status >= 500 and attempt < MAX_ATTEMPTS:
                self._pause(2**attempt, f"WHOOP API returned HTTP {status} on {path}")
                continue
            if not response.is_success:
                raise ExternalServiceError(f"WHOOP API returned HTTP {status} for {path}")
            return response
        raise ExternalServiceError(f"WHOOP API kept failing for {path}")

    def get_json(self, path: str, params: dict | None = None) -> dict:
        response = self.request("GET", path, params)
        try:
            return response.json()
        except ValueError as err:
            raise ExternalServiceError(f"WHOOP API sent a non-JSON response for {path}") from err

    def revoke_access(self) -> None:
        """Remove this app's access to your WHOOP account (DELETE /v2/user/access)."""
        self.request("DELETE", "/v2/user/access")

    def _pause(self, seconds: float, why: str) -> None:
        log.info("%s; waiting %d seconds", why, seconds)
        self.sleep(seconds)


def _reset_seconds(response: httpx.Response) -> int:
    try:
        return max(1, int(response.headers.get("X-RateLimit-Reset", "60")))
    except ValueError:
        return 60
