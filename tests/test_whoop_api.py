import socket
import threading
import time
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from whoop_pipeline.errors import ExternalServiceError, UserInputError
from whoop_pipeline.whoop_api import oauth
from whoop_pipeline.whoop_api.client import WhoopClient
from whoop_pipeline.whoop_api.credentials import AppCredentials, load_credentials
from whoop_pipeline.whoop_api.tokens import Token, delete_token, load_token, save_token

CREDS = AppCredentials("client-id-x", "client-secret-x", "http://localhost:8080/callback")


def _token(access="access-1", refresh="refresh-1", seconds=3600):
    return Token(access, refresh, time.time() + seconds, "offline read:cycles")


def _client(handler, sleeps=None):
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return WhoopClient(CREDS, http, sleep=(sleeps.append if sleeps is not None else lambda s: None))


# --- credentials and tokens ---------------------------------------------------------


def test_missing_env_vars_are_named(monkeypatch):
    monkeypatch.setenv("WHOOP_CLIENT_ID", "x")
    monkeypatch.delenv("WHOOP_CLIENT_SECRET", raising=False)
    monkeypatch.delenv("WHOOP_REDIRECT_URI", raising=False)
    with pytest.raises(UserInputError, match="WHOOP_CLIENT_SECRET.*WHOOP_REDIRECT_URI"):
        load_credentials()


def test_secrets_are_hidden_from_repr():
    text = repr(CREDS) + repr(_token())
    assert "client-secret-x" not in text and "client-id-x" not in text
    assert "access-1" not in text and "refresh-1" not in text


def test_token_round_trips_through_the_keychain():
    assert load_token() is None
    save_token(_token())
    assert load_token().access_token == "access-1"
    assert delete_token() is True
    assert delete_token() is False


# --- login ----------------------------------------------------------------------------


def test_authorize_url_has_scopes_and_an_8_character_state():
    state = oauth.new_state()
    query = parse_qs(urlparse(oauth.authorize_url(CREDS, state)).query)
    assert len(state) == 8
    assert query["state"] == [state]
    assert query["scope"][0].split() == oauth.SCOPES
    assert query["redirect_uri"] == [CREDS.redirect_uri]


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _callback(query: str) -> str | Exception:
    port = _free_port()
    result = {}

    def serve():
        try:
            result["code"] = oauth.wait_for_callback(
                f"http://localhost:{port}/callback", "state123", timeout_s=10
            )
        except Exception as err:  # noqa: BLE001 - returned to the test
            result["code"] = err

    thread = threading.Thread(target=serve)
    thread.start()
    for _ in range(50):  # wait for the server to start listening
        try:
            httpx.get(f"http://127.0.0.1:{port}/callback?{query}", timeout=2)
            break
        except httpx.ConnectError:
            time.sleep(0.1)
    thread.join(timeout=15)
    return result["code"]


def test_callback_returns_the_code_when_state_matches():
    assert _callback("code=abc&state=state123") == "abc"


def test_callback_rejects_a_different_state():
    err = _callback("code=abc&state=otherone")
    assert isinstance(err, UserInputError) and "didn't match" in err.message


def test_callback_reports_a_denied_login_without_echoing_details():
    err = _callback("error=access_denied&error_description=SECRET-TEXT&state=state123")
    assert isinstance(err, UserInputError)
    assert "access_denied" in err.message and "SECRET" not in err.message


def test_exchange_code_posts_the_standard_form():
    seen = {}

    def handler(request):
        seen["form"] = parse_qs(request.content.decode())
        return httpx.Response(
            200,
            json={
                "access_token": "a",
                "refresh_token": "r",
                "expires_in": 3600,
                "scope": "offline",
            },
        )

    token = oauth.exchange_code(
        httpx.Client(transport=httpx.MockTransport(handler)), CREDS, "code-1"
    )
    assert seen["form"]["grant_type"] == ["authorization_code"]
    assert seen["form"]["code"] == ["code-1"]
    assert token.refresh_token == "r" and 3500 < token.seconds_left() <= 3600


def test_rejected_exchange_shows_only_the_error_code():
    def handler(request):
        return httpx.Response(
            400, json={"error": "invalid_grant", "error_description": "SECRET-TEXT"}
        )

    with pytest.raises(UserInputError) as err:
        oauth.exchange_code(httpx.Client(transport=httpx.MockTransport(handler)), CREDS, "c")
    assert "invalid_grant" in err.value.message and "SECRET" not in err.value.message


# --- API client -----------------------------------------------------------------------


def test_requests_need_a_login():
    with pytest.raises(UserInputError, match="not logged in"):
        _client(lambda r: httpx.Response(200, json={})).get_json("/v2/cycle")


def test_401_refreshes_once_and_saves_the_rotated_token():
    save_token(_token())

    def handler(request):
        if request.url.path.endswith("/oauth2/token"):
            return httpx.Response(
                200,
                json={"access_token": "access-2", "refresh_token": "refresh-2", "expires_in": 3600},
            )
        if request.headers["Authorization"] == "Bearer access-1":
            return httpx.Response(401)
        return httpx.Response(200, json={"records": [{}]})

    assert _client(handler).get_json("/v2/cycle") == {"records": [{}]}
    saved = load_token()
    assert (saved.access_token, saved.refresh_token) == ("access-2", "refresh-2")


def test_nearly_expired_token_is_refreshed_before_use():
    save_token(_token(seconds=10))
    paths = []

    def handler(request):
        paths.append(request.url.path)
        if request.url.path.endswith("/oauth2/token"):
            return httpx.Response(200, json={"access_token": "access-2", "expires_in": 3600})
        return httpx.Response(200, json={"records": []})

    _client(handler).get_json("/v2/cycle")
    assert paths[0].endswith("/oauth2/token")
    assert load_token().refresh_token == "refresh-1"  # kept when WHOOP sends none


def test_429_waits_for_the_reset_header_then_retries():
    save_token(_token())
    responses = iter(
        [
            httpx.Response(429, headers={"X-RateLimit-Reset": "7"}),
            httpx.Response(200, json={"records": []}),
        ]
    )
    sleeps = []
    _client(lambda r: next(responses), sleeps).get_json("/v2/cycle")
    assert sleeps == [7]


def test_daily_rate_limit_gives_up_with_a_hint():
    save_token(_token())
    with pytest.raises(ExternalServiceError, match="rate limit"):
        _client(lambda r: httpx.Response(429, headers={"X-RateLimit-Reset": "5000"})).get_json(
            "/v2/cycle"
        )


def test_server_errors_are_retried():
    save_token(_token())
    responses = iter([httpx.Response(503), httpx.Response(200, json={"records": []})])
    sleeps = []
    _client(lambda r: next(responses), sleeps).get_json("/v2/cycle")
    assert sleeps == [2]


def test_failed_refresh_asks_to_log_in_again():
    save_token(_token())

    def handler(request):
        if request.url.path.endswith("/oauth2/token"):
            return httpx.Response(400, json={"error": "invalid_grant"})
        return httpx.Response(401)

    with pytest.raises(UserInputError, match="invalid_grant") as err:
        _client(handler).get_json("/v2/cycle")
    assert "auth login" in err.value.hint


# --- token file (machines without a keychain) -------------------------------------------


def test_token_file_round_trip_is_private_and_skips_the_keychain(
    tmp_path, monkeypatch, fake_keychain
):
    import stat

    path = tmp_path / "state" / "token.json"
    monkeypatch.setenv("WHOOP_TOKEN_FILE", str(path))
    assert load_token() is None
    save_token(_token())
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert load_token().refresh_token == "refresh-1"
    assert fake_keychain.items == {}  # never touched
    assert not list(path.parent.glob("*.tmp"))
    assert delete_token() is True
    assert delete_token() is False


def test_token_file_readable_by_others_is_refused(tmp_path, monkeypatch):
    path = tmp_path / "token.json"
    monkeypatch.setenv("WHOOP_TOKEN_FILE", str(path))
    save_token(_token())
    path.chmod(0o644)
    with pytest.raises(UserInputError) as err:
        load_token()
    assert "can be read by other users" in err.value.message
    assert "refresh-1" not in err.value.message


def test_rotated_token_is_saved_to_the_token_file(tmp_path, monkeypatch):
    monkeypatch.setenv("WHOOP_TOKEN_FILE", str(tmp_path / "token.json"))
    save_token(_token(seconds=10))

    def handler(request):
        if request.url.path.endswith("/oauth2/token"):
            body = {"access_token": "access-2", "refresh_token": "refresh-2", "expires_in": 3600}
            return httpx.Response(200, json=body)
        return httpx.Response(200, json={"records": []})

    _client(handler).get_json("/v2/cycle")
    assert load_token().refresh_token == "refresh-2"
