import json
import time
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from whoop_pipeline.errors import ExternalServiceError
from whoop_pipeline.ingest.api_json import API_FILES, saved_files
from whoop_pipeline.whoop_api.client import WhoopClient
from whoop_pipeline.whoop_api.credentials import AppCredentials
from whoop_pipeline.whoop_api.fetch import LOOKBACK, fetch_all, fetch_pages
from whoop_pipeline.whoop_api.tokens import Token, save_token

CREDS = AppCredentials("client-id-x", "client-secret-x", "http://localhost:8080/callback")
NOW = datetime(2026, 10, 25, 18, 30, tzinfo=UTC)
LATER = NOW + timedelta(days=1)


@pytest.fixture(autouse=True)
def _logged_in():
    save_token(Token("access-1", "refresh-1", time.time() + 3600, "offline read:cycles"))


class FakeWhoop:
    """Serves `pages_per_endpoint` pages of 2 records each and records every request."""

    def __init__(self, pages_per_endpoint=3, fail_on=None):
        self.pages = pages_per_endpoint
        self.fail_on = fail_on
        self.requests = []

    def __call__(self, request):
        path = request.url.path.removeprefix("/developer")
        params = dict(request.url.params)
        self.requests.append((path, params))
        if path == self.fail_on:
            return httpx.Response(403)
        page = int(params.get("nextToken", "page-0").removeprefix("page-"))
        body = {"records": [{"id": f"{path}-{page}-{i}"} for i in range(2)]}
        if page + 1 < self.pages:
            body["next_token"] = f"page-{page + 1}"
        return httpx.Response(200, json=body)

    def client(self):
        return WhoopClient(
            CREDS, httpx.Client(transport=httpx.MockTransport(self)), sleep=lambda s: None
        )

    def params_for(self, endpoint):
        return [p for path, p in self.requests if path == endpoint]


def test_follows_next_token_through_every_page():
    fake = FakeWhoop(pages_per_endpoint=3)
    records, pages = fetch_pages(fake.client(), "/v2/cycle", start=None)
    assert pages == 3 and len(records) == 6
    params = fake.params_for("/v2/cycle")
    assert [p.get("nextToken") for p in params] == [None, "page-1", "page-2"]
    assert all(p["limit"] == "25" and "start" not in p for p in params)


def test_first_fetch_is_full_history_and_writes_one_full_file_per_kind(tmp_path):
    fake = FakeWhoop(pages_per_endpoint=2)
    results = fetch_all(fake.client(), tmp_path, now=NOW)
    assert set(results) == set(API_FILES)
    for kind, api_file in API_FILES.items():
        [saved] = saved_files(tmp_path / kind)
        assert saved.full and saved.fetched_at == NOW
        doc = json.loads(saved.path.read_text())
        assert doc["endpoint"] == api_file.endpoint and len(doc["records"]) == 4
        assert results[kind].records == 4 and results[kind].pages == 2


def test_later_fetch_starts_a_lookback_before_the_previous_fetch(tmp_path):
    fetch_all(FakeWhoop().client(), tmp_path, now=NOW)
    fake = FakeWhoop(pages_per_endpoint=1)
    results = fetch_all(fake.client(), tmp_path, now=LATER)
    assert not any(r.full for r in results.values())
    expected_start = (NOW - LOOKBACK).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    assert {p["start"] for _, p in fake.requests} == {expected_start}
    assert len(saved_files(tmp_path / "cycles")) == 2


def test_full_option_ignores_previous_fetches(tmp_path):
    fetch_all(FakeWhoop().client(), tmp_path, now=NOW)
    fake = FakeWhoop()
    results = fetch_all(fake.client(), tmp_path, full=True, now=LATER)
    assert all(r.full for r in results.values())
    assert not any("start" in p for _, p in fake.requests)


def test_failure_keeps_finished_kinds_and_leaves_no_partial_file(tmp_path):
    fake = FakeWhoop(fail_on="/v2/activity/sleep")
    with pytest.raises(ExternalServiceError):
        fetch_all(fake.client(), tmp_path, now=NOW)
    assert len(saved_files(tmp_path / "cycles")) == 1
    assert len(saved_files(tmp_path / "recoveries")) == 1
    assert not (tmp_path / "sleeps").exists()
    assert not (tmp_path / "workouts").exists()


def test_leftover_temporary_files_are_cleaned_up(tmp_path):
    leftover = tmp_path / "cycles" / "2026-10-24T000000Z.json.tmp"
    leftover.parent.mkdir()
    leftover.write_text("{half")
    fetch_all(FakeWhoop(pages_per_endpoint=1).client(), tmp_path, now=NOW)
    assert not leftover.exists()


@pytest.mark.parametrize(
    "body",
    [{"data": []}, ["not", "a", "dict"], {"records": [], "next_token": {"odd": 1}}],
)
def test_unexpected_response_shape_is_an_external_error(body):
    client = WhoopClient(
        CREDS, httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=body)))
    )
    with pytest.raises(ExternalServiceError, match="unexpected response shape from /v2/cycle"):
        fetch_pages(client, "/v2/cycle", start=None)


def test_a_repeating_next_token_stops_the_loop():
    def handler(request):
        return httpx.Response(200, json={"records": [], "next_token": "same"})

    client = WhoopClient(CREDS, httpx.Client(transport=httpx.MockTransport(handler)))
    with pytest.raises(ExternalServiceError, match="kept returning more pages"):
        fetch_pages(client, "/v2/cycle", start=None)
