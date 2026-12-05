import pytest
import requests

from vuelos.common.http import ApiError, fetch_json


# --- reintentos ------------------------------------------------------------

class FakeResponse:
    def __init__(self, status, body=None, text="", headers=None):
        self.status_code = status
        self._body = body
        self.text = text
        self.headers = headers or {}

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, params=None, timeout=None):
        self.calls += 1
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_fetch_retries_429_then_succeeds_using_retry_after():
    sleeps = []
    session = FakeSession([FakeResponse(429, text="Minutely API request limit exceeded",
                                        headers={"Retry-After": "7"}),
                           FakeResponse(200, body={"ok": True})])
    assert fetch_json(session, "u", {}, sleep=sleeps.append) == {"ok": True}
    assert sleeps == [7.0]


def test_fetch_exponential_backoff_on_network_error():
    sleeps = []
    session = FakeSession([requests.ConnectionError("boom"), FakeResponse(503, text="busy"),
                           FakeResponse(200, body=[1])])
    assert fetch_json(session, "u", {}, backoff_s=2, sleep=sleeps.append) == [1]
    assert sleeps == [2, 4]


def test_fetch_does_not_retry_client_error():
    session = FakeSession([FakeResponse(400, text='{"error":true,"reason":"bad"}')])
    with pytest.raises(ApiError, match="HTTP 400"):
        fetch_json(session, "u", {}, sleep=lambda s: None)
    assert session.calls == 1


def test_fetch_does_not_retry_daily_limit():
    session = FakeSession([FakeResponse(429, text="Daily API request limit exceeded")])
    with pytest.raises(ApiError):
        fetch_json(session, "u", {}, sleep=lambda s: None)
    assert session.calls == 1


def test_fetch_gives_up_after_max_retries():
    session = FakeSession([FakeResponse(500, text="x")] * 3)
    with pytest.raises(ApiError, match="HTTP 500"):
        fetch_json(session, "u", {}, max_retries=2, sleep=lambda s: None)
    assert session.calls == 3
