from datetime import date

import pytest
import requests

from vuelos.bronze.weather_api import (
    Airport,
    MinuteBudget,
    WeatherApiError,
    build_request_params,
    check_daily_budget,
    chunked,
    estimate_call_weight,
    fetch_json,
    split_by_coordinates,
    split_locations,
    validate_location,
)

Y_START, Y_END = date(2015, 1, 1), date(2015, 12, 31)
VARS = ["temperature_2m", "precipitation"]


# --- costo -----------------------------------------------------------------

def test_weight_matches_consigna_example_one_airport():
    assert estimate_call_weight(1, Y_START, Y_END, 6) == pytest.approx(15.6, abs=0.1)


def test_weight_matches_consigna_example_fifty_airports():
    assert estimate_call_weight(50, Y_START, Y_END, 6) == pytest.approx(780, abs=5)


def test_weight_rejects_inverted_range():
    with pytest.raises(ValueError):
        estimate_call_weight(1, Y_END, Y_START, 6)


def test_daily_budget_ok_and_exceeded():
    check_daily_budget(780, 10_000)
    with pytest.raises(ValueError, match="límite diario"):
        check_daily_budget(10_001, 10_000)


# --- armado de requests ----------------------------------------------------

def test_build_params_multiple_coords():
    params = build_request_params([(33.64, -84.43), (41.98, -87.90)], Y_START, Y_END, VARS)
    assert params["latitude"] == "33.6400,41.9800"
    assert params["longitude"] == "-84.4300,-87.9000"
    assert params["hourly"] == "temperature_2m,precipitation"
    assert params["start_date"] == "2015-01-01"
    assert params["timezone"] == "auto"


def test_chunked():
    assert list(chunked([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]
    assert list(chunked([], 3)) == []


def test_split_by_coordinates():
    atl = Airport("ATL", 100, 33.64, -84.43)
    ecp = Airport("ECP", 5, None, None)
    ok, rejected = split_by_coordinates([atl, ecp])
    assert ok == [atl]
    assert rejected[0][0] == ecp and "coordenadas" in rejected[0][1]


# --- ritmo por minuto ------------------------------------------------------

class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, s):
        self.sleeps.append(s)
        self.now += s


def test_minute_budget_waits_when_window_full():
    clock = FakeClock()
    budget = MinuteBudget(600, clock=clock, sleep=clock.sleep)
    assert budget.acquire(300) == 0
    clock.now = 10
    assert budget.acquire(300) == 0
    clock.now = 20
    waited = budget.acquire(200)  # 800 > 600: espera a que salga la primera (t=0 → t=60)
    assert waited == pytest.approx(40.5)
    assert clock.now >= 60


def test_minute_budget_rejects_single_call_over_limit():
    with pytest.raises(ValueError, match="weather_batch_size"):
        MinuteBudget(600).acquire(601)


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
    with pytest.raises(WeatherApiError, match="HTTP 400"):
        fetch_json(session, "u", {}, sleep=lambda s: None)
    assert session.calls == 1


def test_fetch_does_not_retry_daily_limit():
    session = FakeSession([FakeResponse(429, text="Daily API request limit exceeded")])
    with pytest.raises(WeatherApiError):
        fetch_json(session, "u", {}, sleep=lambda s: None)
    assert session.calls == 1


def test_fetch_gives_up_after_max_retries():
    session = FakeSession([FakeResponse(500, text="x")] * 3)
    with pytest.raises(WeatherApiError, match="HTTP 500"):
        fetch_json(session, "u", {}, max_retries=2, sleep=lambda s: None)
    assert session.calls == 3


# --- validación de la respuesta -------------------------------------------

def _location(n=3, vars_=VARS):
    return {"hourly": {"time": [f"2015-01-01T0{i}:00" for i in range(n)], **{v: [0.0] * n for v in vars_}}}


def test_split_locations_single_object_and_list():
    assert split_locations({"a": 1}, 1) == [{"a": 1}]
    assert split_locations([{"a": 1}, {"b": 2}], 2) == [{"a": 1}, {"b": 2}]
    with pytest.raises(WeatherApiError):
        split_locations([{"a": 1}], 2)


def test_validate_location_ok():
    assert validate_location(_location(), VARS) is None


def test_validate_location_missing_variable():
    assert "precipitation" in validate_location(_location(vars_=["temperature_2m"]), VARS)


def test_validate_location_length_mismatch():
    loc = _location()
    loc["hourly"]["precipitation"] = [0.0]
    assert "distinta cantidad" in validate_location(loc, VARS)


def test_validate_location_api_error_and_garbage():
    assert "bad" in validate_location({"error": True, "reason": "bad"}, VARS)
    assert validate_location({"hourly": {}}, VARS) == "La respuesta no trae hourly.time"
    assert validate_location("x", VARS) is not None
