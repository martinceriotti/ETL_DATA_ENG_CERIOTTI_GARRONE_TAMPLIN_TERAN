from datetime import date

import pytest

from vuelos.bronze.weather_api import build_request_params, estimate_call_weight

Y_START, Y_END = date(2015, 1, 1), date(2015, 12, 31)


def test_weight_matches_consigna_example_one_airport():
    assert estimate_call_weight(1, Y_START, Y_END, 6) == pytest.approx(15.6, abs=0.1)


def test_weight_matches_consigna_example_fifty_airports():
    assert estimate_call_weight(50, Y_START, Y_END, 6) == pytest.approx(780, abs=5)


def test_weight_rejects_inverted_range():
    with pytest.raises(ValueError):
        estimate_call_weight(1, Y_END, Y_START, 6)


def test_build_params_multiple_coords():
    params = build_request_params([(33.64, -84.43), (41.98, -87.90)], Y_START, Y_END, ["temperature_2m", "precipitation"])
    assert params["latitude"] == "33.6400,41.9800"
    assert params["longitude"] == "-84.4300,-87.9000"
    assert params["hourly"] == "temperature_2m,precipitation"
    assert params["start_date"] == "2015-01-01"
    assert params["timezone"] == "auto"
