from datetime import date

import pytest

from vuelos.common.config import load_settings


def test_defaults_merge_with_env():
    s = load_settings("dev")
    assert s.catalog
    assert s.start_date == date(2015, 1, 1)
    assert s.top_n_airports == 50
    assert s.bronze == f"{s.catalog}.bronze"
    assert "precipitation" in s.weather_hourly_vars


def test_overrides_from_job_params_are_strings():
    s = load_settings("dev", {"catalog": "otro", "start_date": "2015-03-01", "end_date": "2015-03-31", "top_n_airports": "10"})
    assert s.catalog == "otro"
    assert s.start_date == date(2015, 3, 1)
    assert s.top_n_airports == 10
    assert s.table("gold", "fact_flights") == "otro.gold.fact_flights"


def test_empty_overrides_are_ignored():
    assert load_settings("dev", {"catalog": ""}).catalog == load_settings("dev").catalog


def test_invalid_range_fails():
    with pytest.raises(ValueError):
        load_settings("dev", {"start_date": "2015-12-31", "end_date": "2015-01-01"})


def test_unknown_env_fails():
    with pytest.raises(ValueError):
        load_settings("staging")


def test_gold_readers_from_job_param_is_list():
    s = load_settings("dev", {"gold_readers": "profes@austral.edu.ar, 1234-abcd"})
    assert s.gold_readers == ("profes@austral.edu.ar", "1234-abcd")
    assert load_settings("prod").gold_readers == ()
    assert len(load_settings("dev").gold_readers) == 1  # service principal de lectura
