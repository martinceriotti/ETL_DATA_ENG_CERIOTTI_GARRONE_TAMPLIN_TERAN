from datetime import date

import pytest

from vuelos.gold import ml_spec
from vuelos.gold import weather_categories as wc
from vuelos.gold.queries import QUERIES


# --- categorías de clima ---------------------------------------------------

@pytest.mark.parametrize("mm, expected", [
    (None, wc.NO_DATA), (0.0, "Sin precipitación"), (0.09, "Sin precipitación"), (0.1, "Leve"),
    (2.49, "Leve"), (2.5, "Moderada"), (7.6, "Moderada"), (7.61, "Fuerte"),
])
def test_precipitation_category(mm, expected):
    assert wc.precipitation_category(mm) == expected


@pytest.mark.parametrize("kmh, expected", [
    (None, wc.NO_DATA), (0, "Calmo"), (19.9, "Calmo"), (20, "Moderado"), (39.9, "Moderado"), (40, "Fuerte"),
])
def test_wind_category(kmh, expected):
    assert wc.wind_category(kmh) == expected


def test_weather_key():
    assert wc.weather_key("Sin precipitación", "Calmo", False) == 110
    assert wc.weather_key("Fuerte", "Fuerte", True) == 431
    assert wc.weather_key(wc.NO_DATA, "Calmo", False) == wc.UNKNOWN_KEY
    assert wc.weather_key("Leve", "Calmo", None) == wc.UNKNOWN_KEY


def test_weather_members_complete_and_unique():
    members = wc.weather_members()
    keys = [m.weather_key for m in members]
    assert len(members) == 4 * 3 * 2 + 1
    assert len(set(keys)) == len(keys)
    assert wc.UNKNOWN_KEY in keys


# --- especificación de ML --------------------------------------------------

def test_spec_has_no_leakage():
    assert ml_spec.leakage_problems() == []


def test_leakage_detector_catches_forbidden_feature():
    bad = ml_spec.Column("departure_delay_min", "feature", "INT", "x", "flights.csv DEPARTURE_DELAY", ml_spec.BEFORE)
    assert ml_spec.leakage_problems([bad])


def test_leakage_detector_catches_derived_feature():
    bad = ml_spec.Column("taxi_ratio", "feature", "DOUBLE", "x", "derivada de TAXI_OUT", ml_spec.BEFORE)
    assert ml_spec.leakage_problems([bad])


def test_spec_shape():
    roles = [c.role for c in ml_spec.COLUMNS]
    assert roles.count("target") == 1 and roles.count("split") == 1
    assert len(set(ml_spec.COLUMN_NAMES)) == len(ml_spec.COLUMN_NAMES)
    assert not set(ml_spec.FEATURES) & ml_spec.FORBIDDEN_SOURCE_COLUMNS
    assert all(c.description and c.source and c.availability for c in ml_spec.COLUMNS)


def test_split_is_temporal():
    v, t = date(2015, 9, 1), date(2015, 11, 1)
    assert ml_spec.split_for(date(2015, 8, 31), v, t) == ml_spec.TRAIN
    assert ml_spec.split_for(date(2015, 9, 1), v, t) == ml_spec.VALIDATION
    assert ml_spec.split_for(date(2015, 10, 31), v, t) == ml_spec.VALIDATION
    assert ml_spec.split_for(date(2015, 11, 1), v, t) == ml_spec.TEST


def test_column_comment_mentions_availability():
    c = next(c for c in ml_spec.COLUMNS if c.name == "airline_delay_rate_hist")
    assert ml_spec.BEFORE_HISTORY in ml_spec.column_comment(c)


# --- consultas -------------------------------------------------------------

@pytest.mark.parametrize("build_sql", QUERIES.values())
def test_queries_only_use_gold_star(build_sql):
    sql = build_sql("cat.gold")
    assert "cat.gold.fact_flights" in sql
    assert "silver" not in sql
