import pytest

from vuelos.bronze.csv_sources import AIRLINES, AIRPORTS, CSV_SOURCES, FLIGHTS, validate_header
from vuelos.common.lineage import resolve_batch_id


def test_sources_match_consigna():
    assert AIRLINES.columns == ("IATA_CODE", "AIRLINE")
    assert AIRPORTS.columns == ("IATA_CODE", "AIRPORT", "CITY", "STATE", "COUNTRY", "LATITUDE", "LONGITUDE")
    assert len(FLIGHTS.columns) == 31
    assert {s.name for s in CSV_SOURCES} == {"airlines", "airports", "flights"}


@pytest.mark.parametrize("source", CSV_SOURCES, ids=lambda s: s.name)
def test_columns_are_unique(source):
    assert len(set(source.columns)) == len(source.columns)


def test_header_ok():
    assert validate_header("IATA_CODE,AIRLINE\n", AIRLINES.columns) is None


def test_header_ok_with_bom_and_quotes():
    assert validate_header('﻿"IATA_CODE","AIRLINE"\r\n', AIRLINES.columns) is None


def test_header_missing_column():
    problem = validate_header("IATA_CODE\n", AIRLINES.columns)
    assert "AIRLINE" in problem and "Faltan" in problem


def test_header_unexpected_column():
    problem = validate_header("IATA_CODE,AIRLINE,EXTRA\n", AIRLINES.columns)
    assert "EXTRA" in problem


def test_header_wrong_order():
    assert "orden" in validate_header("AIRLINE,IATA_CODE\n", AIRLINES.columns)


def test_batch_id_uses_job_run_id():
    assert resolve_batch_id(" 123456 ") == "123456"


@pytest.mark.parametrize("value", [None, "", "  ", "{{job.run_id}}"])
def test_batch_id_generated_when_missing(value):
    batch = resolve_batch_id(value)
    assert batch.startswith("manual-") and len(batch) == len("manual-") + 12
