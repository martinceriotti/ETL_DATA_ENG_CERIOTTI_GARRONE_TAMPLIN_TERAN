import pytest

pytestmark = pytest.mark.spark


def test_rank_origin_airports(spark):
    from vuelos.bronze.weather_ingest import rank_origin_airports

    flights = spark.createDataFrame(
        [("ATL",)] * 3 + [("ORD",)] * 2 + [("ECP",)] * 2 + [("10397",)] * 10 + [("SFO",)],
        "ORIGIN_AIRPORT string",
    )
    airports = spark.createDataFrame(
        [("ATL", "33.64", "-84.43"), ("ORD", "41.98", "-87.90"), ("ECP", None, None), ("SFO", "37.62", "-122.37")],
        "IATA_CODE string, LATITUDE string, LONGITUDE string",
    )
    rows = rank_origin_airports(flights, airports, 3).collect()

    # el id numérico de octubre (10397) no entra aunque tenga más vuelos
    assert [r["iata"] for r in rows] == ["ATL", "ECP", "ORD"]
    assert rows[0]["n_flights"] == 3 and rows[0]["latitude"] == pytest.approx(33.64)
    assert rows[1]["latitude"] is None  # sin coordenadas: se conserva y se rechaza después
