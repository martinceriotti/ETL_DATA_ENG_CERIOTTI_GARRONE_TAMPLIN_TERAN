import datetime as dt

import pytest

pytestmark = pytest.mark.spark

FLIGHT_SCHEMA = (
    "flight_id long, flight_date date, day int, airline_iata string, origin_airport string, "
    "destination_airport string, scheduled_departure_ts timestamp_ntz, scheduled_arrival_hhmm int, "
    "arrival_delay_min int, is_cancelled boolean, is_diverted boolean"
)
WEATHER_SCHEMA = (
    "airport_iata string, obs_time timestamp_ntz, temperature_2m double, precipitation double, snowfall double, "
    "wind_speed_10m double, wind_gusts_10m double, cloud_cover double"
)


def test_weather_key_col_matches_pure_rules(spark):
    from pyspark.sql import functions as F

    from vuelos.gold import weather_categories as wc
    from vuelos.gold.transforms import precipitation_category_col, weather_key_col, wind_category_col

    cases = [(0.0, 5.0, 0.0), (1.0, 25.0, 0.0), (5.0, 45.0, 0.3), (9.0, 10.0, 0.0), (None, 10.0, 0.0)]
    df = spark.createDataFrame(cases, "p double, w double, s double")
    p, w = precipitation_category_col(F.col("p")), wind_category_col(F.col("w"))
    snow = F.when(F.col("s").isNotNull(), F.col("s") > 0)
    got = [r[0] for r in df.select(weather_key_col(p, w, snow)).collect()]
    expected = [wc.weather_key(wc.precipitation_category(a), wc.wind_category(b), wc.has_snow(c)) for a, b, c in cases]
    assert got == expected


def test_flights_with_weather_aligns_precipitation_to_next_hour(spark):
    from vuelos.gold.transforms import flights_with_weather

    flights = spark.createDataFrame([
        (1, dt.date(2015, 1, 1), 1, "AA", "ATL", "ORD", dt.datetime(2015, 1, 1, 14, 35), 1600, 20, False, False),
        (2, dt.date(2015, 1, 1), 1, "AA", "XXX", "ORD", dt.datetime(2015, 1, 1, 14, 35), 1600, 0, False, False),
    ], FLIGHT_SCHEMA)
    weather = spark.createDataFrame([
        ("ATL", dt.datetime(2015, 1, 1, 14), 10.0, 0.0, 0.0, 30.0, 45.0, 80.0),  # hora de salida
        ("ATL", dt.datetime(2015, 1, 1, 15), 11.0, 3.0, 0.0, 35.0, 50.0, 90.0),  # acumulado 14→15
    ], WEATHER_SCHEMA)
    rows = {r["flight_id"]: r for r in flights_with_weather(flights, weather).collect()}

    atl = rows[1]
    assert atl["origin_temperature_c"] == 10.0 and atl["origin_wind_speed_kmh"] == 30.0
    assert atl["origin_precipitation_mm"] == 3.0  # de obs_time 15:00
    assert atl["origin_precipitation_category"] == "Moderada" and atl["origin_wind_category"] == "Moderado"
    assert atl["weather_key"] == 320

    assert rows[2]["weather_key"] == -1 and rows[2]["origin_temperature_c"] is None


def test_dim_date_holidays_and_weekdays(spark):
    from vuelos.gold.transforms import build_dim_date

    holidays = spark.createDataFrame(
        [(dt.date(2015, 1, 1), "New Year's Day", True), (dt.date(2015, 1, 5), "Local Day", False),
         (dt.date(2015, 1, 19), "Martin Luther King, Jr. Day", True)],
        "holiday_date date, holiday_name string, is_nationwide boolean",
    )
    rows = {r["full_date"]: r for r in build_dim_date(spark, dt.date(2015, 1, 1), dt.date(2015, 1, 20), holidays).collect()}
    assert len(rows) == 20
    jan1 = rows[dt.date(2015, 1, 1)]
    assert jan1["date_key"] == 20150101 and jan1["day_of_week"] == 4 and jan1["is_holiday"]  # jueves
    assert rows[dt.date(2015, 1, 3)]["is_weekend"] and rows[dt.date(2015, 1, 3)]["day_of_week"] == 6
    assert not rows[dt.date(2015, 1, 5)]["is_holiday"]  # no nacional
    assert rows[dt.date(2015, 1, 10)]["days_to_next_holiday"] == 9
    assert rows[dt.date(2015, 1, 10)]["days_from_prev_holiday"] == 9
    assert rows[dt.date(2015, 1, 20)]["days_to_next_holiday"] is None


def test_historical_rates_exclude_same_day(spark):
    from vuelos.gold.transforms import historical_rates

    flights = spark.createDataFrame([
        (1, dt.date(2015, 1, 1), 1, "AA", "ATL", "ORD", None, 0, 30, False, False),   # tarde
        (2, dt.date(2015, 1, 1), 1, "AA", "ATL", "ORD", None, 0, 0, False, False),    # a tiempo
        (3, dt.date(2015, 1, 2), 2, "AA", "ATL", "ORD", None, 0, 60, False, False),   # tarde (mismo día que se evalúa)
        (4, dt.date(2015, 1, 2), 2, "AA", "ATL", "ORD", None, 0, None, True, False),  # cancelado: no cuenta
        (5, dt.date(2015, 1, 5), 5, "AA", "ATL", "ORD", None, 0, 0, False, False),
    ], FLIGHT_SCHEMA)
    rows = {r["flight_date"]: r for r in historical_rates(flights, ["airline_iata"], "airline", 3).collect()}

    assert rows[dt.date(2015, 1, 1)]["airline_flights_hist"] == 0
    assert rows[dt.date(2015, 1, 1)]["airline_delay_rate_hist"] is None
    # 2/1: sólo cuenta el 1/1 (no el propio día)
    assert rows[dt.date(2015, 1, 2)]["airline_flights_hist"] == 2
    assert rows[dt.date(2015, 1, 2)]["airline_delay_rate_hist"] == pytest.approx(0.5)
    # 5/1 con ventana de 3 días: 2/1, 3/1, 4/1 → sólo el vuelo 3
    assert rows[dt.date(2015, 1, 5)]["airline_flights_hist"] == 1
    assert rows[dt.date(2015, 1, 5)]["airline_delay_rate_hist"] == pytest.approx(1.0)


def test_fact_uses_unknown_member_for_missing_dimensions(spark):
    from vuelos.gold.transforms import UNKNOWN_KEY, build_dim_airline, build_dim_airport, build_fact_flights

    airlines = spark.createDataFrame([("AA", "American")], "airline_iata string, airline_name string")
    airports = spark.createDataFrame(
        [("ATL", "Atlanta", "Atlanta", "GA", "USA", 33.6, -84.4)],
        "airport_iata string, airport_name string, city string, state string, country string, "
        "latitude double, longitude double",
    )
    weather_airports = spark.createDataFrame([("ATL",)], "airport_iata string")
    fw = spark.createDataFrame(
        [(1, dt.date(2015, 10, 1), "AA", "ATL", None, dt.datetime(2015, 10, 1, 8), 8, 100, "N1", 500, 90,
          None, None, None, None, None, None, True, False, "B", None, None, None, None, None,
          None, None, None, None, None, None, -1)],
        "flight_id long, flight_date date, airline_iata string, origin_airport string, destination_airport string, "
        "scheduled_departure_ts timestamp_ntz, scheduled_departure_hour int, flight_number int, tail_number string, "
        "distance_miles int, scheduled_time_min int, departure_delay_min int, arrival_delay_min int, "
        "taxi_out_min int, taxi_in_min int, air_time_min int, elapsed_time_min int, is_cancelled boolean, "
        "is_diverted boolean, cancellation_reason string, air_system_delay_min int, security_delay_min int, "
        "airline_delay_min int, late_aircraft_delay_min int, weather_delay_min int, origin_temperature_c double, "
        "origin_precipitation_mm double, origin_snowfall_cm double, origin_wind_speed_kmh double, "
        "origin_wind_gusts_kmh double, origin_cloud_cover_pct double, weather_key long",
    )
    row = build_fact_flights(fw, build_dim_airline(airlines), build_dim_airport(airports, weather_airports)).first()
    assert row["airline_key"] != UNKNOWN_KEY and row["origin_airport_key"] != UNKNOWN_KEY
    assert row["destination_airport_key"] == UNKNOWN_KEY  # id de octubre sin resolver
    assert row["date_key"] == 20151001
    assert row["is_cancelled"] == 1 and row["is_arr_delayed_15"] is None and row["is_dep_delayed_15"] is None
