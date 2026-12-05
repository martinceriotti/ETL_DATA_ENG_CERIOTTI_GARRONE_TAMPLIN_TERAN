import datetime as dt
import json

import pytest

pytestmark = pytest.mark.spark

FLIGHT_COLS = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME",
    "DEPARTURE_DELAY", "TAXI_OUT", "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME",
    "AIR_TIME", "DISTANCE", "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME",
    "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "CANCELLATION_REASON", "AIR_SYSTEM_DELAY",
    "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
    "_source_file", "_ingested_at", "_batch_id",
]


def flight(month, day, airline, number, origin, dest, sched_dep, distance, cancelled="0", arr_delay="5"):
    row = dict.fromkeys(FLIGHT_COLS)
    row.update(YEAR="2015", MONTH=str(month), DAY=str(day), DAY_OF_WEEK="4", AIRLINE=airline,
               FLIGHT_NUMBER=str(number), TAIL_NUMBER="N1", ORIGIN_AIRPORT=origin, DESTINATION_AIRPORT=dest,
               SCHEDULED_DEPARTURE=sched_dep, SCHEDULED_ARRIVAL="1200", DISTANCE=str(distance),
               DIVERTED="0", CANCELLED=cancelled, ARRIVAL_DELAY=None if cancelled == "1" else arr_delay,
               _source_file="flights.csv", _ingested_at=dt.datetime(2026, 1, 1), _batch_id="b")
    return tuple(row[c] for c in FLIGHT_COLS)


@pytest.fixture
def flights_raw(spark):
    schema = ", ".join(f"{c} string" for c in FLIGHT_COLS[:-2]) + ", _ingested_at timestamp, _batch_id string"
    rows = [
        # rutas con IATA en septiembre y noviembre
        flight(9, 1, "AA", 100, "ATL", "ORD", "0830", 606),
        flight(11, 1, "AA", 100, "ATL", "ORD", "0830", 606),
        flight(9, 1, "DL", 200, "ORD", "SFO", "1000", 1846),
        # octubre con ids numéricos: 10397 = ATL, 13930 = ORD, 14771 = SFO
        flight(10, 1, "AA", 100, "10397", "13930", "0830", 606),
        flight(10, 2, "DL", 200, "13930", "14771", "2400", 1846),
        # id sin ninguna firma coincidente
        flight(10, 3, "UA", 999, "99999", "10397", "0005", 1234, cancelled="1"),
    ]
    return spark.createDataFrame(rows, schema)


def test_hhmm_to_minutes(spark):
    from vuelos.silver.transforms import hhmm_to_minutes

    df = spark.createDataFrame([("0005",), ("1230",), ("2400",), ("2360",), ("2500",), ("abc",), (None,)], "v string")
    got = [r[0] for r in df.select(hhmm_to_minutes(df["v"])).collect()]
    assert got == [5, 750, 1440, None, None, None, None]


def test_airport_code_map(flights_raw):
    from vuelos.silver.transforms import build_airport_code_map

    rows = {r["airport_id"]: r for r in build_airport_code_map(flights_raw).collect()}
    assert rows["10397"]["airport_iata"] == "ATL" and rows["10397"]["status"] == "RESOLVED"
    assert rows["13930"]["airport_iata"] == "ORD" and rows["13930"]["status"] == "RESOLVED"
    assert rows["14771"]["airport_iata"] == "SFO"
    assert rows["99999"]["status"] == "NO_MATCH" and rows["99999"]["airport_iata"] is None


def test_conform_flights(flights_raw):
    from vuelos.silver.transforms import build_airport_code_map, conform_flights

    df = conform_flights(flights_raw, build_airport_code_map(flights_raw))
    rows = df.collect()
    by_key = {(r["month"], r["airline_iata"]): r for r in rows}

    oct_aa = by_key[(10, "AA")]
    assert (oct_aa["origin_airport"], oct_aa["destination_airport"]) == ("ATL", "ORD")
    assert oct_aa["origin_code_status"] == "MAPPED" and oct_aa["origin_airport_raw"] == "10397"
    assert oct_aa["scheduled_departure_ts"] == dt.datetime(2015, 10, 1, 8, 30)
    assert oct_aa["scheduled_departure_hour"] == 8

    # 2400 = medianoche al final del día → 00:00 del día siguiente
    oct_dl = by_key[(10, "DL")]
    assert oct_dl["scheduled_departure_ts"] == dt.datetime(2015, 10, 3, 0, 0)

    unresolved = by_key[(10, "UA")]
    assert unresolved["origin_airport"] is None and unresolved["origin_code_status"] == "UNRESOLVED"
    assert unresolved["destination_airport"] == "ATL" and unresolved["is_cancelled"] is True

    sep = by_key[(9, "AA")]
    assert sep["origin_code_status"] == "IATA" and sep["flight_date"] == dt.date(2015, 9, 1)
    assert sep["distance_miles"] == 606 and sep["arrival_delay_min"] == 5

    assert len({r["flight_id"] for r in rows}) == len(rows)


def test_explode_weather_keeps_latest_load(spark):
    from vuelos.silver.transforms import explode_weather

    def response(temp):
        return json.dumps({"latitude": 33.6, "longitude": -84.4, "elevation": 300.0, "utc_offset_seconds": -18000,
                           "timezone": "America/New_York",
                           "hourly": {"time": ["2015-01-01T00:00", "2015-01-01T01:00"],
                                      "temperature_2m": [temp, temp + 1], "precipitation": [0.0, 0.4]}})

    raw = spark.createDataFrame(
        [("ATL", response(5.0), dt.datetime(2026, 1, 1), "old"),
         ("ATL", response(9.0), dt.datetime(2026, 1, 2), "new")],
        "airport_iata string, response_json string, _ingested_at timestamp, _batch_id string",
    )
    rows = sorted(explode_weather(raw, ["temperature_2m", "precipitation"]).collect(), key=lambda r: r["obs_time"])
    assert [r["obs_time"] for r in rows] == [dt.datetime(2015, 1, 1, 0), dt.datetime(2015, 1, 1, 1)]
    assert [r["temperature_2m"] for r in rows] == [9.0, 10.0]
    assert rows[1]["precipitation"] == 0.4 and rows[1]["obs_hour"] == 1
    assert all(r["_batch_id"] == "new" and r["timezone"] == "America/New_York" for r in rows)


def test_explode_holidays_merges_duplicates(spark):
    from vuelos.silver.transforms import explode_holidays

    payload = json.dumps([
        {"date": "2015-01-01", "localName": "New Year's Day", "name": "New Year's Day", "countryCode": "US",
         "global": True, "counties": None, "types": ["Public"]},
        {"date": "2015-04-03", "localName": "Good Friday", "name": "Good Friday", "countryCode": "US",
         "global": False, "counties": ["US-TX"], "types": ["Optional"]},
        {"date": "2015-04-03", "localName": "Good Friday", "name": "Good Friday", "countryCode": "US",
         "global": False, "counties": ["US-CT"], "types": ["Public"]},
    ])
    raw = spark.createDataFrame([(2015, payload, dt.datetime(2026, 1, 1), "b")],
                                "year int, response_json string, _ingested_at timestamp, _batch_id string")
    rows = {r["holiday_name"]: r for r in explode_holidays(raw).collect()}
    assert len(rows) == 2
    assert rows["New Year's Day"]["is_nationwide"] is True
    assert rows["Good Friday"]["counties"] == ["US-CT", "US-TX"]
    assert rows["Good Friday"]["types"] == ["Optional", "Public"]
