"""Construcción de las tablas silver y sus controles de calidad.

Tres unidades independientes (una tarea del Job cada una):
- build_flights: airlines, airports, airport_code_map y flights.
- build_weather: weather_hourly.
- build_holidays: holidays.

Re-ejecución: flights y weather_hourly reemplazan sólo el rango [start_date, end_date]; las tablas
chicas se reconstruyen completas. Los controles se evalúan sobre lo escrito y quedan en
silver.dq_results; si falla uno de severidad error, la tarea falla y gold no corre.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vuelos.common.config import Settings
from vuelos.common.quality import ERROR, WARN, CheckResult
from vuelos.silver.dq import count_conditions, count_duplicate_keys, count_orphans, record_and_enforce
from vuelos.silver.transforms import (
    CODE_UNRESOLVED,
    build_airport_code_map,
    conform_airlines,
    conform_airports,
    conform_flights,
    explode_holidays,
    explode_weather,
)


# --- escritura ------------------------------------------------------------

def _comment(spark: SparkSession, table: str, comment: str) -> None:
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")


def overwrite_table(spark: SparkSession, df: DataFrame, table: str, comment: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    _comment(spark, table, comment)


def overwrite_range(spark: SparkSession, df: DataFrame, table: str, predicate: str, comment: str) -> None:
    """Reemplaza sólo las filas que cumplen el predicado (el rango procesado); crea la tabla si no existe."""
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(table):
        writer = writer.option("replaceWhere", predicate)
    writer.saveAsTable(table)
    _comment(spark, table, comment)


def _date_range(settings: Settings, column: str) -> str:
    return f"{column} BETWEEN DATE'{settings.start_date.isoformat()}' AND DATE'{settings.end_date.isoformat()}'"


# --- vuelos y referencias -------------------------------------------------

def build_flights(spark: SparkSession, settings: Settings, batch_id: str) -> list[CheckResult]:
    t = lambda name: settings.table("silver", name)  # noqa: E731
    bronze_flights = spark.table(settings.table("bronze", "flights"))

    overwrite_table(spark, conform_airlines(spark.table(settings.table("bronze", "airlines"))), t("airlines"),
                    "Aerolíneas conformadas. Clave: airline_iata.")
    overwrite_table(spark, conform_airports(spark.table(settings.table("bronze", "airports"))), t("airports"),
                    "Aeropuertos conformados con coordenadas DOUBLE. Clave: airport_iata.")
    overwrite_table(spark, build_airport_code_map(bronze_flights), t("airport_code_map"),
                    "Mapeo inferido id numérico (octubre en flights.csv) → IATA, por votos de firmas de vuelo "
                    "(aerolínea, número, distancia). Sólo status = RESOLVED se usa en silver.flights.")

    in_range = _date_range(settings, "flight_date")
    flights = conform_flights(bronze_flights, spark.table(t("airport_code_map"))).filter(in_range)
    overwrite_range(spark, flights, t("flights"), in_range,
                    "Vuelos domésticos 2015 tipados, con aeropuertos en IATA (octubre mapeado), salida "
                    "programada en hora local (TIMESTAMP_NTZ) y clave flight_id. Incluye cancelados y desviados.")

    return _check_flights(spark, settings, bronze_flights)


def _check_flights(spark: SparkSession, settings: Settings, bronze_flights: DataFrame) -> list[CheckResult]:
    t = lambda name: settings.table("silver", name)  # noqa: E731
    airlines, airports = spark.table(t("airlines")), spark.table(t("airports"))
    flights = spark.table(t("flights")).filter(_date_range(settings, "flight_date"))
    code_map = spark.table(t("airport_code_map"))
    tol = settings.dq_max_unresolved_ratio
    results: list[CheckResult] = []

    a = count_conditions(airlines, {})
    results.append(CheckResult("airlines", "pk_unique_not_null", ERROR,
                               count_duplicate_keys(airlines, ["airline_iata"]), a["_total"]))

    ap = count_conditions(airports, {
        "missing_coords": F.col("latitude").isNull() | F.col("longitude").isNull(),
        "coords_out_of_range": (F.abs("latitude") > 90) | (F.abs("longitude") > 180),
    })
    results += [
        CheckResult("airports", "pk_unique_not_null", ERROR,
                    count_duplicate_keys(airports, ["airport_iata"]), ap["_total"]),
        CheckResult("airports", "missing_coordinates", WARN, ap["missing_coords"], ap["_total"]),
        CheckResult("airports", "coordinates_in_range", ERROR, ap["coords_out_of_range"], ap["_total"]),
    ]

    cm = count_conditions(code_map, {"not_resolved": F.col("status") != "RESOLVED"})
    results.append(CheckResult("airport_code_map", "ids_not_resolved", WARN, cm["not_resolved"], cm["_total"]))

    bronze_date = F.make_date(F.col("YEAR").cast("int"), F.col("MONTH").cast("int"), F.col("DAY").cast("int"))
    bronze_in_range = bronze_flights.filter(
        bronze_date.between(F.lit(settings.start_date), F.lit(settings.end_date))).count()

    f = count_conditions(flights, {
        "no_departure_ts": F.col("scheduled_departure_ts").isNull(),
        "origin_unresolved": F.col("origin_code_status") == CODE_UNRESOLVED,
        "dest_unresolved": F.col("destination_code_status") == CODE_UNRESOLVED,
        "cancelled_with_arrival": F.col("is_cancelled") & F.col("arrival_delay_min").isNotNull(),
        "completed_without_arrival": ~F.col("is_cancelled") & ~F.col("is_diverted")
                                     & F.col("arrival_delay_min").isNull(),
        "bad_distance": F.col("distance_miles").isNull() | (F.col("distance_miles") <= 0),
    })
    n = f["_total"]
    results += [
        CheckResult("flights", "row_count_matches_bronze", ERROR, abs(n - bronze_in_range), bronze_in_range),
        CheckResult("flights", "flight_id_unique", ERROR, count_duplicate_keys(flights, ["flight_id"]), n),
        CheckResult("flights", "scheduled_departure_valid", ERROR, f["no_departure_ts"], n),
        CheckResult("flights", "distance_positive", ERROR, f["bad_distance"], n),
        CheckResult("flights", "airline_in_airlines", ERROR,
                    count_orphans(flights, "airline_iata", airlines, "airline_iata"), n),
        CheckResult("flights", "origin_code_resolved", ERROR, f["origin_unresolved"], n, tol),
        CheckResult("flights", "destination_code_resolved", ERROR, f["dest_unresolved"], n, tol),
        CheckResult("flights", "origin_in_airports", ERROR,
                    count_orphans(flights, "origin_airport", airports, "airport_iata"), n, tol),
        CheckResult("flights", "destination_in_airports", ERROR,
                    count_orphans(flights, "destination_airport", airports, "airport_iata"), n, tol),
        CheckResult("flights", "cancelled_without_arrival_delay", WARN, f["cancelled_with_arrival"], n),
        CheckResult("flights", "completed_with_arrival_delay", WARN, f["completed_without_arrival"], n),
    ]
    return results


# --- clima ----------------------------------------------------------------

def build_weather(spark: SparkSession, settings: Settings, batch_id: str) -> list[CheckResult]:
    target = settings.table("silver", "weather_hourly")
    in_range = _date_range(settings, "obs_date")
    weather = explode_weather(spark.table(settings.table("bronze", "weather_hourly_raw")),
                              settings.weather_hourly_vars).filter(in_range)
    overwrite_range(spark, weather, target, in_range,
                    "Clima horario ERA5 por aeropuerto y hora local (TIMESTAMP_NTZ). precipitation y snowfall "
                    "son el acumulado de la hora anterior a obs_time. Clave: (airport_iata, obs_time).")
    return _check_weather(spark, settings)


def _check_weather(spark: SparkSession, settings: Settings) -> list[CheckResult]:
    weather = spark.table(settings.table("silver", "weather_hourly")).filter(_date_range(settings, "obs_date"))
    airports = spark.table(settings.table("silver", "airports"))
    vars_ = settings.weather_hourly_vars

    any_null = F.lit(False)
    for v in vars_:
        any_null = any_null | F.col(v).isNull()
    w = count_conditions(weather, {"null_vars": any_null})

    expected_hours = ((settings.end_date - settings.start_date).days + 1) * 24
    per_airport = weather.groupBy("airport_iata").count()
    n_airports = per_airport.count()
    # tolerancia de ±2 h por los cambios de horario de verano (horas locales que faltan o se repiten)
    incomplete = per_airport.filter(F.abs(F.col("count") - expected_hours) > 2).count()

    return [
        CheckResult("weather_hourly", "pk_unique_not_null", ERROR,
                    count_duplicate_keys(weather, ["airport_iata", "obs_time"]), w["_total"]),
        CheckResult("weather_hourly", "variables_not_null", WARN, w["null_vars"], w["_total"]),
        CheckResult("weather_hourly", "airports_with_complete_hours", WARN, incomplete, n_airports),
        CheckResult("weather_hourly", "airport_in_airports", ERROR,
                    count_orphans(weather, "airport_iata", airports, "airport_iata"), w["_total"]),
    ]


# --- feriados -------------------------------------------------------------

def build_holidays(spark: SparkSession, settings: Settings, batch_id: str) -> list[CheckResult]:
    target = settings.table("silver", "holidays")
    overwrite_table(spark, explode_holidays(spark.table(settings.table("bronze", "holidays_raw"))), target,
                    "Feriados públicos de EE.UU. (Nager.Date). is_nationwide = se observa en todo el país. "
                    "Clave: (holiday_date, holiday_name).")
    holidays = spark.table(target)
    h = count_conditions(holidays, {})
    return [CheckResult("holidays", "pk_unique_not_null", ERROR,
                        count_duplicate_keys(holidays, ["holiday_date", "holiday_name"]), h["_total"])]


BUILDERS = {"flights": build_flights, "weather": build_weather, "holidays": build_holidays}


def run(spark: SparkSession, settings: Settings, batch_id: str, unit: str) -> list[CheckResult]:
    if unit not in BUILDERS:
        raise ValueError(f"Unidad desconocida '{unit}'. Opciones: {sorted(BUILDERS)}")
    results = BUILDERS[unit](spark, settings, batch_id)
    record_and_enforce(spark, settings, batch_id, results)
    return results
