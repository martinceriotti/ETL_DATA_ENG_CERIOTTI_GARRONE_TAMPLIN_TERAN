"""Construcción de gold y sus controles.

- build_star (Gold A): dim_date, dim_airline, dim_airport, dim_weather y fact_flights.
- build_ml (Gold B): ml_flight_delay_training, ml_data_dictionary y ml_row_accounting. Depende de dim_date.

fact_flights y ml_flight_delay_training reemplazan sólo [start_date, end_date]; las dimensiones se
reconstruyen completas. Los controles quedan en silver.dq_results con table_name 'gold.<tabla>'.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vuelos.common.config import Settings
from vuelos.common.delta import comment_columns, date_range, overwrite_range, overwrite_table
from vuelos.common.quality import ERROR, WARN, CheckResult
from vuelos.gold import ml_spec
from vuelos.gold.transforms import (
    UNKNOWN_KEY,
    build_dim_airline,
    build_dim_airport,
    build_dim_date,
    build_dim_weather,
    build_fact_flights,
    build_ml_training,
    flights_with_weather,
    ml_row_accounting,
)
from vuelos.silver.dq import count_conditions, count_duplicate_keys, count_orphans, record_and_enforce

AVAILABLE_BEFORE = "Disponible antes de la salida."
AVAILABLE_AFTER = "Se conoce después de la salida/llegada."

STAR_COLUMN_COMMENTS: dict[str, dict[str, str]] = {
    "dim_date": {
        "date_key": "Clave natural yyyymmdd.",
        "full_date": "Fecha.",
        "day_of_week": "Día de la semana ISO (1 = lunes … 7 = domingo).",
        "is_weekend": "Sábado o domingo.",
        "is_holiday": "Feriado nacional de EE.UU. (Nager.Date, global = true).",
        "holiday_name": "Nombre del feriado nacional, si corresponde.",
        "days_to_next_holiday": "Días hasta el próximo feriado nacional (0 = es feriado; nulo si no hay otro en el período).",
        "days_from_prev_holiday": "Días desde el feriado nacional anterior (0 = es feriado; nulo si no hubo uno en el período).",
    },
    "dim_airline": {
        "airline_key": "Clave sustituta (hash estable del IATA); -1 = desconocida.",
        "airline_iata": "Código IATA de la aerolínea.",
        "airline_name": "Nombre de la aerolínea.",
    },
    "dim_airport": {
        "airport_key": "Clave sustituta (hash estable del IATA); -1 = desconocido (id de octubre sin resolver).",
        "airport_iata": "Código IATA del aeropuerto.",
        "latitude": "Latitud (airports.csv).",
        "longitude": "Longitud (airports.csv).",
        "has_weather": "El aeropuerto está entre los orígenes con clima (top N por vuelos).",
    },
    "dim_weather": {
        "weather_key": "100·precipitación + 10·viento + nieve (índices de categoría); -1 = sin dato.",
        "precipitation_category": "Sin precipitación (< 0,1 mm/h), Leve (< 2,5), Moderada (2,5–7,6), Fuerte (> 7,6). AMS.",
        "precipitation_order": "Orden de la categoría de precipitación para ordenar resultados.",
        "wind_category": "Calmo (< 20 km/h), Moderado (20–40), Fuerte (>= 40). Viento a 10 m.",
        "wind_order": "Orden de la categoría de viento para ordenar resultados.",
        "has_snow": "Hubo nieve en la hora que contiene la salida.",
    },
    "fact_flights": {
        "flight_id": "Clave del vuelo programado (grano de la tabla).",
        "date_key": "FK a dim_date (fecha programada).",
        "airline_key": "FK a dim_airline.",
        "origin_airport_key": "FK a dim_airport (rol origen).",
        "destination_airport_key": "FK a dim_airport (rol destino).",
        "weather_key": "FK a dim_weather: clima en el origen en la hora de salida; -1 = sin dato.",
        "scheduled_departure_ts": "Salida programada, hora local del origen. " + AVAILABLE_BEFORE,
        "departure_delay_min": "Retraso de salida en minutos (negativo = adelantado). " + AVAILABLE_AFTER,
        "arrival_delay_min": "Retraso de llegada en minutos. " + AVAILABLE_AFTER,
        "is_dep_delayed_15": "1 si salió con 15+ min de retraso; nulo si no salió. " + AVAILABLE_AFTER,
        "is_arr_delayed_15": "1 si llegó con 15+ min de retraso; nulo si fue cancelado o desviado. " + AVAILABLE_AFTER,
        "is_cancelled": "1 si fue cancelado. " + AVAILABLE_AFTER,
        "is_diverted": "1 si fue desviado. " + AVAILABLE_AFTER,
        "cancellation_reason": "A aerolínea, B clima, C sistema aéreo nacional, D seguridad. " + AVAILABLE_AFTER,
        "origin_precipitation_mm": "Precipitación en la hora que contiene la salida (obs_time = hora + 1).",
        "origin_snowfall_cm": "Nieve en la hora que contiene la salida (obs_time = hora + 1).",
        "origin_temperature_c": "Temperatura a 2 m en la hora de salida.",
        "origin_wind_speed_kmh": "Viento a 10 m en la hora de salida.",
    },
}

STAR_TABLE_COMMENTS = {
    "dim_date": "Dimensión fecha del período de vuelos, con feriados nacionales.",
    "dim_airline": "Dimensión aerolínea. Incluye miembro desconocido (-1).",
    "dim_airport": "Dimensión aeropuerto (rol origen y destino). Incluye miembro desconocido (-1).",
    "dim_weather": "Dimensión de condiciones climáticas categorizadas al momento de la salida. -1 = sin dato.",
    "fact_flights": "Hechos de vuelos programados (un vuelo por fila), incluidos cancelados y desviados, "
                    "con medidas de puntualidad y FKs a todas las dimensiones.",
}


def _t(settings: Settings, name: str) -> str:
    return settings.table("gold", name)


def _silver_flights_in_range(spark: SparkSession, settings: Settings) -> DataFrame:
    return spark.table(settings.table("silver", "flights")).filter(date_range(settings, "flight_date"))


def _flights_with_weather(spark: SparkSession, settings: Settings) -> DataFrame:
    return flights_with_weather(_silver_flights_in_range(spark, settings),
                                spark.table(settings.table("silver", "weather_hourly")))


def grant_readers(spark: SparkSession, settings: Settings) -> None:
    """Lectura sobre gold para cada principal de gold_readers (usuario, grupo o Application ID de un SP)."""
    if not settings.gold_readers:
        print("gold_readers vacío: no se otorgan permisos de lectura.")
        return
    for who in settings.gold_readers:
        spark.sql(f"GRANT USE CATALOG ON CATALOG {settings.catalog} TO `{who}`")
        spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {settings.gold} TO `{who}`")
        print(f"USE CATALOG + USE SCHEMA + SELECT sobre {settings.gold} otorgado a {who}.")


# --- Gold A ---------------------------------------------------------------

def build_star(spark: SparkSession, settings: Settings, batch_id: str) -> list[CheckResult]:
    silver_flights = spark.table(settings.table("silver", "flights"))
    bounds = silver_flights.agg(F.min("flight_date").alias("lo"), F.max("flight_date").alias("hi")).first()
    holidays_table = settings.table("silver", "holidays")
    holidays = spark.table(holidays_table) if spark.catalog.tableExists(holidays_table) else None

    dims = {
        "dim_date": build_dim_date(spark, bounds["lo"], bounds["hi"], holidays),
        "dim_airline": build_dim_airline(spark.table(settings.table("silver", "airlines"))),
        "dim_airport": build_dim_airport(spark.table(settings.table("silver", "airports")),
                                         spark.table(settings.table("silver", "weather_hourly"))),
        "dim_weather": build_dim_weather(spark),
    }
    for name, df in dims.items():
        overwrite_table(spark, df, _t(settings, name), STAR_TABLE_COMMENTS[name])

    fact = build_fact_flights(_flights_with_weather(spark, settings),
                              spark.table(_t(settings, "dim_airline")), spark.table(_t(settings, "dim_airport")))
    overwrite_range(spark, fact, _t(settings, "fact_flights"), date_range(settings, "flight_date"),
                    STAR_TABLE_COMMENTS["fact_flights"])

    for name, comments in STAR_COLUMN_COMMENTS.items():
        comment_columns(spark, _t(settings, name), comments)
    grant_readers(spark, settings)
    return _check_star(spark, settings)


def _check_star(spark: SparkSession, settings: Settings) -> list[CheckResult]:
    fact = spark.table(_t(settings, "fact_flights")).filter(date_range(settings, "flight_date"))
    dim = lambda n: spark.table(_t(settings, n))  # noqa: E731
    expected = _silver_flights_in_range(spark, settings).count()

    origins_with_weather = dim("dim_airport").filter("has_weather").select("airport_key")
    fact_weather_origin = fact.join(origins_with_weather.withColumnRenamed("airport_key", "origin_airport_key"),
                                    "origin_airport_key")
    c = count_conditions(fact, {
        "unknown_airline": F.col("airline_key") == UNKNOWN_KEY,
        "unknown_airport": (F.col("origin_airport_key") == UNKNOWN_KEY)
                           | (F.col("destination_airport_key") == UNKNOWN_KEY),
        "no_weather": F.col("weather_key") == UNKNOWN_KEY,
    })
    cw = count_conditions(fact_weather_origin, {"no_weather": F.col("weather_key") == UNKNOWN_KEY})
    n = c["_total"]
    fk = lambda col, d, k: CheckResult("gold.fact_flights", f"fk_{col}", ERROR,  # noqa: E731
                                       count_orphans(fact, col, dim(d), k), n)
    return [
        CheckResult("gold.fact_flights", "row_count_matches_silver", ERROR, abs(n - expected), expected),
        CheckResult("gold.fact_flights", "flight_id_unique", ERROR, count_duplicate_keys(fact, ["flight_id"]), n),
        fk("date_key", "dim_date", "date_key"),
        fk("airline_key", "dim_airline", "airline_key"),
        fk("origin_airport_key", "dim_airport", "airport_key"),
        fk("destination_airport_key", "dim_airport", "airport_key"),
        fk("weather_key", "dim_weather", "weather_key"),
        CheckResult("gold.fact_flights", "airline_known", WARN, c["unknown_airline"], n),
        CheckResult("gold.fact_flights", "airports_known", WARN, c["unknown_airport"], n),
        CheckResult("gold.fact_flights", "flights_with_weather", WARN, c["no_weather"], n),
        # en orígenes con clima casi todo vuelo debe encontrar su hora: si no, el join de clima está mal
        CheckResult("gold.fact_flights", "weather_join_in_top_origins", ERROR, cw["no_weather"], cw["_total"], 0.01),
        CheckResult("gold.dim_airline", "pk_unique", ERROR,
                    count_duplicate_keys(dim("dim_airline"), ["airline_key"]), dim("dim_airline").count()),
        CheckResult("gold.dim_airport", "pk_unique", ERROR,
                    count_duplicate_keys(dim("dim_airport"), ["airport_key"]), dim("dim_airport").count()),
    ]


# --- Gold B ---------------------------------------------------------------

def build_ml(spark: SparkSession, settings: Settings, batch_id: str) -> list[CheckResult]:
    problems = ml_spec.leakage_problems()
    if problems:  # control estático: corta antes de escribir
        raise ValueError("Fuga de información en la especificación de ML: " + "; ".join(problems))

    silver_flights = spark.table(settings.table("silver", "flights"))
    history_start = silver_flights.agg(F.min("flight_date")).first()[0]
    fw = _flights_with_weather(spark, settings)
    ml = build_ml_training(
        fw, spark.table(_t(settings, "dim_date")), silver_flights,
        history_days=settings.ml_history_days, history_start=history_start,
        validation_start=settings.ml_validation_start, test_start=settings.ml_test_start,
    )
    target = _t(settings, "ml_flight_delay_training")
    overwrite_range(spark, ml, target, date_range(settings, "flight_date"),
                    "Tabla de entrenamiento: una fila por vuelo completado con clima en el origen. Objetivo "
                    "label_arr_delay_15; predictoras disponibles antes de la salida programada; partición temporal "
                    "en split. Supuesto: pronóstico perfecto del clima en la hora de salida (datos de reanálisis).")
    comment_columns(spark, target, {c.name: ml_spec.column_comment(c) for c in ml_spec.COLUMNS})

    dictionary = spark.createDataFrame(
        [(c.name, c.role, c.dtype, c.description, c.source, c.availability) for c in ml_spec.COLUMNS],
        "column_name string, role string, data_type string, description string, source string, availability string",
    )
    overwrite_table(spark, dictionary, _t(settings, "ml_data_dictionary"),
                    "Diccionario de datos de ml_flight_delay_training: tipo, descripción, origen y momento de disponibilidad.")

    accounting = ml_row_accounting(fw).select(
        F.lit(batch_id).alias("batch_id"), F.lit(settings.start_date).alias("start_date"),
        F.lit(settings.end_date).alias("end_date"), "reason", "included", "rows")
    overwrite_table(spark, accounting, _t(settings, "ml_row_accounting"),
                    "Vuelos del rango que entran a la tabla de ML y excluidos por motivo (el primero que aplica).")
    return _check_ml(spark, settings)


def _check_ml(spark: SparkSession, settings: Settings) -> list[CheckResult]:
    ml = spark.table(_t(settings, "ml_flight_delay_training")).filter(date_range(settings, "flight_date"))
    included = (spark.table(_t(settings, "ml_row_accounting")).filter("included")
                .agg(F.sum("rows")).first()[0] or 0)
    c = count_conditions(ml, {
        "null_label": F.col("label_arr_delay_15").isNull(),
        "null_split": F.col("split").isNull(),
        "null_weather": F.col("origin_temperature_c").isNull() | F.col("origin_precipitation_mm").isNull(),
        "positive": F.col("label_arr_delay_15") == 1,
        "no_history": ~F.col("has_full_history"),
    })
    n = c["_total"]
    columns_ok = list(ml.columns) == list(ml_spec.COLUMN_NAMES)
    return [
        CheckResult("gold.ml_flight_delay_training", "no_leakage_columns", ERROR,
                    len(ml_spec.leakage_problems()) + len(set(ml.columns) & ml_spec.FORBIDDEN_SOURCE_COLUMNS), n),
        CheckResult("gold.ml_flight_delay_training", "columns_match_spec", ERROR, 0 if columns_ok else 1, 1),
        CheckResult("gold.ml_flight_delay_training", "row_count_matches_accounting", ERROR, abs(n - included), included),
        CheckResult("gold.ml_flight_delay_training", "flight_id_unique", ERROR,
                    count_duplicate_keys(ml, ["flight_id"]), n),
        CheckResult("gold.ml_flight_delay_training", "label_not_null", ERROR, c["null_label"], n),
        CheckResult("gold.ml_flight_delay_training", "split_not_null", ERROR, c["null_split"], n),
        CheckResult("gold.ml_flight_delay_training", "origin_weather_present", ERROR, c["null_weather"], n),
        # informativos: proporción de positivos (desbalance) y filas sin ventana histórica completa
        CheckResult("gold.ml_flight_delay_training", "positive_class_share", WARN, c["positive"], n, 1.0),
        CheckResult("gold.ml_flight_delay_training", "rows_without_full_history", WARN, c["no_history"], n, 1.0),
    ]


BUILDERS = {"star": build_star, "ml": build_ml}


def run(spark: SparkSession, settings: Settings, batch_id: str, unit: str) -> list[CheckResult]:
    if unit not in BUILDERS:
        raise ValueError(f"Unidad desconocida '{unit}'. Opciones: {sorted(BUILDERS)}")
    results = BUILDERS[unit](spark, settings, batch_id)
    record_and_enforce(spark, settings, batch_id, results)
    return results
