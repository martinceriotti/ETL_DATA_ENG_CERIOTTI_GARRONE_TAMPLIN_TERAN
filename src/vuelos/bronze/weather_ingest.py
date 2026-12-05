"""Ingesta del clima horario de Open-Meteo (F2) a bronze.weather_hourly_raw.

1. Elige los N aeropuertos de origen con más vuelos (bronze.flights + bronze.airports).
2. Saltea los que ya están cargados para el mismo rango de fechas (caché: re-ejecutar o reparar
   una corrida no vuelve a gastar llamadas). force_refresh=True los vuelve a pedir.
3. Estima el costo y corta antes de llamar si supera el límite diario.
4. Pide el clima en grupos de coordenadas, regulando el ritmo por el límite por minuto y con
   reintentos ante 429/5xx. Cada grupo se escribe apenas llega: si la corrida falla a mitad,
   lo descargado no se pierde.
5. Guarda la respuesta JSON de cada aeropuerto tal como llega (una fila por aeropuerto y rango).
6. Lo que no pudo ingestarse va a bronze.ingest_rejects; la corrida queda en bronze.ingest_log.
   La tarea falla sólo por errores de la API; un aeropuerto sin coordenadas es un dato de la
   fuente (queda registrado, sin clima) y se trata en silver/gold.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from vuelos.bronze.audit import (
    REJECTS_SCHEMA,
    IngestError,
    IngestResult,
    append_log,
    ensure_audit_tables,
    replace_rejects,
)
from vuelos.bronze.weather_api import (
    Airport,
    MinuteBudget,
    WeatherApiError,
    build_request_params,
    check_daily_budget,
    chunked,
    estimate_call_weight,
    split_by_coordinates,
    split_locations,
    validate_location,
)
from vuelos.common.config import Settings
from vuelos.common.http import fetch_json
from vuelos.common.lineage import BATCH_ID, INGESTED_AT

WEATHER_TABLE = "weather_hourly_raw"
SOURCE_URL = "_source_url"

WEATHER_SCHEMA = StructType([
    StructField("airport_iata", StringType(), False),
    StructField("n_flights", LongType(), True),
    StructField("request_latitude", DoubleType(), False),
    StructField("request_longitude", DoubleType(), False),
    StructField("request_start_date", DateType(), False),
    StructField("request_end_date", DateType(), False),
    StructField("hourly_variables", StringType(), False),
    StructField("response_json", StringType(), False),
    StructField(SOURCE_URL, StringType(), False),
    StructField(INGESTED_AT, TimestampType(), False),
    StructField(BATCH_ID, StringType(), False),
])


def ensure_weather_table(spark: SparkSession, settings: Settings) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {settings.table("bronze", WEATHER_TABLE)} (
            airport_iata STRING NOT NULL COMMENT 'Código IATA del aeropuerto de origen',
            n_flights BIGINT COMMENT 'Vuelos con ese origen en bronze.flights (criterio del top N)',
            request_latitude DOUBLE NOT NULL COMMENT 'Latitud pedida (airports.csv)',
            request_longitude DOUBLE NOT NULL COMMENT 'Longitud pedida (airports.csv)',
            request_start_date DATE NOT NULL COMMENT 'Inicio del rango pedido',
            request_end_date DATE NOT NULL COMMENT 'Fin del rango pedido',
            hourly_variables STRING NOT NULL COMMENT 'Variables horarias pedidas, separadas por coma',
            response_json STRING NOT NULL COMMENT 'Respuesta de Open-Meteo para este aeropuerto, tal como llegó',
            {SOURCE_URL} STRING NOT NULL COMMENT 'URL completa del request',
            {INGESTED_AT} TIMESTAMP NOT NULL COMMENT 'Momento de la carga',
            {BATCH_ID} STRING NOT NULL COMMENT 'Lote (run id del Job o id manual)'
        ) COMMENT 'Clima horario ERA5 (Open-Meteo Historical Weather API) de los aeropuertos de origen con más vuelos. Una fila por aeropuerto y rango pedido. Fuente: Zippenfenig, P. (2023), Open-Meteo.com; datos ERA5 de Copernicus C3S.'
    """)


def rank_origin_airports(flights: DataFrame, airports: DataFrame, n: int) -> DataFrame:
    """Top N orígenes por cantidad de vuelos, con sus coordenadas (null si no las tiene).

    Sólo cuentan códigos IATA de 3 letras: en octubre flights.csv trae ids numéricos de
    5 dígitos, que no se pueden cruzar con airports.csv en bronze.
    """
    top = (
        flights.filter(F.col("ORIGIN_AIRPORT").rlike("^[A-Z]{3}$"))
        .groupBy(F.col("ORIGIN_AIRPORT").alias("iata"))
        .agg(F.count("*").alias("n_flights"))
        .orderBy(F.desc("n_flights"), F.asc("iata"))
        .limit(n)
    )
    coords = airports.select(
        F.col("IATA_CODE").alias("iata"),
        F.col("LATITUDE").cast("double").alias("latitude"),
        F.col("LONGITUDE").cast("double").alias("longitude"),
    )
    return top.join(coords, "iata", "left").orderBy(F.desc("n_flights"), F.asc("iata"))


def top_origin_airports(spark: SparkSession, settings: Settings) -> list[Airport]:
    df = rank_origin_airports(
        spark.table(settings.table("bronze", "flights")),
        spark.table(settings.table("bronze", "airports")),
        settings.top_n_airports,
    )
    return [Airport(r["iata"], r["n_flights"], r["latitude"], r["longitude"]) for r in df.collect()]


def _range_filter(settings: Settings) -> str:
    return (f"request_start_date = DATE'{settings.start_date.isoformat()}' "
            f"AND request_end_date = DATE'{settings.end_date.isoformat()}'")


def _reject_row(airport: Airport, reason: str, url: str, now: datetime, batch_id: str) -> tuple:
    raw = json.dumps({"iata": airport.iata, "n_flights": airport.n_flights,
                      "latitude": airport.latitude, "longitude": airport.longitude})
    return (WEATHER_TABLE, raw, reason[:4000], None, url, None, now, batch_id)


def ingest_weather(
    spark: SparkSession,
    settings: Settings,
    batch_id: str,
    *,
    force_refresh: bool = False,
    session: requests.Session | None = None,
) -> IngestResult:
    """Carga el clima de los N aeropuertos para [start_date, end_date]. Lanza IngestError si algo no cargó."""
    ensure_audit_tables(spark, settings)
    ensure_weather_table(spark, settings)
    target = settings.table("bronze", WEATHER_TABLE)
    started = datetime.now(timezone.utc)
    result = IngestResult(source=WEATHER_TABLE, status="FAILED", rows_loaded=0, rows_rejected=0)
    rejects: list[tuple] = []
    hourly_vars = list(settings.weather_hourly_vars)

    try:
        fetchable, no_coords = split_by_coordinates(top_origin_airports(spark, settings))
        rejects += [_reject_row(a, reason, settings.weather_api_url, started, batch_id) for a, reason in no_coords]

        iatas = [a.iata for a in fetchable]
        if force_refresh and iatas:
            in_list = ", ".join(f"'{i}'" for i in iatas)
            spark.sql(f"DELETE FROM {target} WHERE {_range_filter(settings)} AND airport_iata IN ({in_list})")
        cached = {r["airport_iata"] for r in
                  spark.table(target).filter(_range_filter(settings)).select("airport_iata").distinct().collect()}
        to_fetch = [a for a in fetchable if a.iata not in cached]
        print(f"Aeropuertos: {len(fetchable) + len(no_coords)} elegidos, {len(no_coords)} sin coordenadas, "
              f"{len(fetchable) - len(to_fetch)} ya cargados (caché), {len(to_fetch)} a pedir.")

        if to_fetch:
            total = estimate_call_weight(len(to_fetch), settings.start_date, settings.end_date, len(hourly_vars))
            check_daily_budget(total, settings.max_daily_api_weight)
            print(f"Costo estimado: {total:,.1f} de {settings.max_daily_api_weight:,} llamadas diarias.")

        budget = MinuteBudget(settings.max_minute_api_weight)
        http = session or requests.Session()
        for group in chunked(to_fetch, settings.weather_batch_size):
            params = build_request_params([(a.latitude, a.longitude) for a in group],
                                          settings.start_date, settings.end_date, hourly_vars)
            url = requests.Request("GET", settings.weather_api_url, params=params).prepare().url
            weight = estimate_call_weight(len(group), settings.start_date, settings.end_date, len(hourly_vars))
            waited = budget.acquire(weight)
            if waited:
                print(f"Esperé {waited:.0f} s por el límite por minuto.")
            now = datetime.now(timezone.utc)
            try:
                locations = split_locations(fetch_json(http, settings.weather_api_url, params), len(group))
            except WeatherApiError as exc:
                rejects += [_reject_row(a, f"WeatherApiError: {exc}", url, now, batch_id) for a in group]
                continue

            rows = []
            for airport, location in zip(group, locations):
                problem = validate_location(location, hourly_vars)
                if problem:
                    rejects.append(_reject_row(airport, problem, url, now, batch_id))
                    continue
                rows.append((airport.iata, airport.n_flights, airport.latitude, airport.longitude,
                             settings.start_date, settings.end_date, ",".join(hourly_vars),
                             json.dumps(location, separators=(",", ":")), url, now, batch_id))
            if rows:
                spark.createDataFrame(rows, WEATHER_SCHEMA).write.format("delta").mode("append").saveAsTable(target)
                result.rows_loaded += len(rows)

        result.rows_rejected = len(rejects)
        api_failures = len(rejects) - len(no_coords)
        if api_failures:
            result.error = (f"{api_failures} aeropuertos sin clima por errores de la API; "
                            "detalle en bronze.ingest_rejects. Re-ejecutar pide sólo los faltantes.")
        else:
            result.status = "SUCCESS"
    except Exception as exc:
        result.error = f"{type(exc).__name__}: {exc}"[:4000]
        result.rows_rejected = len(rejects)

    replace_rejects(spark, settings, WEATHER_TABLE, spark.createDataFrame(rejects, REJECTS_SCHEMA))
    append_log(spark, settings, batch_id=batch_id, result=result, source_file=settings.weather_api_url,
               target_table=target, started_at=started, finished_at=datetime.now(timezone.utc))
    if result.status != "SUCCESS":
        raise IngestError(f"Ingesta de clima incompleta (lote {batch_id}): {result.error}")
    return result
