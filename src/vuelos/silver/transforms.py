"""Transformaciones bronze → silver. Funciones DataFrame → DataFrame, sin lectura ni escritura de tablas."""

from __future__ import annotations

from typing import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

IATA_REGEX = "^[A-Z]{3}$"
NUMERIC_ID_REGEX = "^[0-9]{5}$"

# Estado del código de aeropuerto en silver.flights
CODE_IATA = "IATA"  # venía como IATA en la fuente
CODE_MAPPED = "MAPPED"  # venía como id numérico (octubre) y se resolvió con silver.airport_code_map
CODE_UNRESOLVED = "UNRESOLVED"  # id numérico sin mapeo confiable

MIN_MAPPING_SHARE = 0.5  # el IATA elegido debe tener más de la mitad de los votos del id


# --- referencias ----------------------------------------------------------

def conform_airlines(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.upper(F.trim("IATA_CODE")).alias("airline_iata"),
        F.trim("AIRLINE").alias("airline_name"),
        "_ingested_at", "_batch_id",
    )


def conform_airports(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.upper(F.trim("IATA_CODE")).alias("airport_iata"),
        F.trim("AIRPORT").alias("airport_name"),
        F.trim("CITY").alias("city"),
        F.trim("STATE").alias("state"),
        F.trim("COUNTRY").alias("country"),
        F.col("LATITUDE").cast("double").alias("latitude"),
        F.col("LONGITUDE").cast("double").alias("longitude"),
        "_ingested_at", "_batch_id",
    )


# --- mapeo de ids numéricos de octubre ------------------------------------

def build_airport_code_map(flights_raw: DataFrame) -> DataFrame:
    """Infiere qué IATA corresponde a cada id numérico de 5 dígitos.

    En octubre flights.csv identifica los aeropuertos con ids numéricos. Una "firma" de vuelo
    (aerolínea, número de vuelo, distancia) suele repetirse todo el año sobre la misma ruta:
    se cruzan las firmas de los vuelos con ids numéricos con las de los vuelos con IATA y cada
    coincidencia es un voto id → IATA (por origen y por destino). Gana el IATA más votado si
    supera MIN_MAPPING_SHARE de los votos del id y ningún otro id reclama ese IATA con más votos.
    """
    key = ["AIRLINE", "FLIGHT_NUMBER", "DISTANCE"]
    numeric = (
        flights_raw
        .filter(F.col("ORIGIN_AIRPORT").rlike(NUMERIC_ID_REGEX) & F.col("DESTINATION_AIRPORT").rlike(NUMERIC_ID_REGEX))
        .select(*key, F.col("ORIGIN_AIRPORT").alias("o_id"), F.col("DESTINATION_AIRPORT").alias("d_id"))
        .distinct()
    )
    reference = (
        flights_raw
        .filter(F.col("ORIGIN_AIRPORT").rlike(IATA_REGEX) & F.col("DESTINATION_AIRPORT").rlike(IATA_REGEX))
        .select(*key, F.col("ORIGIN_AIRPORT").alias("o_iata"), F.col("DESTINATION_AIRPORT").alias("d_iata"))
        .distinct()
    )
    pairs = numeric.join(reference, key)
    votes = (
        pairs.select(F.col("o_id").alias("airport_id"), F.col("o_iata").alias("airport_iata"))
        .unionAll(pairs.select(F.col("d_id").alias("airport_id"), F.col("d_iata").alias("airport_iata")))
        .groupBy("airport_id", "airport_iata").agg(F.count("*").alias("votes"))
    )
    by_id = Window.partitionBy("airport_id")
    best = (
        votes
        .withColumn("total_votes", F.sum("votes").over(by_id))
        .withColumn("rn", F.row_number().over(by_id.orderBy(F.desc("votes"), F.asc("airport_iata"))))
        .filter("rn = 1").drop("rn")
        .withColumn("share", F.col("votes") / F.col("total_votes"))
    )
    by_iata = Window.partitionBy("airport_iata")
    best = best.withColumn(
        "iata_rank", F.row_number().over(by_iata.orderBy(F.desc("votes"), F.asc("airport_id")))
    )
    status = (
        F.when(F.col("share") <= MIN_MAPPING_SHARE, F.lit("AMBIGUOUS"))
        .when(F.col("iata_rank") > 1, F.lit("CONFLICT"))
        .otherwise(F.lit("RESOLVED"))
    )
    # ids numéricos sin ninguna coincidencia también quedan registrados
    all_ids = (
        numeric.select(F.col("o_id").alias("airport_id"))
        .union(numeric.select(F.col("d_id").alias("airport_id")))
        .distinct()
    )
    return (
        all_ids.join(best, "airport_id", "left")
        .select(
            "airport_id",
            "airport_iata",
            F.coalesce("votes", F.lit(0)).cast("long").alias("votes"),
            F.coalesce("total_votes", F.lit(0)).cast("long").alias("total_votes"),
            F.coalesce("share", F.lit(0.0)).alias("share"),
            F.when(F.col("airport_iata").isNull(), F.lit("NO_MATCH")).otherwise(status).alias("status"),
        )
    )


# --- vuelos ---------------------------------------------------------------

def hhmm_valid(c: Column) -> Column:
    """HHMM entre 0000 y 2400 (2400 = medianoche al final del día)."""
    v = c.cast("int")
    h, m = F.floor(v / 100), v % 100
    return v.isNotNull() & (h >= 0) & (m >= 0) & (m < 60) & ((h < 24) | (v == 2400))


def hhmm_to_minutes(c: Column) -> Column:
    """Minutos desde la medianoche (2400 → 1440); null si el valor no es un HHMM válido."""
    v = c.cast("int")
    return F.when(hhmm_valid(c), F.floor(v / 100) * 60 + v % 100).cast("int")


def _resolve_code(raw: Column, mapped: Column) -> tuple[Column, Column]:
    code = F.when(raw.rlike(IATA_REGEX), raw).otherwise(mapped)
    status = (
        F.when(raw.rlike(IATA_REGEX), F.lit(CODE_IATA))
        .when(mapped.isNotNull(), F.lit(CODE_MAPPED))
        .otherwise(F.lit(CODE_UNRESOLVED))
    )
    return code, status


def conform_flights(raw: DataFrame, code_map: DataFrame) -> DataFrame:
    """Vuelos tipados, con aeropuertos en IATA, fecha y salida programada local, y clave única.

    Los horarios de la fuente son hora local del aeropuerto (salida en origen, llegada en destino),
    por eso scheduled_departure_ts es TIMESTAMP_NTZ (sin zona): se une con el clima por hora local.
    """
    resolved = F.broadcast(
        code_map.filter(F.col("status") == "RESOLVED").select("airport_id", "airport_iata")
    )
    o_map = resolved.select(F.col("airport_id").alias("_o_id"), F.col("airport_iata").alias("_o_iata"))
    d_map = resolved.select(F.col("airport_id").alias("_d_id"), F.col("airport_iata").alias("_d_iata"))
    df = (
        raw.join(o_map, raw["ORIGIN_AIRPORT"] == o_map["_o_id"], "left")
        .join(d_map, raw["DESTINATION_AIRPORT"] == d_map["_d_id"], "left")
    )
    origin, origin_status = _resolve_code(F.col("ORIGIN_AIRPORT"), F.col("_o_iata"))
    dest, dest_status = _resolve_code(F.col("DESTINATION_AIRPORT"), F.col("_d_iata"))

    flight_date = F.make_date(F.col("YEAR").cast("int"), F.col("MONTH").cast("int"), F.col("DAY").cast("int"))
    dep_minutes = hhmm_to_minutes(F.col("SCHEDULED_DEPARTURE"))
    dep_ts = F.expr("timestampadd(MINUTE, _dep_minutes, CAST(flight_date AS TIMESTAMP_NTZ))")

    def i(name: str) -> Column:
        return F.col(name).cast("int")

    typed = df.select(
        flight_date.alias("flight_date"),
        i("YEAR").alias("year"), i("MONTH").alias("month"), i("DAY").alias("day"),
        i("DAY_OF_WEEK").alias("day_of_week"),
        F.upper(F.trim("AIRLINE")).alias("airline_iata"),
        i("FLIGHT_NUMBER").alias("flight_number"),
        F.trim("TAIL_NUMBER").alias("tail_number"),
        origin.alias("origin_airport"), origin_status.alias("origin_code_status"),
        F.col("ORIGIN_AIRPORT").alias("origin_airport_raw"),
        dest.alias("destination_airport"), dest_status.alias("destination_code_status"),
        F.col("DESTINATION_AIRPORT").alias("destination_airport_raw"),
        i("SCHEDULED_DEPARTURE").alias("scheduled_departure_hhmm"),
        dep_minutes.alias("_dep_minutes"),
        i("SCHEDULED_ARRIVAL").alias("scheduled_arrival_hhmm"),
        i("SCHEDULED_TIME").alias("scheduled_time_min"),
        i("DISTANCE").alias("distance_miles"),
        i("DEPARTURE_TIME").alias("departure_time_hhmm"),
        i("DEPARTURE_DELAY").alias("departure_delay_min"),
        i("TAXI_OUT").alias("taxi_out_min"),
        i("WHEELS_OFF").alias("wheels_off_hhmm"),
        i("ELAPSED_TIME").alias("elapsed_time_min"),
        i("AIR_TIME").alias("air_time_min"),
        i("WHEELS_ON").alias("wheels_on_hhmm"),
        i("TAXI_IN").alias("taxi_in_min"),
        i("ARRIVAL_TIME").alias("arrival_time_hhmm"),
        i("ARRIVAL_DELAY").alias("arrival_delay_min"),
        (i("DIVERTED") == 1).alias("is_diverted"),
        (i("CANCELLED") == 1).alias("is_cancelled"),
        F.nullif(F.trim("CANCELLATION_REASON"), F.lit("")).alias("cancellation_reason"),
        i("AIR_SYSTEM_DELAY").alias("air_system_delay_min"),
        i("SECURITY_DELAY").alias("security_delay_min"),
        i("AIRLINE_DELAY").alias("airline_delay_min"),
        i("LATE_AIRCRAFT_DELAY").alias("late_aircraft_delay_min"),
        i("WEATHER_DELAY").alias("weather_delay_min"),
        "_source_file", "_ingested_at", "_batch_id",
    )
    return (
        typed
        .withColumn("scheduled_departure_ts", dep_ts)
        .withColumn("scheduled_departure_hour", F.hour("scheduled_departure_ts"))
        .drop("_dep_minutes")
        .withColumn("flight_id", F.xxhash64(
            "flight_date", "airline_iata", "flight_number", "origin_airport_raw",
            "destination_airport_raw", "scheduled_departure_hhmm", "tail_number"))
    )


# --- clima ----------------------------------------------------------------

def weather_response_schema(hourly_vars: Sequence[str]) -> StructType:
    return StructType([
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("elevation", DoubleType()),
        StructField("utc_offset_seconds", IntegerType()),
        StructField("timezone", StringType()),
        StructField("hourly", StructType(
            [StructField("time", ArrayType(StringType()))]
            + [StructField(v, ArrayType(DoubleType())) for v in hourly_vars]
        )),
    ])


def explode_weather(raw: DataFrame, hourly_vars: Sequence[str]) -> DataFrame:
    """Una fila por aeropuerto y hora local. Si la misma hora llegó en varias cargas, gana la más reciente.

    precipitation y snowfall son el acumulado de la hora ANTERIOR a obs_time (ERA5/Open-Meteo):
    se respeta tal cual; el desfase se resuelve al unir con los vuelos en gold.
    """
    parsed = raw.select(
        "airport_iata", "_ingested_at", "_batch_id",
        F.from_json("response_json", weather_response_schema(hourly_vars)).alias("r"),
    )
    exploded = parsed.select(
        "airport_iata", "_ingested_at", "_batch_id", "r",
        F.posexplode("r.hourly.time").alias("pos", "time_str"),
    )
    hourly = exploded.select(
        "airport_iata",
        F.expr("CAST(replace(time_str, 'T', ' ') AS TIMESTAMP_NTZ)").alias("obs_time"),
        *[F.expr(f"r.hourly.`{v}`[pos]").alias(v) for v in hourly_vars],
        F.col("r.timezone").alias("timezone"),
        F.col("r.utc_offset_seconds").alias("utc_offset_seconds"),
        F.col("r.latitude").alias("grid_latitude"),
        F.col("r.longitude").alias("grid_longitude"),
        F.col("r.elevation").alias("grid_elevation_m"),
        "_ingested_at", "_batch_id",
    )
    latest = Window.partitionBy("airport_iata", "obs_time").orderBy(F.desc("_ingested_at"))
    return (
        hourly
        .withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")
        .withColumn("obs_date", F.to_date("obs_time"))
        .withColumn("obs_hour", F.hour("obs_time"))
    )


# --- feriados -------------------------------------------------------------

HOLIDAYS_SCHEMA = ArrayType(StructType([
    StructField("date", StringType()),
    StructField("localName", StringType()),
    StructField("name", StringType()),
    StructField("countryCode", StringType()),
    StructField("fixed", BooleanType()),
    StructField("global", BooleanType()),
    StructField("counties", ArrayType(StringType())),
    StructField("types", ArrayType(StringType())),
]))


def explode_holidays(raw: DataFrame) -> DataFrame:
    """Una fila por feriado y fecha. Algunos feriados aparecen dos veces (p. ej. Good Friday con
    distintos condados): se agrupan por fecha y nombre."""
    items = raw.select(
        "_ingested_at", "_batch_id",
        F.explode(F.from_json("response_json", HOLIDAYS_SCHEMA)).alias("h"),
    )
    return (
        items.groupBy(F.to_date("h.date").alias("holiday_date"), F.col("h.name").alias("holiday_name"))
        .agg(
            F.first("h.localName").alias("local_name"),
            F.first("h.countryCode").alias("country_code"),
            F.max(F.col("h.global").cast("int")).cast("boolean").alias("is_nationwide"),
            F.array_sort(F.array_distinct(F.flatten(F.collect_list(F.coalesce("h.counties", F.array().cast("array<string>")))))).alias("counties"),
            F.array_sort(F.array_distinct(F.flatten(F.collect_list(F.coalesce("h.types", F.array().cast("array<string>")))))).alias("types"),
            F.max("_ingested_at").alias("_ingested_at"),
            F.max("_batch_id").alias("_batch_id"),
        )
    )
