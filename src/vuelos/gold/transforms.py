"""Transformaciones silver → gold. Funciones DataFrame → DataFrame, sin lectura ni escritura de tablas."""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from vuelos.gold import ml_spec
from vuelos.gold import weather_categories as wc

UNKNOWN_KEY = wc.UNKNOWN_KEY
UNKNOWN_CODE = "UNK"
WEATHER_VARS = ("temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m", "cloud_cover")


def surrogate_key(*cols: str) -> Column:
    """Clave sustituta estable (misma entrada → misma clave en cada corrida), siempre >= 0."""
    return F.pmod(F.xxhash64(*cols), F.lit(9_223_372_036_854_775_807)).cast("long")


# --- dimensiones ----------------------------------------------------------

def build_dim_date(spark: SparkSession, start: date, end: date, holidays: DataFrame | None) -> DataFrame:
    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start.isoformat()}', DATE'{end.isoformat()}', INTERVAL 1 DAY)) AS full_date"
    )
    if holidays is None:
        nationwide = spark.createDataFrame([], "holiday_date date, holiday_name string")
    else:
        nationwide = holidays.filter("is_nationwide").select("holiday_date", "holiday_name")

    names = nationwide.groupBy("holiday_date").agg(F.concat_ws(" / ", F.collect_list("holiday_name")).alias("holiday_name"))
    distances = (
        days.crossJoin(nationwide.select("holiday_date").distinct())
        .groupBy("full_date")
        .agg(
            F.min(F.when(F.col("holiday_date") >= F.col("full_date"),
                         F.datediff("holiday_date", "full_date"))).alias("days_to_next_holiday"),
            F.min(F.when(F.col("holiday_date") <= F.col("full_date"),
                         F.datediff("full_date", "holiday_date"))).alias("days_from_prev_holiday"),
        )
    )
    dow = ((F.dayofweek("full_date") + 5) % 7) + 1  # Spark: 1 = domingo → ISO: 1 = lunes … 7 = domingo
    return (
        days.join(names, days["full_date"] == names["holiday_date"], "left").drop("holiday_date")
        .join(distances, "full_date", "left")
        .select(
            F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
            "full_date",
            F.year("full_date").alias("year"),
            F.quarter("full_date").alias("quarter"),
            F.month("full_date").alias("month"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.dayofmonth("full_date").alias("day_of_month"),
            dow.alias("day_of_week"),
            F.date_format("full_date", "EEEE").alias("day_name"),
            (dow >= 6).alias("is_weekend"),
            F.col("holiday_name").isNotNull().alias("is_holiday"),
            "holiday_name",
            "days_to_next_holiday",
            "days_from_prev_holiday",
        )
    )


def build_dim_airline(airlines: DataFrame) -> DataFrame:
    known = airlines.select(
        surrogate_key("airline_iata").alias("airline_key"), "airline_iata", "airline_name")
    unknown = airlines.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, UNKNOWN_CODE, "Desconocida")], "airline_key long, airline_iata string, airline_name string")
    return known.unionByName(unknown)


def build_dim_airport(airports: DataFrame, weather_airports: DataFrame) -> DataFrame:
    """weather_airports: aeropuertos con clima (columna airport_iata)."""
    with_weather = weather_airports.select("airport_iata").distinct().withColumn("has_weather", F.lit(True))
    known = (
        airports.join(with_weather, "airport_iata", "left")
        .select(
            surrogate_key("airport_iata").alias("airport_key"),
            "airport_iata", "airport_name", "city", "state", "country", "latitude", "longitude",
            F.coalesce("has_weather", F.lit(False)).alias("has_weather"),
        )
    )
    unknown = airports.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, UNKNOWN_CODE, "Desconocido", None, None, None, None, None, False)],
        known.schema,
    )
    return known.unionByName(unknown)


def build_dim_weather(spark: SparkSession) -> DataFrame:
    rows = [(m.weather_key, m.precipitation_category, m.precipitation_order, m.wind_category, m.wind_order,
             m.has_snow, m.description) for m in wc.weather_members()]
    return spark.createDataFrame(
        rows,
        "weather_key long, precipitation_category string, precipitation_order int, wind_category string, "
        "wind_order int, has_snow boolean, description string",
    )


# --- clima de cada vuelo --------------------------------------------------

def precipitation_category_col(mm: Column) -> Column:
    c = wc.PRECIP_CATEGORIES
    return (F.when(mm.isNull(), F.lit(wc.NO_DATA))
            .when(mm < wc.PRECIP_NONE_MAX, F.lit(c[0]))
            .when(mm < wc.PRECIP_LIGHT_MAX, F.lit(c[1]))
            .when(mm <= wc.PRECIP_MODERATE_MAX, F.lit(c[2]))
            .otherwise(F.lit(c[3])))


def wind_category_col(kmh: Column) -> Column:
    c = wc.WIND_CATEGORIES
    return (F.when(kmh.isNull(), F.lit(wc.NO_DATA))
            .when(kmh < wc.WIND_CALM_MAX, F.lit(c[0]))
            .when(kmh < wc.WIND_MODERATE_MAX, F.lit(c[1]))
            .otherwise(F.lit(c[2])))


def weather_key_col(precip_cat: Column, wind_cat: Column, snow: Column) -> Column:
    p_idx = F.array_position(F.array(*[F.lit(x) for x in wc.PRECIP_CATEGORIES]), precip_cat)
    w_idx = F.array_position(F.array(*[F.lit(x) for x in wc.WIND_CATEGORIES]), wind_cat)
    return (F.when((p_idx == 0) | (w_idx == 0) | snow.isNull(), F.lit(UNKNOWN_KEY))
            .otherwise(p_idx * 100 + w_idx * 10 + snow.cast("int"))).cast("long")


def flights_with_weather(flights: DataFrame, weather: DataFrame) -> DataFrame:
    """Agrega a cada vuelo el clima del origen en la hora de salida.

    Variables instantáneas (temperatura, viento, ráfagas, nubosidad): obs_time = hora de salida truncada.
    Acumuladas (precipitación, nieve): obs_time = hora de salida + 1, porque en Open-Meteo el valor de
    obs_time es el acumulado de la hora anterior; así se toma la hora que contiene la salida.
    Sin observación → nulos (y weather_key = -1).
    """
    w = weather.select("airport_iata", "obs_time", *WEATHER_VARS)
    instant = w.select(
        F.col("airport_iata").alias("_wi_airport"), F.col("obs_time").alias("_wi_time"),
        F.col("temperature_2m").alias("origin_temperature_c"),
        F.col("wind_speed_10m").alias("origin_wind_speed_kmh"),
        F.col("wind_gusts_10m").alias("origin_wind_gusts_kmh"),
        F.col("cloud_cover").alias("origin_cloud_cover_pct"),
    )
    accum = w.select(
        F.col("airport_iata").alias("_wa_airport"), F.col("obs_time").alias("_wa_time"),
        F.col("precipitation").alias("origin_precipitation_mm"),
        F.col("snowfall").alias("origin_snowfall_cm"),
    )
    hour_ts = F.expr("date_trunc('HOUR', scheduled_departure_ts)")
    df = (
        flights
        .withColumn("_dep_hour_ts", hour_ts)
        .withColumn("_dep_next_hour_ts", F.expr("timestampadd(HOUR, 1, _dep_hour_ts)"))
    )
    df = (
        df.join(instant, (df["origin_airport"] == instant["_wi_airport"]) & (df["_dep_hour_ts"] == instant["_wi_time"]), "left")
        .join(accum, (df["origin_airport"] == accum["_wa_airport"]) & (df["_dep_next_hour_ts"] == accum["_wa_time"]), "left")
        .drop("_wi_airport", "_wi_time", "_wa_airport", "_wa_time", "_dep_hour_ts", "_dep_next_hour_ts")
    )
    precip_cat = precipitation_category_col(F.col("origin_precipitation_mm"))
    wind_cat = wind_category_col(F.col("origin_wind_speed_kmh"))
    snow = F.when(F.col("origin_snowfall_cm").isNotNull(), F.col("origin_snowfall_cm") > 0)
    return (
        df.withColumn("origin_precipitation_category", precip_cat)
        .withColumn("origin_wind_category", wind_cat)
        .withColumn("weather_key", weather_key_col(precip_cat, wind_cat, snow))
    )


# --- hechos ---------------------------------------------------------------

def _dim_key(df: DataFrame, dim: DataFrame, code_col: str, dim_code: str, dim_key: str, alias: str) -> DataFrame:
    keys = F.broadcast(dim.select(F.col(dim_code).alias(f"_{alias}_code"), F.col(dim_key).alias(alias)))
    return (df.join(keys, df[code_col] == keys[f"_{alias}_code"], "left")
            .withColumn(alias, F.coalesce(F.col(alias), F.lit(UNKNOWN_KEY)))
            .drop(f"_{alias}_code"))


def build_fact_flights(fw: DataFrame, dim_airline: DataFrame, dim_airport: DataFrame) -> DataFrame:
    """Grano: un vuelo programado (flight_id). Incluye cancelados y desviados.

    is_arr_delayed_15 / is_dep_delayed_15 son nulos si el vuelo no completó la llegada / no salió
    (cancelado o desviado), para que AVG() dé la tasa sobre los vuelos donde la medida existe.
    """
    df = _dim_key(fw, dim_airline, "airline_iata", "airline_iata", "airline_key", "airline_key")
    df = _dim_key(df, dim_airport, "origin_airport", "airport_iata", "airport_key", "origin_airport_key")
    df = _dim_key(df, dim_airport, "destination_airport", "airport_iata", "airport_key", "destination_airport_key")
    return df.select(
        "flight_id",
        F.date_format("flight_date", "yyyyMMdd").cast("int").alias("date_key"),
        "airline_key", "origin_airport_key", "destination_airport_key", "weather_key",
        "flight_date", "scheduled_departure_ts", "scheduled_departure_hour", "flight_number", "tail_number",
        "distance_miles", "scheduled_time_min",
        "departure_delay_min", "arrival_delay_min", "taxi_out_min", "taxi_in_min", "air_time_min", "elapsed_time_min",
        F.when(F.col("departure_delay_min").isNotNull(),
               (F.col("departure_delay_min") >= 15).cast("int")).alias("is_dep_delayed_15"),
        F.when(~F.col("is_cancelled") & ~F.col("is_diverted") & F.col("arrival_delay_min").isNotNull(),
               (F.col("arrival_delay_min") >= 15).cast("int")).alias("is_arr_delayed_15"),
        F.col("is_cancelled").cast("int").alias("is_cancelled"),
        F.col("is_diverted").cast("int").alias("is_diverted"),
        "cancellation_reason",
        "air_system_delay_min", "security_delay_min", "airline_delay_min", "late_aircraft_delay_min",
        "weather_delay_min",
        "origin_temperature_c", "origin_precipitation_mm", "origin_snowfall_cm",
        "origin_wind_speed_kmh", "origin_wind_gusts_kmh", "origin_cloud_cover_pct",
    )


# --- ML -------------------------------------------------------------------

def is_completed(df: DataFrame) -> Column:
    return ~F.col("is_cancelled") & ~F.col("is_diverted") & F.col("arrival_delay_min").isNotNull()


def historical_rates(flights: DataFrame, keys: list[str], prefix: str, days: int) -> DataFrame:
    """Vuelos completados y tasa de llegada con 15+ min de retraso por clave en los `days` días
    anteriores a cada fecha, SIN incluir la fecha del vuelo (lo de ese día no se conoce antes de salir)."""
    daily = (
        flights.filter(is_completed(flights))
        .groupBy(*keys, "flight_date")
        .agg(F.count("*").alias("_n"), F.sum((F.col("arrival_delay_min") >= 15).cast("int")).alias("_late"))
        .withColumn("_day", F.datediff("flight_date", F.lit("1970-01-01")))
    )
    win = Window.partitionBy(*keys).orderBy("_day").rangeBetween(-days, -1)
    # cada fecha con vuelos programados (también cancelados) necesita su historia
    dates = flights.select(*keys, "flight_date").distinct().withColumn(
        "_day", F.datediff("flight_date", F.lit("1970-01-01")))
    combined = (
        dates.join(daily.select(*keys, "_day", "_n", "_late"), [*keys, "_day"], "left")
        .fillna(0, subset=["_n", "_late"])
        .withColumn(f"{prefix}_flights_hist", F.sum("_n").over(win))
        .withColumn("_late_hist", F.sum("_late").over(win))
    )
    return combined.select(
        *keys, "flight_date",
        F.coalesce(F.col(f"{prefix}_flights_hist"), F.lit(0)).cast("long").alias(f"{prefix}_flights_hist"),
        F.when(F.col(f"{prefix}_flights_hist") > 0,
               F.col("_late_hist") / F.col(f"{prefix}_flights_hist")).alias(f"{prefix}_delay_rate_hist"),
    )


def build_ml_training(
    fw: DataFrame,
    dim_date: DataFrame,
    history_source: DataFrame,
    *,
    history_days: int,
    history_start: date,
    validation_start: date,
    test_start: date,
) -> DataFrame:
    """fw: vuelos con clima (del rango); history_source: silver.flights completo (para la historia)."""
    population = fw.filter(is_completed(fw) & (F.col("weather_key") != UNKNOWN_KEY))
    airline_h = historical_rates(history_source, ["airline_iata"], "airline", history_days)
    origin_h = historical_rates(history_source, ["origin_airport"], "origin", history_days)
    route_h = historical_rates(history_source, ["origin_airport", "destination_airport"], "route", history_days)

    cal = dim_date.select(
        F.col("full_date").alias("flight_date"), "is_weekend", "is_holiday",
        "days_to_next_holiday", "days_from_prev_holiday")

    df = (
        population
        .join(cal, "flight_date", "left")
        .join(airline_h, ["airline_iata", "flight_date"], "left")
        .join(origin_h, ["origin_airport", "flight_date"], "left")
        .join(route_h, ["origin_airport", "destination_airport", "flight_date"], "left")
        .withColumn("label_arr_delay_15", (F.col("arrival_delay_min") >= 15).cast("int"))
        .withColumn("day_of_month", F.col("day"))
        .withColumn("scheduled_arrival_hour",
                    (F.floor(F.col("scheduled_arrival_hhmm") / 100) % 24).cast("int"))
        .withColumn("has_full_history",
                    F.datediff("flight_date", F.lit(history_start)) >= history_days)
        .withColumn("split",
                    F.when(F.col("flight_date") < F.lit(validation_start), F.lit(ml_spec.TRAIN))
                    .when(F.col("flight_date") < F.lit(test_start), F.lit(ml_spec.VALIDATION))
                    .otherwise(F.lit(ml_spec.TEST)))
    )
    return df.select(*ml_spec.COLUMN_NAMES)


def ml_row_accounting(fw: DataFrame) -> DataFrame:
    """Cuántos vuelos del rango entran a la tabla de ML y cuántos se excluyen por cada motivo (en orden)."""
    reason = (
        F.when(F.col("is_cancelled"), F.lit("1. Cancelado"))
        .when(F.col("is_diverted"), F.lit("2. Desviado"))
        .when(F.col("arrival_delay_min").isNull(), F.lit("3. Sin retraso de llegada informado"))
        .when(F.col("weather_key") == UNKNOWN_KEY, F.lit("4. Sin clima en el origen"))
        .otherwise(F.lit("0. Incluido"))
    )
    return (
        fw.groupBy(reason.alias("reason")).agg(F.count("*").alias("rows"))
        .withColumn("included", F.col("reason") == "0. Incluido")
        .orderBy("reason")
    )
