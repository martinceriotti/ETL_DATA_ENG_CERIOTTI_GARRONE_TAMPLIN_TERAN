"""Especificación de gold.ml_flight_delay_training: columnas, diccionario de datos, particiones y
control de fuga de información. Sin Spark.

Momento de predicción: antes de la salida programada. Se asume pronóstico perfecto del clima en la
hora de salida (los datos son de reanálisis): simplificación declarada en el informe.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Iterable

TRAIN, VALIDATION, TEST = "train", "validation", "test"

BEFORE = "Antes de la salida programada"
BEFORE_ASSUMED = "Antes de la salida (supuesto de pronóstico perfecto)"
BEFORE_HISTORY = "Antes de la salida (sólo días previos al vuelo)"
AFTER = "Después de la llegada"
META = "No aplica (identificador o metadato)"

# Columnas de flights.csv que describen la operación real, el estado final o las causas (consigna §2).
# Ninguna predictora puede ser una de ellas ni derivarse de ellas.
FORBIDDEN_SOURCE_COLUMNS = frozenset({
    "departure_time_hhmm", "departure_delay_min", "taxi_out_min", "wheels_off_hhmm", "elapsed_time_min",
    "air_time_min", "wheels_on_hhmm", "taxi_in_min", "arrival_time_hhmm", "arrival_delay_min",
    "is_diverted", "is_cancelled", "cancellation_reason", "air_system_delay_min", "security_delay_min",
    "airline_delay_min", "late_aircraft_delay_min", "weather_delay_min",
})


@dataclass(frozen=True)
class Column:
    name: str
    role: str  # id | target | feature | split
    dtype: str
    description: str
    source: str
    availability: str


def _f(name, dtype, description, source, availability=BEFORE):
    return Column(name, "feature", dtype, description, source, availability)


COLUMNS: tuple[Column, ...] = (
    # identificación (no son predictoras)
    Column("flight_id", "id", "BIGINT", "Clave del vuelo (igual que en fact_flights)", "silver.flights", META),
    Column("flight_date", "id", "DATE", "Fecha programada del vuelo", "flights.csv YEAR/MONTH/DAY", META),
    Column("scheduled_departure_ts", "id", "TIMESTAMP_NTZ", "Salida programada en hora local del origen",
           "flights.csv SCHEDULED_DEPARTURE", META),
    # objetivo
    Column("label_arr_delay_15", "target", "INT", "1 si llegó con 15 minutos o más de retraso, 0 si no",
           "flights.csv ARRIVAL_DELAY", AFTER),
    # calendario
    _f("month", "INT", "Mes (1-12)", "flights.csv MONTH"),
    _f("day_of_month", "INT", "Día del mes", "flights.csv DAY"),
    _f("day_of_week", "INT", "Día de la semana (1 = lunes … 7 = domingo)", "flights.csv DAY_OF_WEEK"),
    _f("is_weekend", "BOOLEAN", "Sábado o domingo", "gold.dim_date"),
    _f("is_holiday", "BOOLEAN", "Feriado nacional en EE.UU.", "Nager.Date (silver.holidays)"),
    _f("days_to_next_holiday", "INT", "Días hasta el próximo feriado nacional (0 = es feriado)",
       "Nager.Date (silver.holidays)"),
    _f("days_from_prev_holiday", "INT", "Días desde el feriado nacional anterior (0 = es feriado)",
       "Nager.Date (silver.holidays)"),
    _f("scheduled_departure_hour", "INT", "Hora local programada de salida (0-23)", "flights.csv SCHEDULED_DEPARTURE"),
    _f("scheduled_arrival_hour", "INT", "Hora local programada de llegada (0-23)", "flights.csv SCHEDULED_ARRIVAL"),
    # ruta y programación
    _f("airline_iata", "STRING", "Aerolínea (IATA)", "flights.csv AIRLINE"),
    _f("origin_airport", "STRING", "Aeropuerto de origen (IATA; octubre mapeado)", "flights.csv ORIGIN_AIRPORT"),
    _f("destination_airport", "STRING", "Aeropuerto de destino (IATA; octubre mapeado)",
       "flights.csv DESTINATION_AIRPORT"),
    _f("distance_miles", "INT", "Distancia de la ruta en millas", "flights.csv DISTANCE"),
    _f("scheduled_time_min", "INT", "Duración programada en minutos", "flights.csv SCHEDULED_TIME"),
    # clima en el origen
    _f("origin_temperature_c", "DOUBLE", "Temperatura a 2 m en la hora de salida (°C)",
       "Open-Meteo temperature_2m", BEFORE_ASSUMED),
    _f("origin_precipitation_mm", "DOUBLE", "Precipitación acumulada en la hora que contiene la salida (mm)",
       "Open-Meteo precipitation (obs_time = hora de salida + 1)", BEFORE_ASSUMED),
    _f("origin_snowfall_cm", "DOUBLE", "Nieve acumulada en la hora que contiene la salida (cm)",
       "Open-Meteo snowfall (obs_time = hora de salida + 1)", BEFORE_ASSUMED),
    _f("origin_wind_speed_kmh", "DOUBLE", "Viento a 10 m en la hora de salida (km/h)",
       "Open-Meteo wind_speed_10m", BEFORE_ASSUMED),
    _f("origin_wind_gusts_kmh", "DOUBLE", "Ráfagas a 10 m en la hora de salida (km/h)",
       "Open-Meteo wind_gusts_10m", BEFORE_ASSUMED),
    _f("origin_cloud_cover_pct", "DOUBLE", "Nubosidad total en la hora de salida (%)",
       "Open-Meteo cloud_cover", BEFORE_ASSUMED),
    _f("origin_precipitation_category", "STRING", "Categoría de precipitación (ver dim_weather)",
       "Derivada de origin_precipitation_mm", BEFORE_ASSUMED),
    _f("origin_wind_category", "STRING", "Categoría de viento (ver dim_weather)",
       "Derivada de origin_wind_speed_kmh", BEFORE_ASSUMED),
    # comportamiento histórico (ventana de días previos, sin el día del vuelo)
    _f("airline_flights_hist", "BIGINT", "Vuelos completados de la aerolínea en la ventana histórica",
       "silver.flights", BEFORE_HISTORY),
    _f("airline_delay_rate_hist", "DOUBLE", "Tasa de llegadas con 15+ min de retraso de la aerolínea en la ventana",
       "silver.flights ARRIVAL_DELAY de vuelos anteriores", BEFORE_HISTORY),
    _f("origin_flights_hist", "BIGINT", "Vuelos completados desde el origen en la ventana histórica",
       "silver.flights", BEFORE_HISTORY),
    _f("origin_delay_rate_hist", "DOUBLE", "Tasa de llegadas con 15+ min de retraso desde el origen en la ventana",
       "silver.flights ARRIVAL_DELAY de vuelos anteriores", BEFORE_HISTORY),
    _f("route_flights_hist", "BIGINT", "Vuelos completados de la ruta (origen-destino) en la ventana histórica",
       "silver.flights", BEFORE_HISTORY),
    _f("route_delay_rate_hist", "DOUBLE", "Tasa de llegadas con 15+ min de retraso de la ruta en la ventana",
       "silver.flights ARRIVAL_DELAY de vuelos anteriores", BEFORE_HISTORY),
    _f("has_full_history", "BOOLEAN", "La ventana histórica está completa (el vuelo no cae en los primeros días "
       "del período)", "Derivada de flight_date", BEFORE),
    # partición
    Column("split", "split", "STRING", "Partición temporal: train, validation o test", "Derivada de flight_date", META),
)

FEATURES = tuple(c.name for c in COLUMNS if c.role == "feature")
COLUMN_NAMES = tuple(c.name for c in COLUMNS)


def split_for(day: date, validation_start: date, test_start: date) -> str:
    if day < validation_start:
        return TRAIN
    if day < test_start:
        return VALIDATION
    return TEST


def leakage_problems(columns: Iterable[Column] = COLUMNS) -> list[str]:
    """Predictoras que son o derivan de columnas posteriores a la salida (debe dar lista vacía)."""
    problems = []
    for c in columns:
        if c.role != "feature":
            continue
        if c.name in FORBIDDEN_SOURCE_COLUMNS:
            problems.append(f"{c.name}: es una columna de operación real/estado/causas")
        if c.availability == AFTER:
            problems.append(f"{c.name}: se conoce después de la llegada")
        if any(src in c.source for src in ("DEPARTURE_DELAY", "DEPARTURE_TIME", "WHEELS", "TAXI", "AIR_TIME",
                                           "ELAPSED_TIME", "CANCEL", "DIVERTED", "_DELAY")) \
                and c.availability != BEFORE_HISTORY:
            problems.append(f"{c.name}: su origen ({c.source}) es posterior a la salida")
    return problems


def column_comment(c: Column) -> str:
    return f"{c.description}. Origen: {c.source}. Disponible: {c.availability}."
