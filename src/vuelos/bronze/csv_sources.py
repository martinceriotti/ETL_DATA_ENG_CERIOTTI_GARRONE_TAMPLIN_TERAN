"""Definición de los CSV de Kaggle (F1) y validación de su header. Sin Spark."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class CsvSource:
    name: str  # nombre de la tabla bronze
    filename: str
    columns: tuple[str, ...]  # orden exacto del header del archivo
    comment: str


AIRLINES = CsvSource(
    name="airlines",
    filename="airlines.csv",
    columns=("IATA_CODE", "AIRLINE"),
    comment="Aerolíneas (Kaggle 2015 Flight Delays, airlines.csv) tal como llegan; todas las columnas STRING.",
)

AIRPORTS = CsvSource(
    name="airports",
    filename="airports.csv",
    columns=("IATA_CODE", "AIRPORT", "CITY", "STATE", "COUNTRY", "LATITUDE", "LONGITUDE"),
    comment="Aeropuertos con coordenadas (Kaggle, airports.csv) tal como llegan; todas las columnas STRING.",
)

FLIGHTS = CsvSource(
    name="flights",
    filename="flights.csv",
    columns=(
        "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
        "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME",
        "DEPARTURE_DELAY", "TAXI_OUT", "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME",
        "AIR_TIME", "DISTANCE", "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME",
        "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "CANCELLATION_REASON", "AIR_SYSTEM_DELAY",
        "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
    ),
    comment="Vuelos domésticos EE.UU. 2015 (Kaggle, flights.csv) tal como llegan; todas las columnas STRING.",
)

CSV_SOURCES: tuple[CsvSource, ...] = (AIRLINES, AIRPORTS, FLIGHTS)


def validate_header(header_line: str, expected: tuple[str, ...]) -> str | None:
    """Devuelve None si el header coincide (nombres y orden); si no, la descripción del problema.

    Spark con un esquema explícito ignora los nombres del header, así que este control
    evita cargar columnas corridas si la fuente cambia de forma.
    """
    found = tuple(c.strip().strip('"') for c in header_line.strip().lstrip("﻿").split(","))
    if found == expected:
        return None
    missing = [c for c in expected if c not in found]
    unexpected = [c for c in found if c not in expected]
    if missing or unexpected:
        return f"Header distinto al esperado. Faltan: {missing}. Sobran: {unexpected}."
    return f"Header con las columnas esperadas pero en otro orden: {list(found)}."
