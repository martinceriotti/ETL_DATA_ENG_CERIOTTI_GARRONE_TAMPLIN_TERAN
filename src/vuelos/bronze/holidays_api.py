"""Helpers puros (sin Spark) para la API Nager.Date de feriados públicos (F3)."""

from __future__ import annotations

from datetime import date
from typing import Any

REQUIRED_FIELDS = ("date", "localName", "name")


def years_in_range(start: date, end: date) -> list[int]:
    if start > end:
        raise ValueError("start debe ser <= end")
    return list(range(start.year, end.year + 1))


def holidays_url(template: str, year: int) -> str:
    return template.format(year=year)


def validate_holidays(payload: Any, year: int) -> str | None:
    """None si la respuesta es una lista de feriados de ese año con los campos mínimos; si no, el problema."""
    if not isinstance(payload, list):
        return "La respuesta no es una lista JSON"
    if not payload:
        return f"La API no devolvió feriados para {year}"
    for i, item in enumerate(payload):
        if not isinstance(item, dict):
            return f"El elemento {i} no es un objeto JSON"
        missing = [f for f in REQUIRED_FIELDS if not item.get(f)]
        if missing:
            return f"El elemento {i} no trae {missing}"
        if not str(item["date"]).startswith(f"{year}-"):
            return f"El elemento {i} tiene fecha {item['date']} fuera de {year}"
    return None
