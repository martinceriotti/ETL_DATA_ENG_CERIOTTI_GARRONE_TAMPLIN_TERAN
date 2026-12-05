"""Helpers puros (sin Spark) para la API Open-Meteo: costo y armado de requests."""

from __future__ import annotations

from datetime import date
from typing import Sequence


def estimate_call_weight(n_locations: int, start: date, end: date, n_variables: int) -> float:
    """Peso estimado de una llamada según el blog de Open-Meteo (2023), tal como lo cita la consigna.

    peso = n_ubicaciones * (n_dias / 14) * (n_variables / 10)

    Ej. consigna: 1 aeropuerto, 2015 completo, 6 variables -> ~15.6.
    """
    if n_locations <= 0 or n_variables <= 0:
        raise ValueError("n_locations y n_variables deben ser > 0")
    n_days = (end - start).days + 1
    if n_days <= 0:
        raise ValueError("end debe ser >= start")
    return n_locations * (n_days / 14) * (n_variables / 10)


def build_request_params(
    coords: Sequence[tuple[float, float]],
    start: date,
    end: date,
    hourly_vars: Sequence[str],
) -> dict[str, str]:
    """Parámetros de query para /v1/archive con una o varias coordenadas."""
    if not coords:
        raise ValueError("Se necesita al menos una coordenada")
    return {
        "latitude": ",".join(f"{lat:.4f}" for lat, _ in coords),
        "longitude": ",".join(f"{lon:.4f}" for _, lon in coords),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(hourly_vars),
        "timezone": "auto",
    }
