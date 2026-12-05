"""Helpers puros (sin Spark) para la API Open-Meteo: costo, ritmo, requests, reintentos y validación."""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Iterator, Sequence, TypeVar

import requests

T = TypeVar("T")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
MAX_RETRY_AFTER_S = 120.0


@dataclass(frozen=True)
class Airport:
    iata: str
    n_flights: int
    latitude: float | None
    longitude: float | None


class WeatherApiError(RuntimeError):
    """La API no respondió bien después de los reintentos (o el error no admite reintento)."""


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


def check_daily_budget(weight: float, max_daily_weight: int) -> None:
    """Corta antes de llamar a la API si el costo estimado supera el límite diario."""
    if weight > max_daily_weight:
        raise ValueError(
            f"Costo estimado {weight:,.1f} supera el límite diario de {max_daily_weight:,} llamadas. "
            "Reducir aeropuertos, rango de fechas o variables."
        )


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


def chunked(items: Sequence[T], size: int) -> Iterator[list[T]]:
    if size <= 0:
        raise ValueError("size debe ser > 0")
    for i in range(0, len(items), size):
        yield list(items[i:i + size])


def split_by_coordinates(airports: Sequence[Airport]) -> tuple[list[Airport], list[tuple[Airport, str]]]:
    """Separa los aeropuertos con coordenadas de los que no se pueden pedir a la API."""
    ok, rejected = [], []
    for a in airports:
        if a.latitude is None or a.longitude is None:
            rejected.append((a, "Aeropuerto sin coordenadas en airports.csv"))
        else:
            ok.append(a)
    return ok, rejected


class MinuteBudget:
    """Ventana deslizante de 60 s: espera antes de una llamada si superaría el límite por minuto."""

    def __init__(self, limit: float, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        self.limit = limit
        self._clock = clock
        self._sleep = sleep
        self._spent: deque[tuple[float, float]] = deque()

    def acquire(self, weight: float) -> float:
        """Registra una llamada del peso dado; devuelve los segundos esperados."""
        if weight > self.limit:
            raise ValueError(f"Una sola llamada ({weight:.1f}) supera el límite por minuto ({self.limit}); "
                             "achicar weather_batch_size.")
        waited = 0.0
        while True:
            now = self._clock()
            while self._spent and now - self._spent[0][0] >= 60:
                self._spent.popleft()
            if sum(w for _, w in self._spent) + weight <= self.limit:
                self._spent.append((now, weight))
                return waited
            pause = 60 - (now - self._spent[0][0]) + 0.5
            self._sleep(pause)
            waited += pause


def _retry_after_seconds(resp: requests.Response) -> float | None:
    value = resp.headers.get("Retry-After")
    try:
        return min(float(value), MAX_RETRY_AFTER_S) if value else None
    except ValueError:
        return None


def fetch_json(
    session: requests.Session,
    url: str,
    params: dict[str, str],
    *,
    max_retries: int = 5,
    backoff_s: float = 5.0,
    timeout_s: float = 120.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    """GET con reintentos y espera exponencial ante 429/5xx y errores de red.

    No reintenta errores del cliente (400: parámetros inválidos) ni el 429 por límite
    diario: esperar unos segundos no lo resuelve.
    """
    for attempt in range(max_retries + 1):
        wait = None
        try:
            resp = session.get(url, params=params, timeout=timeout_s)
        except requests.RequestException as exc:
            error, retry = f"{type(exc).__name__}: {exc}", True
        else:
            if resp.status_code == 200:
                return resp.json()
            error = f"HTTP {resp.status_code}: {resp.text[:500]}"
            retry = resp.status_code in RETRYABLE_STATUS and "daily" not in resp.text.lower()
            wait = _retry_after_seconds(resp)
        if not retry or attempt == max_retries:
            raise WeatherApiError(error)
        sleep(wait if wait is not None else backoff_s * 2 ** attempt)
    raise AssertionError("inalcanzable")


def split_locations(payload: Any, n_expected: int) -> list[dict]:
    """La API devuelve un objeto con 1 coordenada y una lista con varias; se normaliza a lista."""
    locations = payload if isinstance(payload, list) else [payload]
    if len(locations) != n_expected:
        raise WeatherApiError(f"Se pidieron {n_expected} ubicaciones y llegaron {len(locations)}")
    return locations


def validate_location(location: Any, hourly_vars: Sequence[str]) -> str | None:
    """None si la respuesta de una ubicación trae la serie horaria completa; si no, el problema."""
    if not isinstance(location, dict):
        return "La respuesta de la ubicación no es un objeto JSON"
    if location.get("error"):
        return f"La API devolvió error: {location.get('reason')}"
    hourly = location.get("hourly")
    if not isinstance(hourly, dict) or not hourly.get("time"):
        return "La respuesta no trae hourly.time"
    n = len(hourly["time"])
    missing = [v for v in hourly_vars if v not in hourly]
    if missing:
        return f"Faltan variables horarias: {missing}"
    wrong = [v for v in hourly_vars if len(hourly[v]) != n]
    if wrong:
        return f"Variables con distinta cantidad de horas que hourly.time: {wrong}"
    return None
