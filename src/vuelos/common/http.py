"""GET a APIs REST con reintentos. Sin Spark."""

from __future__ import annotations

import time
from typing import Any, Callable

import requests

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
MAX_RETRY_AFTER_S = 120.0


class ApiError(RuntimeError):
    """La API no respondió bien después de los reintentos (o el error no admite reintento)."""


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
            raise ApiError(error)
        sleep(wait if wait is not None else backoff_s * 2 ** attempt)
    raise AssertionError("inalcanzable")
