"""Carga de configuración: conf/settings.toml + overrides (parámetros del Job)."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field, fields
from datetime import date
from pathlib import Path
from typing import Any, Mapping

DEFAULT_SETTINGS_PATH = Path(__file__).resolve().parents[3] / "conf" / "settings.toml"


@dataclass(frozen=True)
class Settings:
    env: str
    catalog: str
    start_date: date
    end_date: date
    top_n_airports: int
    landing_volume: str
    weather_hourly_vars: tuple[str, ...]
    weather_api_url: str
    holidays_api_url: str
    dq_max_unresolved_ratio: float
    max_daily_api_weight: int
    ml_validation_start: date
    ml_test_start: date
    ml_history_days: int
    gold_readers: tuple[str, ...]
    max_minute_api_weight: int
    weather_batch_size: int
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def bronze(self) -> str:
        return f"{self.catalog}.bronze"

    @property
    def silver(self) -> str:
        return f"{self.catalog}.silver"

    @property
    def gold(self) -> str:
        return f"{self.catalog}.gold"

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/bronze/{self.landing_volume}"

    def table(self, layer: str, name: str) -> str:
        return f"{self.catalog}.{layer}.{name}"


def _coerce(key: str, value: Any) -> Any:
    if key in ("start_date", "end_date", "ml_validation_start", "ml_test_start") and isinstance(value, str):
        return date.fromisoformat(value)
    if key in ("top_n_airports", "max_daily_api_weight", "max_minute_api_weight", "weather_batch_size", "ml_history_days") and isinstance(value, str):
        return int(value)
    if key == "dq_max_unresolved_ratio" and isinstance(value, str):
        return float(value)
    if key in ("weather_hourly_vars", "gold_readers"):
        if isinstance(value, str):
            value = [v.strip() for v in value.split(",") if v.strip()]
        return tuple(value)
    return value


def load_settings(
    env: str = "dev",
    overrides: Mapping[str, Any] | None = None,
    path: Path | str = DEFAULT_SETTINGS_PATH,
) -> Settings:
    """Combina [default] + [env] del TOML y luego los overrides no vacíos."""
    with open(path, "rb") as fh:
        raw = tomllib.load(fh)
    if env not in raw:
        raise ValueError(f"Entorno desconocido '{env}'. Disponibles: {[k for k in raw if k != 'default']}")

    merged: dict[str, Any] = {**raw.get("default", {}), **raw[env]}
    for key, value in (overrides or {}).items():
        if value not in (None, ""):
            merged[key] = value

    known = {f.name for f in fields(Settings)} - {"env", "extra"}
    missing = known - merged.keys()
    if missing:
        raise ValueError(f"Faltan claves de configuración: {sorted(missing)}")

    values = {k: _coerce(k, merged[k]) for k in known}
    extra = {k: v for k, v in merged.items() if k not in known}
    settings = Settings(env=env, extra=extra, **values)

    if settings.start_date > settings.end_date:
        raise ValueError("start_date no puede ser posterior a end_date")
    if settings.ml_validation_start >= settings.ml_test_start:
        raise ValueError("ml_validation_start debe ser anterior a ml_test_start")
    return settings
