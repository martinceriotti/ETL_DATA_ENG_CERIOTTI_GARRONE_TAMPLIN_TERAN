"""Categorización del clima al momento de la salida. Sin Spark: la versión Spark usa estas mismas reglas.

Unidades de Open-Meteo: precipitación en mm/h, nieve en cm/h, viento a 10 m en km/h.

Umbrales de precipitación: intensidad de lluvia de la American Meteorological Society
(leve < 2,5 mm/h; moderada 2,5–7,6 mm/h; fuerte > 7,6 mm/h). Menos de 0,1 mm/h (la
resolución de la API) se considera sin precipitación.
Umbrales de viento: < 20 km/h calmo/brisa leve; 20–40 km/h moderado; >= 40 km/h fuerte
(≈ Beaufort 6 en adelante, donde empiezan las restricciones operativas por viento cruzado).
"""

from __future__ import annotations

from dataclasses import dataclass

NO_DATA = "Sin dato"
UNKNOWN_KEY = -1

PRECIP_NONE_MAX = 0.1
PRECIP_LIGHT_MAX = 2.5
PRECIP_MODERATE_MAX = 7.6
WIND_CALM_MAX = 20.0
WIND_MODERATE_MAX = 40.0

PRECIP_CATEGORIES = ("Sin precipitación", "Leve", "Moderada", "Fuerte")
WIND_CATEGORIES = ("Calmo", "Moderado", "Fuerte")


def precipitation_category(mm: float | None) -> str:
    if mm is None:
        return NO_DATA
    if mm < PRECIP_NONE_MAX:
        return PRECIP_CATEGORIES[0]
    if mm < PRECIP_LIGHT_MAX:
        return PRECIP_CATEGORIES[1]
    if mm <= PRECIP_MODERATE_MAX:
        return PRECIP_CATEGORIES[2]
    return PRECIP_CATEGORIES[3]


def wind_category(kmh: float | None) -> str:
    if kmh is None:
        return NO_DATA
    if kmh < WIND_CALM_MAX:
        return WIND_CATEGORIES[0]
    if kmh < WIND_MODERATE_MAX:
        return WIND_CATEGORIES[1]
    return WIND_CATEGORIES[2]


def has_snow(cm: float | None) -> bool | None:
    return None if cm is None else cm > 0


def weather_key(precip_cat: str, wind_cat: str, snow: bool | None) -> int:
    """Clave estable de dim_weather: 100·precip + 10·viento + nieve (índices desde 1); -1 si falta algo."""
    if NO_DATA in (precip_cat, wind_cat) or snow is None:
        return UNKNOWN_KEY
    return (PRECIP_CATEGORIES.index(precip_cat) + 1) * 100 + (WIND_CATEGORIES.index(wind_cat) + 1) * 10 + int(snow)


@dataclass(frozen=True)
class WeatherMember:
    weather_key: int
    precipitation_category: str
    precipitation_order: int
    wind_category: str
    wind_order: int
    has_snow: bool | None
    description: str


def weather_members() -> list[WeatherMember]:
    """Todas las combinaciones de categorías más el miembro 'Sin dato'."""
    members = [WeatherMember(UNKNOWN_KEY, NO_DATA, 0, NO_DATA, 0, None,
                             "Sin dato de clima (origen fuera del top N o sin observación)")]
    for pi, p in enumerate(PRECIP_CATEGORIES, start=1):
        for wi, w in enumerate(WIND_CATEGORIES, start=1):
            for snow in (False, True):
                desc = f"Precipitación {p.lower()}, viento {w.lower()}" + (", con nieve" if snow else "")
                members.append(WeatherMember(weather_key(p, w, snow), p, pi, w, wi, snow, desc))
    return members
