"""Las tres consultas de la consigna (Gold A). Usan sólo fact_flights y las dimensiones."""

from __future__ import annotations


def q1_arrival_delay_rate_by_airline_month(gold: str) -> str:
    """Tasa de vuelos con llegada demorada 15+ min, por aerolínea y mes.
    Denominador: vuelos con llegada informada (cancelados y desviados no tienen llegada)."""
    return f"""
SELECT a.airline_iata,
       a.airline_name,
       d.month,
       d.month_name,
       COUNT(f.is_arr_delayed_15)                  AS flights_with_arrival,
       SUM(f.is_arr_delayed_15)                    AS arrivals_delayed_15,
       ROUND(AVG(f.is_arr_delayed_15) * 100, 2)    AS pct_arrivals_delayed_15
FROM {gold}.fact_flights f
JOIN {gold}.dim_airline a ON f.airline_key = a.airline_key
JOIN {gold}.dim_date d    ON f.date_key = d.date_key
GROUP BY a.airline_iata, a.airline_name, d.month, d.month_name
ORDER BY a.airline_iata, d.month
"""


def q2_departure_delay_by_weather_top10(gold: str) -> str:
    """Retraso promedio de salida según precipitación y viento, para los 10 orígenes con más vuelos.
    Excluye vuelos sin dato de clima y vuelos que no salieron (retraso de salida nulo)."""
    return f"""
WITH top_origins AS (
    SELECT origin_airport_key
    FROM {gold}.fact_flights
    GROUP BY origin_airport_key
    ORDER BY COUNT(*) DESC
    LIMIT 10
)
SELECT w.precipitation_category,
       w.wind_category,
       COUNT(f.departure_delay_min)              AS flights,
       ROUND(AVG(f.departure_delay_min), 2)      AS avg_departure_delay_min,
       ROUND(AVG(f.is_dep_delayed_15) * 100, 2)  AS pct_departures_delayed_15
FROM {gold}.fact_flights f
JOIN top_origins t       ON f.origin_airport_key = t.origin_airport_key
JOIN {gold}.dim_weather w ON f.weather_key = w.weather_key
WHERE w.weather_key <> -1
  AND f.departure_delay_min IS NOT NULL
GROUP BY w.precipitation_category, w.precipitation_order, w.wind_category, w.wind_order
ORDER BY w.precipitation_order, w.wind_order
"""


def q3_top10_routes_by_arrival_delay(gold: str) -> str:
    """Las 10 rutas (origen-destino) con mayor retraso promedio de llegada, con al menos 1.000 vuelos.
    'Vuelos' = vuelos programados de la ruta; el promedio es sobre los que tienen llegada informada."""
    return f"""
SELECT o.airport_iata                         AS origin,
       o.city                                 AS origin_city,
       de.airport_iata                        AS destination,
       de.city                                AS destination_city,
       COUNT(*)                               AS scheduled_flights,
       COUNT(f.arrival_delay_min)             AS flights_with_arrival,
       ROUND(AVG(f.arrival_delay_min), 2)     AS avg_arrival_delay_min
FROM {gold}.fact_flights f
JOIN {gold}.dim_airport o  ON f.origin_airport_key = o.airport_key
JOIN {gold}.dim_airport de ON f.destination_airport_key = de.airport_key
WHERE o.airport_key <> -1 AND de.airport_key <> -1
GROUP BY o.airport_iata, o.city, de.airport_iata, de.city
HAVING COUNT(*) >= 1000
ORDER BY avg_arrival_delay_min DESC
LIMIT 10
"""


QUERIES = {
    "1. Tasa de llegadas demoradas 15+ min por aerolínea y mes": q1_arrival_delay_rate_by_airline_month,
    "2. Retraso de salida por precipitación y viento (top 10 orígenes)": q2_departure_delay_by_weather_top10,
    "3. Top 10 rutas por retraso de llegada (>= 1.000 vuelos)": q3_top10_routes_by_arrival_delay,
}
