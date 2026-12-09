# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Ingesta del clima horario (Open-Meteo)
# MAGIC Pide el clima ERA5 de los `top_n_airports` orígenes con más vuelos para `[start_date, end_date]`
# MAGIC y lo guarda tal como llega en `bronze.weather_hourly_raw`. Requiere `bronze.flights` y `bronze.airports`.
# MAGIC Los aeropuertos ya cargados para el mismo rango no se vuelven a pedir (`force_refresh` lo fuerza).
# MAGIC Toda la lógica está en `vuelos.bronze.weather_ingest`.

# COMMAND ----------

import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("batch_id", "")  # en el Job: {{job.run_id}}
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")
dbutils.widgets.text("top_n_airports", "")
dbutils.widgets.dropdown("force_refresh", "false", ["false", "true"])

from vuelos.bronze.weather_ingest import ingest_weather
from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id

overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date", "top_n_airports")}
settings = load_settings(dbutils.widgets.get("env"), overrides)
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
print(f"Catálogo: {settings.catalog} | rango: {settings.start_date} → {settings.end_date} | "
      f"top {settings.top_n_airports} | lote: {batch_id}")

# COMMAND ----------

# Sesión de Spark con el comportamiento que asume el pipeline (ver vuelos.common.session) y
# falla controlada para la demo de repair run (el Job pasa fail_at y task_name).
dbutils.widgets.text("fail_at", "")
dbutils.widgets.text("task_name", "")

from vuelos.common.failpoint import maybe_fail
from vuelos.common.session import configure_session

configure_session(spark)
maybe_fail(dbutils.widgets.get("task_name"), dbutils.widgets.get("fail_at"))

# COMMAND ----------

result = ingest_weather(spark, settings, batch_id, force_refresh=dbutils.widgets.get("force_refresh") == "true")
print(f"{result.source}: {result.status} | cargados={result.rows_loaded} | rechazados={result.rows_rejected}")

# COMMAND ----------

display(spark.table(settings.table("bronze", "ingest_log")).filter(f"batch_id = '{batch_id}'"))
