# Databricks notebook source
# MAGIC %md
# MAGIC # Silver · Construcción y controles de calidad
# MAGIC Un mismo notebook para las tres unidades de silver; el parámetro `unit` elige cuál:
# MAGIC - `flights` → `silver.airlines`, `silver.airports`, `silver.airport_code_map`, `silver.flights`
# MAGIC - `weather` → `silver.weather_hourly` (requiere `silver.airports`)
# MAGIC - `holidays` → `silver.holidays`
# MAGIC
# MAGIC Los resultados de los controles quedan en `silver.dq_results`; si falla uno bloqueante, la tarea falla.
# MAGIC Toda la lógica está en `vuelos.silver`.

# COMMAND ----------

import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

dbutils.widgets.dropdown("unit", "flights", ["flights", "weather", "holidays"])
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("batch_id", "")  # en el Job: {{job.run_id}}
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")

from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id
from vuelos.silver.build import run

unit = dbutils.widgets.get("unit")
overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date")}
settings = load_settings(dbutils.widgets.get("env"), overrides)
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
print(f"Unidad: {unit} | catálogo: {settings.catalog} | rango: {settings.start_date} → {settings.end_date} | lote: {batch_id}")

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

results = run(spark, settings, batch_id, unit)  # asignado para que el notebook no imprima la lista

# COMMAND ----------

display(spark.table(settings.table("silver", "dq_results")).filter(f"batch_id = '{batch_id}'"))
