# Databricks notebook source
# MAGIC %md
# MAGIC # Gold · Construcción y controles
# MAGIC El parámetro `unit` elige qué construir:
# MAGIC - `star` (Gold A) → `dim_date`, `dim_airline`, `dim_airport`, `dim_weather`, `fact_flights`
# MAGIC - `ml` (Gold B) → `ml_flight_delay_training`, `ml_data_dictionary`, `ml_row_accounting` (requiere `dim_date`)
# MAGIC
# MAGIC Requiere silver completo. Los controles quedan en `silver.dq_results` (`table_name` = `gold.<tabla>`).
# MAGIC Toda la lógica está en `vuelos.gold`.

# COMMAND ----------

import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

dbutils.widgets.dropdown("unit", "star", ["star", "ml"])
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("batch_id", "")  # en el Job: {{job.run_id}}
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")
dbutils.widgets.text("gold_readers", "")

from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id
from vuelos.gold.build import run

unit = dbutils.widgets.get("unit")
overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date", "gold_readers")}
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

# COMMAND ----------

if unit == "ml":
    display(spark.table(settings.table("gold", "ml_row_accounting")))
    display(spark.sql(f"""
        SELECT split, COUNT(*) AS rows, ROUND(AVG(label_arr_delay_15) * 100, 2) AS pct_delayed_15,
               MIN(flight_date) AS desde, MAX(flight_date) AS hasta
        FROM {settings.table("gold", "ml_flight_delay_training")}
        GROUP BY split ORDER BY desde
    """))
