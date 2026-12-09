# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Ingesta de los CSV de Kaggle
# MAGIC Full load idempotente de `airlines.csv`, `airports.csv` y `flights.csv` desde el Volume
# MAGIC `rawdata` a `bronze.airlines`, `bronze.airports`, `bronze.flights`.
# MAGIC Las filas mal formadas van a `bronze.ingest_rejects` y cada carga queda en `bronze.ingest_log`.
# MAGIC Toda la lógica está en `vuelos.bronze.csv_ingest`.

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

from vuelos.bronze.csv_ingest import ingest_all
from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id

settings = load_settings(dbutils.widgets.get("env"), {"catalog": dbutils.widgets.get("catalog")})
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
print(f"Catálogo: {settings.catalog} | origen: {settings.landing_path} | lote: {batch_id}")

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

results = ingest_all(spark, settings, batch_id)
for r in results:
    print(f"{r.source:<10} {r.status:<8} cargadas={r.rows_loaded:>10,} rechazadas={r.rows_rejected:>6,}")

# COMMAND ----------

display(spark.table(settings.table("bronze", "ingest_log")).filter(f"batch_id = '{batch_id}'"))
