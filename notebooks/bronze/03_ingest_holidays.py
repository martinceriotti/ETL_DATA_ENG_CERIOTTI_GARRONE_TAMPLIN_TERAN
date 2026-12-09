# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Ingesta de feriados de EE.UU. (Nager.Date, opcional)
# MAGIC Una llamada por año de `[start_date, end_date]`; guarda la respuesta tal como llega en
# MAGIC `bronze.holidays_raw`. No depende de las otras ingestas.
# MAGIC Toda la lógica está en `vuelos.bronze.holidays_ingest`.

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

from vuelos.bronze.holidays_ingest import ingest_holidays
from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id

overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date")}
settings = load_settings(dbutils.widgets.get("env"), overrides)
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
print(f"Catálogo: {settings.catalog} | rango: {settings.start_date} → {settings.end_date} | lote: {batch_id}")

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

result = ingest_holidays(spark, settings, batch_id)
print(f"{result.source}: {result.status} | años cargados={result.rows_loaded} | rechazados={result.rows_rejected}")

# COMMAND ----------

display(spark.table(settings.table("bronze", "ingest_log")).filter(f"batch_id = '{batch_id}'"))
