# Databricks notebook source
# MAGIC %md
# MAGIC # Gold A · Consultas de la consigna
# MAGIC Las tres preguntas que el modelo estrella debe responder, usando sólo `fact_flights` y las dimensiones.
# MAGIC El SQL está en `vuelos.gold.queries`; acá se ejecuta y se muestra el resultado.

# COMMAND ----------

import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")

from vuelos.common.config import load_settings
from vuelos.gold.queries import QUERIES

settings = load_settings(dbutils.widgets.get("env"), {"catalog": dbutils.widgets.get("catalog")})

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

for title, build_sql in QUERIES.items():
    sql = build_sql(settings.gold)
    print(f"{title}\n{sql}")
    display(spark.sql(sql))
