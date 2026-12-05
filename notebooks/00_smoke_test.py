# Databricks notebook source
# MAGIC %md
# MAGIC # Smoke test
# MAGIC Verifica que el Git folder funciona: importa el paquete `vuelos` desde `src/`,
# MAGIC lee la configuración y comprueba acceso al catálogo.

# COMMAND ----------

import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")

from vuelos.common.config import load_settings

settings = load_settings(
    dbutils.widgets.get("env"),
    {"catalog": dbutils.widgets.get("catalog")},
)
print(settings)

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {settings.catalog}"))
