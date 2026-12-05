# Databricks notebook source
# MAGIC %md
# MAGIC # Tests
# MAGIC Corre `pytest` sobre `tests/` dentro de Databricks (donde hay Spark disponible).
# MAGIC Puede usarse como tarea del Job antes de la ingesta.

# COMMAND ----------

import os
import sys

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
sys.dont_write_bytecode = True  # el Git folder no admite escribir __pycache__

# COMMAND ----------

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")

from vuelos.common.config import load_settings

settings = load_settings(dbutils.widgets.get("env"), {"catalog": dbutils.widgets.get("catalog")})

# En serverless Spark no lee el disco local del driver: los tests de Spark escriben sus
# CSV de prueba en una subcarpeta temporal del Volume (se borra al terminar cada test).
os.environ["VUELOS_TEST_DIR"] = f"{settings.landing_path}/_pytest"
os.makedirs(os.environ["VUELOS_TEST_DIR"], exist_ok=True)

# COMMAND ----------

exit_code = pytest.main([os.path.join(REPO_ROOT, "tests"), "-v", "-p", "no:cacheprovider"])
if exit_code != 0:
    raise SystemExit(f"pytest falló con código {exit_code}")
