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

# Sesión de Spark con el comportamiento que asume el pipeline (ver vuelos.common.session) y
# falla controlada para la demo de repair run (el Job pasa fail_at y task_name).
dbutils.widgets.text("fail_at", "")
dbutils.widgets.text("task_name", "")

from vuelos.common.failpoint import maybe_fail
from vuelos.common.session import configure_session

configure_session(spark)
maybe_fail(dbutils.widgets.get("task_name"), dbutils.widgets.get("fail_at"))

# COMMAND ----------

# pytest corre dentro del proceso del notebook: si el paquete o los tests ya se importaron
# (corrida anterior, antes de un pull), Python reutiliza la versión vieja de sys.modules.
for name in list(sys.modules):
    if name == "vuelos" or name.startswith("vuelos.") or name == "conftest" or name.startswith("test_"):
        del sys.modules[name]

exit_code = pytest.main([os.path.join(REPO_ROOT, "tests"), "-v", "-p", "no:cacheprovider"])
if exit_code != 0:
    raise SystemExit(f"pytest falló con código {exit_code}")
