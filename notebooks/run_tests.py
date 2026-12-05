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

exit_code = pytest.main([os.path.join(REPO_ROOT, "tests"), "-v", "-p", "no:cacheprovider"])
if exit_code != 0:
    raise SystemExit(f"pytest falló con código {exit_code}")
