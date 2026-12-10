# Databricks notebook source
# MAGIC %md
# MAGIC # Tests
# MAGIC Corre `pytest` sobre `tests/` dentro de Databricks (donde hay Spark disponible).
# MAGIC Puede usarse como tarea del Job antes de la ingesta.

# COMMAND ----------

# QUÉ HACE: prepara el entorno para correr pytest dentro de Databricks.
# Calcula la raíz del repo (un nivel arriba de notebooks/) y agrega src/ al sys.path para que los tests
# importen el paquete `vuelos`. sys.dont_write_bytecode evita que Python intente crear __pycache__,
# que el Git folder no permite escribir.
import os
import sys

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
sys.dont_write_bytecode = True  # el Git folder no admite escribir __pycache__

# COMMAND ----------

# QUÉ HACE: lee la configuración y prepara una carpeta temporal para los tests de Spark.
# En serverless, Spark no puede leer el disco local del driver; por eso los tests que escriben CSV de
# prueba lo hacen en una subcarpeta _pytest del Volume (cada test borra lo suyo al terminar).
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")

from vuelos.common.config import load_settings

settings = load_settings(dbutils.widgets.get("env"), {"catalog": dbutils.widgets.get("catalog")})

# En serverless Spark no lee el disco local del driver: los tests de Spark escriben sus
# CSV de prueba en una subcarpeta temporal del Volume (se borra al terminar cada test).
os.environ["VUELOS_TEST_DIR"] = f"{settings.landing_path}/_pytest"
os.makedirs(os.environ["VUELOS_TEST_DIR"], exist_ok=True)

# COMMAND ----------

# QUÉ HACE: prepara la sesión de Spark y, si se pidió, provoca una falla a propósito.
# - configure_session (vuelos/common/session.py) apaga el modo ANSI de Spark: un valor inválido (por
#   ejemplo 'abc' en una columna numérica) se convierte en NULL en lugar de cortar la corrida, y los
#   controles de calidad lo cuentan. Serverless lo trae prendido por defecto; por eso se fija explícito.
# - maybe_fail (vuelos/common/failpoint.py): si el nombre de esta tarea (task_name = {{task.name}}) está
#   en el parámetro `fail_at`, lanza InjectedFailure ANTES de escribir datos. Es para la demo de repair
#   run: se corre con fail_at=silver_flights, la tarea falla y las siguientes no corren; un Repair run con
#   fail_at vacío re-ejecuta sólo la fallida y las que dependen de ella.
dbutils.widgets.text("fail_at", "")
dbutils.widgets.text("task_name", "")

from vuelos.common.failpoint import maybe_fail
from vuelos.common.session import configure_session

configure_session(spark)
maybe_fail(dbutils.widgets.get("task_name"), dbutils.widgets.get("fail_at"))

# COMMAND ----------

# QUÉ HACE: corre todos los tests (carpeta tests/) y hace fallar la tarea si alguno falla.
# Es la PRIMERA tarea del Job: si la lógica está rota, ninguna tarea siguiente toca datos.
# Antes borra de sys.modules las versiones ya importadas del paquete y de los tests: pytest corre
# dentro del mismo proceso del notebook y, sin esto, después de un Pull usaría el código viejo.
for name in list(sys.modules):
    if name == "vuelos" or name.startswith("vuelos.") or name == "conftest" or name.startswith("test_"):
        del sys.modules[name]

exit_code = pytest.main([os.path.join(REPO_ROOT, "tests"), "-v", "-p", "no:cacheprovider"])
if exit_code != 0:
    raise SystemExit(f"pytest falló con código {exit_code}")
