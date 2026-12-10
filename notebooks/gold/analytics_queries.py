# Databricks notebook source
# MAGIC %md
# MAGIC # Gold A · Consultas de la consigna
# MAGIC Las tres preguntas que el modelo estrella debe responder, usando sólo `fact_flights` y las dimensiones.
# MAGIC El SQL está en `vuelos.gold.queries`; acá se ejecuta y se muestra el resultado.

# COMMAND ----------

# QUÉ HACE: hace importable el paquete `vuelos`, donde vive toda la lógica (src/vuelos/).
# Sube dos niveles (notebooks/gold/ → raíz) hasta la raíz del repo y agrega `src/` al sys.path.
# Por eso los notebooks son "puntos de entrada delgados": no tienen lógica de negocio, sólo llaman
# funciones del paquete, que además se prueban con pytest sin Databricks (carpeta tests/).
import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

# QUÉ HACE: declara los parámetros (env, catalog) y carga la configuración con load_settings
# (vuelos/common/config.py). Importa QUERIES (vuelos/gold/queries.py): un diccionario
# título → función que arma el SQL para el esquema gold del entorno.
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")

from vuelos.common.config import load_settings
from vuelos.gold.queries import QUERIES

settings = load_settings(dbutils.widgets.get("env"), {"catalog": dbutils.widgets.get("catalog")})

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

# QUÉ HACE: ejecuta las tres consultas de la consigna e imprime el SQL y el resultado de cada una.
# Usan sólo fact_flights y las dimensiones (nunca silver):
#   1. Tasa de vuelos con llegada demorada 15+ min, por aerolínea y mes.
#   2. Retraso promedio de salida por categoría de precipitación y de viento, en los 10 orígenes con
#      más vuelos (excluye vuelos sin dato de clima y los que no salieron).
#   3. Las 10 rutas origen-destino con mayor retraso promedio de llegada, con al menos 1.000 vuelos.
for title, build_sql in QUERIES.items():
    sql = build_sql(settings.gold)
    print(f"{title}\n{sql}")
    display(spark.sql(sql))
