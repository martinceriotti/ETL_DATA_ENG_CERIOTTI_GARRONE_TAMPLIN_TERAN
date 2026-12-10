# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Ingesta de feriados de EE.UU. (Nager.Date, opcional)
# MAGIC Una llamada por año de `[start_date, end_date]`; guarda la respuesta tal como llega en
# MAGIC `bronze.holidays_raw`. No depende de las otras ingestas.
# MAGIC Toda la lógica está en `vuelos.bronze.holidays_ingest`.

# COMMAND ----------

# QUÉ HACE: hace importable el paquete `vuelos`, donde vive toda la lógica (src/vuelos/).
# Sube dos niveles (notebooks/bronze/ → raíz) hasta la raíz del repo y agrega `src/` al sys.path.
# Por eso los notebooks son "puntos de entrada delgados": no tienen lógica de negocio, sólo llaman
# funciones del paquete, que además se prueban con pytest sin Databricks (carpeta tests/).
import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

# QUÉ HACE: declara los parámetros (widgets) y arma la configuración de esta corrida.
# - En el Job, los widgets reciben los parámetros del Job (env, catalog, start_date, ...) y los de
#   la tarea: batch_id = {{job.run_id}}.
#   Corriendo el notebook a mano, se completan arriba de todo.
# - load_settings (vuelos/common/config.py) lee conf/settings.toml: primero [default], después la sección
#   del entorno ([dev], ...) y por último los widgets que NO estén vacíos. Vacío = usar el valor del TOML.
#   Así el mismo código corre contra otro catálogo o rango de fechas sin cambiar nada.
# - resolve_batch_id (vuelos/common/lineage.py): usa el run id del Job; si se corre a mano, genera uno.
#   Ese id identifica el lote en bronze.ingest_log, silver.dq_results y en las columnas de linaje.
# - Propios de esta tarea: start_date/end_date, de donde salen los años a pedir.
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

# QUÉ HACE: descarga los feriados de EE.UU. de Nager.Date (fuente opcional F3),
# ingest_holidays (vuelos/bronze/holidays_ingest.py).
#   - Una llamada por cada año del rango; la respuesta JSON se guarda tal como llega en
#     bronze.holidays_raw, una fila por año.
#   - Re-ejecutar reemplaza los años pedidos: no duplica.
#   - Se guardan todos los feriados que devuelve la API; el filtro a los nacionales se hace en silver.
#   - Si algún año no se pudo cargar, la tarea falla (y el Job la reintenta: 3 veces cada 2 minutos).
result = ingest_holidays(spark, settings, batch_id)
print(f"{result.source}: {result.status} | años cargados={result.rows_loaded} | rechazados={result.rows_rejected}")

# COMMAND ----------

# QUÉ HACE: muestra lo que registró ESTA corrida en bronze.ingest_log (filtra por batch_id).
# Es la trazabilidad que pide la consigna: qué fuente, cuándo, en qué lote, estado y filas
# cargadas/rechazadas. Los motivos de cada rechazo están en bronze.ingest_rejects.
display(spark.table(settings.table("bronze", "ingest_log")).filter(f"batch_id = '{batch_id}'"))
