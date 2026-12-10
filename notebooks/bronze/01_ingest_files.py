# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Ingesta de los CSV de Kaggle
# MAGIC Full load idempotente de `airlines.csv`, `airports.csv` y `flights.csv` desde el Volume
# MAGIC `rawdata` a `bronze.airlines`, `bronze.airports`, `bronze.flights`.
# MAGIC Las filas mal formadas van a `bronze.ingest_rejects` y cada carga queda en `bronze.ingest_log`.
# MAGIC Toda la lógica está en `vuelos.bronze.csv_ingest`.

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

# QUÉ HACE: la ingesta propiamente dicha, ingest_all (vuelos/bronze/csv_ingest.py).
# Para cada CSV (airlines, airports, flights) del Volume /Volumes/<catálogo>/bronze/rawdata/:
#   1. Valida el encabezado contra el esperado (vuelos/bronze/csv_sources.py). Si no coincide, no
#      escribe nada y la tabla conserva la versión anterior.
#   2. Lee TODAS las columnas como texto (STRING): bronze es una copia fiel de la fuente; los tipos se
#      asignan en silver. Agrega columnas de linaje: archivo de origen, momento de carga y batch_id.
#   3. Separa las filas mal formadas (cantidad de campos distinta a la esperada) y las guarda en
#      bronze.ingest_rejects con el motivo.
#   4. Sobrescribe la tabla bronze con las filas válidas (full load). Por eso re-ejecutar no duplica.
#   5. Agrega una fila a bronze.ingest_log (fuente, estado, filas cargadas y rechazadas), salga bien o mal.
# Intenta los tres archivos aunque uno falle; al final, si alguno falló, la tarea falla (IngestError).
# Imprime una línea por fuente con el resultado.
results = ingest_all(spark, settings, batch_id)
for r in results:
    print(f"{r.source:<10} {r.status:<8} cargadas={r.rows_loaded:>10,} rechazadas={r.rows_rejected:>6,}")

# COMMAND ----------

# QUÉ HACE: muestra lo que registró ESTA corrida en bronze.ingest_log (filtra por batch_id).
# Es la trazabilidad que pide la consigna: qué fuente, cuándo, en qué lote, estado y filas
# cargadas/rechazadas. Los motivos de cada rechazo están en bronze.ingest_rejects.
display(spark.table(settings.table("bronze", "ingest_log")).filter(f"batch_id = '{batch_id}'"))
