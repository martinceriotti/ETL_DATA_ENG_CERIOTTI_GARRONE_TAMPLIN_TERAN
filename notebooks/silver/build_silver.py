# Databricks notebook source
# MAGIC %md
# MAGIC # Silver · Construcción y controles de calidad
# MAGIC Un mismo notebook para las tres unidades de silver; el parámetro `unit` elige cuál:
# MAGIC - `flights` → `silver.airlines`, `silver.airports`, `silver.airport_code_map`, `silver.flights`
# MAGIC - `weather` → `silver.weather_hourly` (requiere `silver.airports`)
# MAGIC - `holidays` → `silver.holidays`
# MAGIC
# MAGIC Los resultados de los controles quedan en `silver.dq_results`; si falla uno bloqueante, la tarea falla.
# MAGIC Toda la lógica está en `vuelos.silver`.

# COMMAND ----------

# QUÉ HACE: hace importable el paquete `vuelos`, donde vive toda la lógica (src/vuelos/).
# Sube dos niveles (notebooks/silver/ → raíz) hasta la raíz del repo y agrega `src/` al sys.path.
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
#   la tarea: batch_id = {{job.run_id}} y `unit`, que elige qué parte de silver construir.
#   Corriendo el notebook a mano, se completan arriba de todo.
# - load_settings (vuelos/common/config.py) lee conf/settings.toml: primero [default], después la sección
#   del entorno ([dev], ...) y por último los widgets que NO estén vacíos. Vacío = usar el valor del TOML.
#   Así el mismo código corre contra otro catálogo o rango de fechas sin cambiar nada.
# - resolve_batch_id (vuelos/common/lineage.py): usa el run id del Job; si se corre a mano, genera uno.
#   Ese id identifica el lote en bronze.ingest_log, silver.dq_results y en las columnas de linaje.
dbutils.widgets.dropdown("unit", "flights", ["flights", "weather", "holidays"])
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("batch_id", "")  # en el Job: {{job.run_id}}
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")

from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id
from vuelos.silver.build import run

unit = dbutils.widgets.get("unit")
overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date")}
settings = load_settings(dbutils.widgets.get("env"), overrides)
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
print(f"Unidad: {unit} | catálogo: {settings.catalog} | rango: {settings.start_date} → {settings.end_date} | lote: {batch_id}")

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

# QUÉ HACE: construye la unidad de silver pedida y evalúa sus controles, run (vuelos/silver/build.py).
# Según `unit`:
#   - flights → build_flights:
#       * silver.airlines y silver.airports: tipados y con clave única (coordenadas como DOUBLE).
#       * silver.airport_code_map: en octubre flights.csv trae ids numéricos en lugar de códigos IATA;
#         se infiere qué IATA es cada id comparando "firmas" de vuelo (aerolínea, número, distancia)
#         con los otros meses (build_airport_code_map en vuelos/silver/transforms.py).
#       * silver.flights: tipos, fecha del vuelo, salida programada en hora local, aeropuertos en IATA
#         (octubre traducido con el mapa) y clave flight_id. Incluye cancelados y desviados.
#   - weather → build_weather: desarma el JSON de bronze en una fila por aeropuerto y hora local
#     (silver.weather_hourly). Si una hora llegó en varias cargas, gana la más reciente.
#   - holidays → build_holidays: una fila por feriado y fecha (silver.holidays), con is_nationwide.
# Las tablas grandes (flights, weather_hourly) reemplazan sólo el rango [start_date, end_date]
# (replaceWhere, en vuelos/common/delta.py); las chicas se reconstruyen completas. Así re-ejecutar no duplica.
# Después corren los controles (claves únicas, huérfanos, conteo igual a bronze, coordenadas válidas, ...)
# y record_and_enforce (vuelos/silver/dq.py) los guarda en silver.dq_results. Si falla un control de
# severidad "error" (más allá de su tolerancia), la tarea falla y gold no corre.
results = run(spark, settings, batch_id, unit)  # asignado para que el notebook no imprima la lista

# COMMAND ----------

# QUÉ HACE: muestra los controles de calidad de ESTA corrida (silver.dq_results filtrado por batch_id).
# Cada fila es un control: tabla, nombre, severidad (error/warn), filas que fallan, total y si pasó.
display(spark.table(settings.table("silver", "dq_results")).filter(f"batch_id = '{batch_id}'"))
