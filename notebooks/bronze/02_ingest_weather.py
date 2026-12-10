# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Ingesta del clima horario (Open-Meteo)
# MAGIC Pide el clima ERA5 de los `top_n_airports` orígenes con más vuelos para `[start_date, end_date]`
# MAGIC y lo guarda tal como llega en `bronze.weather_hourly_raw`. Requiere `bronze.flights` y `bronze.airports`.
# MAGIC Los aeropuertos ya cargados para el mismo rango no se vuelven a pedir (`force_refresh` lo fuerza).
# MAGIC Toda la lógica está en `vuelos.bronze.weather_ingest`.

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
# - Propios de esta tarea: start_date/end_date (rango de clima a pedir), top_n_airports (cuántos
#   orígenes, 50 por consigna) y force_refresh (volver a pedir aunque ya esté cargado).
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("batch_id", "")  # en el Job: {{job.run_id}}
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")
dbutils.widgets.text("top_n_airports", "")
dbutils.widgets.dropdown("force_refresh", "false", ["false", "true"])

from vuelos.bronze.weather_ingest import ingest_weather
from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id

overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date", "top_n_airports")}
settings = load_settings(dbutils.widgets.get("env"), overrides)
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
print(f"Catálogo: {settings.catalog} | rango: {settings.start_date} → {settings.end_date} | "
      f"top {settings.top_n_airports} | lote: {batch_id}")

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

# QUÉ HACE: descarga el clima horario de Open-Meteo, ingest_weather (vuelos/bronze/weather_ingest.py).
#   1. Elige los N aeropuertos de origen con más vuelos (cuenta en bronze.flights y toma las
#      coordenadas de bronze.airports).
#   2. Saltea los aeropuertos que ya tienen clima cargado para el mismo rango (caché): re-ejecutar o
#      reparar una corrida no vuelve a gastar llamadas. force_refresh=true los vuelve a pedir.
#   3. Estima el costo con la fórmula de la consigna (ubicaciones × días/14 × variables/10) y corta
#      ANTES de llamar si supera el límite diario de la API (vuelos/bronze/weather_api.py).
#   4. Pide el clima en grupos de coordenadas, respetando el límite por minuto y con reintentos ante
#      HTTP 429 o 5xx (vuelos/common/http.py). Cada grupo se escribe apenas llega: si la corrida falla a
#      mitad, lo ya descargado no se pierde.
#   5. Guarda el JSON de cada aeropuerto tal como llega en bronze.weather_hourly_raw (una fila por
#      aeropuerto y rango); se desarma en filas horarias recién en silver.
#   6. Lo que no se pudo cargar va a bronze.ingest_rejects y la corrida queda en bronze.ingest_log.
result = ingest_weather(spark, settings, batch_id, force_refresh=dbutils.widgets.get("force_refresh") == "true")
print(f"{result.source}: {result.status} | cargados={result.rows_loaded} | rechazados={result.rows_rejected}")

# COMMAND ----------

# QUÉ HACE: muestra lo que registró ESTA corrida en bronze.ingest_log (filtra por batch_id).
# Es la trazabilidad que pide la consigna: qué fuente, cuándo, en qué lote, estado y filas
# cargadas/rechazadas. Los motivos de cada rechazo están en bronze.ingest_rejects.
display(spark.table(settings.table("bronze", "ingest_log")).filter(f"batch_id = '{batch_id}'"))
