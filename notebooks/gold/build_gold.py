# Databricks notebook source
# MAGIC %md
# MAGIC # Gold · Construcción y controles
# MAGIC El parámetro `unit` elige qué construir:
# MAGIC - `star` (Gold A) → `dim_date`, `dim_airline`, `dim_airport`, `dim_weather`, `fact_flights`
# MAGIC - `ml` (Gold B) → `ml_flight_delay_training`, `ml_data_dictionary`, `ml_row_accounting` (requiere `dim_date`)
# MAGIC
# MAGIC Requiere silver completo. Los controles quedan en `silver.dq_results` (`table_name` = `gold.<tabla>`).
# MAGIC Toda la lógica está en `vuelos.gold`.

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

# QUÉ HACE: declara los parámetros (widgets) y arma la configuración de esta corrida.
# - En el Job, los widgets reciben los parámetros del Job (env, catalog, start_date, ...) y los de
#   la tarea: batch_id = {{job.run_id}} y `unit` (star = Gold A, ml = Gold B).
#   Corriendo el notebook a mano, se completan arriba de todo.
# - load_settings (vuelos/common/config.py) lee conf/settings.toml: primero [default], después la sección
#   del entorno ([dev], ...) y por último los widgets que NO estén vacíos. Vacío = usar el valor del TOML.
#   Así el mismo código corre contra otro catálogo o rango de fechas sin cambiar nada.
# - resolve_batch_id (vuelos/common/lineage.py): usa el run id del Job; si se corre a mano, genera uno.
#   Ese id identifica el lote en bronze.ingest_log, silver.dq_results y en las columnas de linaje.
# - gold_readers: a quién se le da permiso de lectura sobre gold (lo usa la unidad star).
dbutils.widgets.dropdown("unit", "star", ["star", "ml"])
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("batch_id", "")  # en el Job: {{job.run_id}}
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")
dbutils.widgets.text("gold_readers", "")

from vuelos.common.config import load_settings
from vuelos.common.lineage import resolve_batch_id
from vuelos.gold.build import run

unit = dbutils.widgets.get("unit")
overrides = {k: dbutils.widgets.get(k) for k in ("catalog", "start_date", "end_date", "gold_readers")}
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

# QUÉ HACE: construye la parte de gold pedida y evalúa sus controles, run (vuelos/gold/build.py).
# unit = star → build_star (Gold A, modelo estrella):
#   - Dimensiones (vuelos/gold/transforms.py), reconstruidas completas en cada corrida:
#       * dim_date: un día por fila (clave yyyymmdd), fin de semana, feriado y distancia al feriado.
#       * dim_airline y dim_airport: clave sustituta = hash estable del código IATA (misma clave en
#         cada corrida) y un miembro -1 "desconocido". dim_airport marca qué aeropuertos tienen clima.
#       * dim_weather: todas las combinaciones de precipitación × viento × nieve, más -1 = "sin dato".
#   - fact_flights: un vuelo programado por fila. A cada vuelo se le une el clima del origen en la
#     hora de salida (flights_with_weather): temperatura y viento de esa hora; precipitación y nieve de
#     la hora siguiente, porque Open-Meteo informa el acumulado de la hora anterior. Los vuelos sin
#     clima (orígenes fuera del top 50) quedan con weather_key = -1, así todo vuelo se une a todas las
#     dimensiones. Reemplaza sólo el rango de fechas.
#   - Comentarios de tabla y columna en Unity Catalog, y GRANT de lectura a gold_readers.
#   - Controles: conteo igual a silver, flight_id único, todas las FK existen en su dimensión, y que
#     casi todo vuelo de un origen con clima haya encontrado su hora.
# unit = ml → build_ml (Gold B, tabla de entrenamiento):
#   - Primero un control estático (vuelos/gold/ml_spec.py): si alguna predictora sale de columnas que
#     se conocen después de la salida (operación real, estado final, causas), corta antes de escribir.
#   - Población: vuelos completados (ni cancelados ni desviados) con clima en el origen.
#   - Objetivo label_arr_delay_15; predictoras de calendario, ruta, programación y clima; históricas
#     de los 28 días ANTERIORES al día del vuelo (aerolínea, origen, ruta), sin mirar al futuro.
#   - split temporal: train antes del 1/9, validation hasta el 1/11, test desde ahí (settings.toml).
#   - También escribe ml_data_dictionary (diccionario de datos) y ml_row_accounting (cuántas filas
#     entran y cuántas se excluyen, por motivo).
# Los resultados de los controles se guardan en silver.dq_results; si falla uno "error", la tarea falla.
results = run(spark, settings, batch_id, unit)  # asignado para que el notebook no imprima la lista

# COMMAND ----------

# QUÉ HACE: muestra los controles de calidad de ESTA corrida (silver.dq_results filtrado por batch_id).
# Cada fila es un control: tabla, nombre, severidad (error/warn), filas que fallan, total y si pasó.
display(spark.table(settings.table("silver", "dq_results")).filter(f"batch_id = '{batch_id}'"))

# COMMAND ----------

# QUÉ HACE: sólo para unit = ml, muestra dos evidencias para el informe:
#   1. ml_row_accounting: cuántos vuelos entran a la tabla de ML y cuántos se excluyen, por motivo.
#   2. Por partición (train/validation/test): filas, % de vuelos demorados 15+ min (el desbalance
#      de clases) y rango de fechas, para comprobar que el corte es temporal.
if unit == "ml":
    display(spark.table(settings.table("gold", "ml_row_accounting")))
    display(spark.sql(f"""
        SELECT split, COUNT(*) AS rows, ROUND(AVG(label_arr_delay_15) * 100, 2) AS pct_delayed_15,
               MIN(flight_date) AS desde, MAX(flight_date) AS hasta
        FROM {settings.table("gold", "ml_flight_delay_training")}
        GROUP BY split ORDER BY desde
    """))
