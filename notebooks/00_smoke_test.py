# Databricks notebook source
# MAGIC %md
# MAGIC # Smoke test
# MAGIC Verifica que el Git folder funciona: importa el paquete `vuelos` desde `src/`,
# MAGIC lee la configuración y comprueba acceso al catálogo.

# COMMAND ----------

# QUÉ HACE: hace importable el paquete `vuelos`, donde vive toda la lógica (src/vuelos/).
# Sube un nivel (notebooks/ → raíz) hasta la raíz del repo y agrega `src/` al sys.path.
# Por eso los notebooks son "puntos de entrada delgados": no tienen lógica de negocio, sólo llaman
# funciones del paquete, que además se prueban con pytest sin Databricks (carpeta tests/).
import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

# QUÉ HACE: lee la configuración del entorno (conf/settings.toml + widgets) y la imprime.
# Si esto funciona, el Git folder está bien conectado y el paquete se importa desde src/.
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "")

from vuelos.common.config import load_settings

settings = load_settings(
    dbutils.widgets.get("env"),
    {"catalog": dbutils.widgets.get("catalog")},
)
print(settings)

# COMMAND ----------

# QUÉ HACE: lista los esquemas del catálogo configurado. Si aparecen bronze, silver y gold,
# el usuario tiene permisos sobre el catálogo y Unity Catalog responde.
display(spark.sql(f"SHOW SCHEMAS IN {settings.catalog}"))
