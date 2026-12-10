# Databricks notebook source
# MAGIC %md
# MAGIC # Lakeflow Job · crear o actualizar
# MAGIC Crea el Job del pipeline (o lo actualiza si ya existe uno con el mismo nombre) a partir de
# MAGIC `vuelos.jobs.definition`: la definición vive en el repo y re-ejecutar este notebook es idempotente.
# MAGIC
# MAGIC - `source=git`: el Job hace checkout de la rama de GitHub en cada corrida (requiere la credencial
# MAGIC   de GitHub vinculada en *Settings → Linked accounts* del dueño del Job).
# MAGIC - `source=workspace`: el Job usa este Git folder tal como está (hay que hacer *Pull* antes).
# MAGIC - El trigger se crea **pausado**; se activa desde la UI del Job.

# COMMAND ----------

# QUÉ HACE: hace importable el paquete `vuelos`, donde vive toda la lógica (src/vuelos/).
# Sube dos niveles (notebooks/jobs/ → raíz) hasta la raíz del repo y agrega `src/` al sys.path.
# Por eso los notebooks son "puntos de entrada delgados": no tienen lógica de negocio, sólo llaman
# funciones del paquete, que además se prueban con pytest sin Databricks (carpeta tests/).
import os
import sys

REPO_SRC = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if REPO_SRC not in sys.path:
    sys.path.insert(0, REPO_SRC)

# COMMAND ----------

# QUÉ HACE: arma la definición completa del Job a partir del código del repo.
# - WorkspaceClient (SDK de Databricks) se autentica solo con el usuario que corre el notebook.
# - Widgets: env, source (git = el Job baja el código de GitHub en cada corrida; workspace = usa este
#   Git folder), git_url/git_branch, trigger (horario o llegada de archivos), notify_emails (por
#   defecto, el mail de quien lo corre) y run_now.
# - repo_root: la raíz de este Git folder, calculada desde la ruta del notebook (sólo para source=workspace).
# - build_job_settings (vuelos/jobs/definition.py) devuelve el diccionario del Job: las 10 tareas con
#   sus dependencias, reintentos y timeouts, los parámetros, tags, la cola, la alerta por duración,
#   los mails y el trigger (pausado). Es código puro y está testeado en tests/test_job_definition.py.
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

dbutils.widgets.text("env", "dev")
dbutils.widgets.dropdown("source", "git", ["git", "workspace"])
dbutils.widgets.text("git_url", "https://github.com/martinceriotti/ETL_DATA_ENG_CERIOTTI_GARRONE_TAMPLIN_TERAN")
dbutils.widgets.text("git_branch", "main")
dbutils.widgets.dropdown("trigger", "schedule", ["schedule", "file_arrival"])
dbutils.widgets.text("notify_emails", w.current_user.me().user_name)
dbutils.widgets.dropdown("run_now", "false", ["false", "true"])

from vuelos.common.config import load_settings
from vuelos.jobs.definition import build_job_settings, job_name

env = dbutils.widgets.get("env")
settings = load_settings(env)

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repo_root = notebook_path.rsplit("/notebooks/", 1)[0]  # raíz del Git folder

job_settings = build_job_settings(
    env=env,
    source=dbutils.widgets.get("source"),
    git_url=dbutils.widgets.get("git_url"),
    git_branch=dbutils.widgets.get("git_branch"),
    repo_root=repo_root,
    notify_emails=tuple(e.strip() for e in dbutils.widgets.get("notify_emails").split(",") if e.strip()),
    trigger=dbutils.widgets.get("trigger"),
    landing_path=settings.landing_path,
)
print(f"Job: {job_settings['name']} | tareas: {len(job_settings['tasks'])} | source: {dbutils.widgets.get('source')}")

# COMMAND ----------

# QUÉ HACE: crea el Job o lo actualiza si ya existe uno con el mismo nombre (idempotente).
# - Si existe, jobs/reset reemplaza TODA su definición por la del repo: el repo es la única fuente de
#   verdad y correr este notebook de nuevo no crea Jobs duplicados.
# - Si no existe, jobs/create lo crea. Si hay más de uno con ese nombre, corta para no pisar el equivocado.
# Imprime el link al Job.
existing = [j for j in w.jobs.list(name=job_name(env))]
if len(existing) > 1:
    raise RuntimeError(f"Hay {len(existing)} Jobs llamados {job_name(env)}: borrar los sobrantes")

if existing:
    job_id = existing[0].job_id
    w.api_client.do("POST", "/api/2.2/jobs/reset", body={"job_id": job_id, "new_settings": job_settings})
    print(f"Job actualizado: {job_id}")
else:
    job_id = w.api_client.do("POST", "/api/2.2/jobs/create", body=job_settings)["job_id"]
    print(f"Job creado: {job_id}")

print(f"{w.config.host.rstrip('/')}/jobs/{job_id}")

# COMMAND ----------

# QUÉ HACE: si run_now = true, lanza una corrida del Job recién creado/actualizado.
# Por defecto está en false para no gastar cómputo sin querer.
if dbutils.widgets.get("run_now") == "true":
    run = w.jobs.run_now(job_id=job_id)
    print(f"Corrida lanzada: run_id={run.run_id}")
