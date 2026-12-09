"""Definición del Lakeflow Job del pipeline (formato de la Jobs API 2.2).

Es código puro: arma el diccionario de settings y se testea sin Databricks.
`notebooks/jobs/create_job.py` lo usa para crear el Job o actualizarlo si ya existe.

DAG:
    tests ─┬─ bronze_files ─┬─ bronze_weather ──┐
           │                └─ silver_flights ──┼─ silver_weather ─┐
           └─ bronze_holidays ─ silver_holidays ─────────────────┴─ gold_star ─┬─ gold_ml
                                                                                └─ analytics_queries
"""

from __future__ import annotations

from dataclasses import dataclass, field

GIT = "git"
WORKSPACE = "workspace"
SCHEDULE = "schedule"
FILE_ARRIVAL = "file_arrival"

TIMEZONE = "America/Argentina/Buenos_Aires"


@dataclass(frozen=True)
class Task:
    key: str
    notebook: str  # ruta relativa a la raíz del repo, sin extensión
    depends_on: tuple[str, ...] = ()
    params: dict[str, str] = field(default_factory=dict)
    timeout_s: int = 3600
    max_retries: int = 1
    retry_interval_s: int = 60
    description: str = ""


TASKS: tuple[Task, ...] = (
    Task("tests", "notebooks/run_tests", timeout_s=1800, max_retries=0,
         description="pytest (lógica + Spark): si falla, no se toca ningún dato"),
    Task("bronze_files", "notebooks/bronze/01_ingest_files", ("tests",),
         description="CSV de Kaggle → bronze (full load idempotente)"),
    Task("bronze_holidays", "notebooks/bronze/03_ingest_holidays", ("tests",), timeout_s=900,
         max_retries=3, retry_interval_s=120, description="Nager.Date → bronze.holidays_raw"),
    Task("bronze_weather", "notebooks/bronze/02_ingest_weather", ("bronze_files",), timeout_s=5400,
         max_retries=3, retry_interval_s=300,
         description="Open-Meteo → bronze.weather_hourly_raw (caché: un reintento sólo pide lo que falta)"),
    Task("silver_flights", "notebooks/silver/build_silver", ("bronze_files",), {"unit": "flights"},
         description="airlines, airports, airport_code_map, flights + DQ"),
    Task("silver_weather", "notebooks/silver/build_silver", ("bronze_weather", "silver_flights"),
         {"unit": "weather"}, description="weather_hourly + DQ (requiere silver.airports)"),
    Task("silver_holidays", "notebooks/silver/build_silver", ("bronze_holidays",), {"unit": "holidays"},
         timeout_s=900, description="holidays + DQ"),
    Task("gold_star", "notebooks/gold/build_gold", ("silver_flights", "silver_weather", "silver_holidays"),
         {"unit": "star"}, description="Modelo estrella + grants a gold_readers"),
    Task("gold_ml", "notebooks/gold/build_gold", ("gold_star",), {"unit": "ml"},
         description="ml_flight_delay_training + diccionario + contabilidad de filas"),
    Task("analytics_queries", "notebooks/gold/analytics_queries", ("gold_star",), timeout_s=900,
         description="Las tres consultas de la consigna"),
)

# Parámetros del Job: llegan a todas las tareas como widgets (pisan los de la tarea con igual nombre).
# Vacío = usar el valor de conf/settings.toml para ese entorno.
JOB_PARAMETERS: tuple[tuple[str, str], ...] = (
    ("env", "dev"),
    ("catalog", ""),
    ("start_date", ""),
    ("end_date", ""),
    ("top_n_airports", ""),
    ("force_refresh", "false"),
    ("gold_readers", ""),
    ("fail_at", ""),
)


def job_name(env: str) -> str:
    return f"tpi-vuelos-pipeline-{env}"


def validate_dag(tasks: tuple[Task, ...] = TASKS) -> None:
    """Claves únicas, dependencias existentes y sin ciclos."""
    keys = [t.key for t in tasks]
    if len(keys) != len(set(keys)):
        raise ValueError("Claves de tarea duplicadas")
    by_key = {t.key: t for t in tasks}
    for t in tasks:
        missing = set(t.depends_on) - by_key.keys()
        if missing:
            raise ValueError(f"{t.key} depende de tareas inexistentes: {sorted(missing)}")
    done: set[str] = set()
    visiting: set[str] = set()

    def visit(k: str) -> None:
        if k in done:
            return
        if k in visiting:
            raise ValueError(f"Ciclo en el DAG que pasa por {k}")
        visiting.add(k)
        for d in by_key[k].depends_on:
            visit(d)
        visiting.discard(k)
        done.add(k)

    for k in keys:
        visit(k)
    reserved = {name for name, _ in JOB_PARAMETERS}
    for t in tasks:
        clash = reserved & t.params.keys()
        if clash:
            raise ValueError(f"{t.key}: parámetros de tarea que pisaría el Job: {sorted(clash)}")


def _notebook_task(task: Task, source: str, repo_root: str | None) -> dict:
    path = task.notebook if source == GIT else f"{repo_root.rstrip('/')}/{task.notebook}"
    return {
        "notebook_path": path,
        "source": "GIT" if source == GIT else "WORKSPACE",
        "base_parameters": {
            **task.params,
            "batch_id": "{{job.run_id}}",  # mismo lote en todas las tareas y en el repair run
            "task_name": "{{task.name}}",
        },
    }


def build_job_settings(
    *,
    env: str,
    source: str = GIT,
    git_url: str | None = None,
    git_branch: str = "main",
    repo_root: str | None = None,
    notify_emails: tuple[str, ...] = (),
    trigger: str = SCHEDULE,
    landing_path: str | None = None,
    paused: bool = True,
) -> dict:
    """Settings del Job para `jobs/create` (o `new_settings` de `jobs/reset`)."""
    validate_dag()
    if source == GIT and not git_url:
        raise ValueError("source=git requiere git_url")
    if source == WORKSPACE and not repo_root:
        raise ValueError("source=workspace requiere repo_root")
    if source not in (GIT, WORKSPACE):
        raise ValueError(f"source desconocido: {source}")

    tasks = []
    for t in TASKS:
        task = {
            "task_key": t.key,
            "description": t.description,
            "notebook_task": _notebook_task(t, source, repo_root),
            "timeout_seconds": t.timeout_s,
            "max_retries": t.max_retries,
            "min_retry_interval_millis": t.retry_interval_s * 1000,
            "retry_on_timeout": t.max_retries > 0,
        }
        if t.depends_on:
            task["depends_on"] = [{"task_key": d} for d in t.depends_on]
        tasks.append(task)

    settings: dict = {
        "name": job_name(env),
        "description": "TPI Data Engineering · Grupo 3 · Medallion vuelos EE.UU. 2015 "
                       "(bronze → silver → gold). Definido en src/vuelos/jobs/definition.py.",
        "tags": {"proyecto": "tpi-vuelos", "grupo": "3", "entorno": env, "arquitectura": "medallion"},
        "parameters": [
            {"name": n, "default": env if n == "env" else d} for n, d in JOB_PARAMETERS
        ],
        "tasks": tasks,
        "max_concurrent_runs": 1,  # dos corridas a la vez escribirían las mismas tablas
        "queue": {"enabled": True},
        "timeout_seconds": 4 * 3600,
        "health": {"rules": [{"metric": "RUN_DURATION_SECONDS", "op": "GREATER_THAN", "value": 2 * 3600}]},
    }
    if source == GIT:
        settings["git_source"] = {"git_url": git_url, "git_provider": "gitHub", "git_branch": git_branch}
    if notify_emails:
        settings["email_notifications"] = {
            "on_failure": list(notify_emails),
            "on_duration_warning_threshold_exceeded": list(notify_emails),
        }
        # Cancelar a mano (p. ej. para cortar gasto) o saltear por la cola no es una falla: sin mail.
        settings["notification_settings"] = {"no_alert_for_canceled_runs": True,
                                             "no_alert_for_skipped_runs": True}
    status = "PAUSED" if paused else "UNPAUSED"
    if trigger == SCHEDULE:
        settings["schedule"] = {
            "quartz_cron_expression": "0 0 6 * * ?",  # todos los días 6:00
            "timezone_id": TIMEZONE,
            "pause_status": status,
        }
    elif trigger == FILE_ARRIVAL:
        if not landing_path:
            raise ValueError("trigger=file_arrival requiere landing_path")
        settings["trigger"] = {
            "pause_status": status,
            "file_arrival": {"url": landing_path.rstrip("/") + "/", "min_time_between_triggers_seconds": 600,
                             "wait_after_last_change_seconds": 300},
        }
    else:
        raise ValueError(f"trigger desconocido: {trigger}")
    return settings
