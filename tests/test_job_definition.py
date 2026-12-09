from pathlib import Path

import pytest

from vuelos.common.failpoint import InjectedFailure, maybe_fail
from vuelos.jobs.definition import (
    FILE_ARRIVAL, GIT, TASKS, WORKSPACE, Task, build_job_settings, job_name, validate_dag,
)

REPO = Path(__file__).resolve().parents[1]
GIT_URL = "https://github.com/org/repo"


def _by_key(settings):
    return {t["task_key"]: t for t in settings["tasks"]}


def test_dag_is_valid():
    validate_dag()


def test_every_notebook_exists_in_repo():
    # En el workspace de Databricks los notebooks se ven sin extensión; en un clon local, con .py.
    for t in TASKS:
        assert (REPO / f"{t.notebook}.py").exists() or (REPO / t.notebook).exists(), t.notebook


def test_dag_order_follows_medallion():
    deps = {t.key: set(t.depends_on) for t in TASKS}
    assert deps["tests"] == set()
    assert deps["bronze_weather"] == {"bronze_files"}  # el top N sale de bronze.flights
    assert {"bronze_weather", "silver_flights"} <= deps["silver_weather"]  # necesita silver.airports
    assert deps["gold_star"] == {"silver_flights", "silver_weather", "silver_holidays"}
    assert deps["gold_ml"] == {"gold_star"}


def test_cycle_and_missing_dependency_are_rejected():
    with pytest.raises(ValueError, match="Ciclo"):
        validate_dag((Task("a", "x", ("b",)), Task("b", "x", ("a",))))
    with pytest.raises(ValueError, match="inexistentes"):
        validate_dag((Task("a", "x", ("zz",)),))


def test_task_params_cannot_shadow_job_params():
    with pytest.raises(ValueError, match="pisaría"):
        validate_dag((Task("a", "x", params={"env": "prod"}),))


def test_git_settings():
    s = build_job_settings(env="dev", git_url=GIT_URL, notify_emails=("a@b.c",))
    assert s["name"] == job_name("dev")
    assert s["git_source"] == {"git_url": GIT_URL, "git_provider": "gitHub", "git_branch": "main"}
    tasks = _by_key(s)
    nb = tasks["silver_weather"]["notebook_task"]
    assert nb["source"] == "GIT" and nb["notebook_path"] == "notebooks/silver/build_silver"
    assert nb["base_parameters"] == {"unit": "weather", "batch_id": "{{job.run_id}}", "task_name": "{{task.name}}"}
    assert {d["task_key"] for d in tasks["gold_star"]["depends_on"]} == {"silver_flights", "silver_weather", "silver_holidays"}
    assert "depends_on" not in tasks["tests"]
    assert tasks["bronze_weather"]["max_retries"] >= 2 and tasks["bronze_weather"]["retry_on_timeout"]
    assert tasks["tests"]["max_retries"] == 0
    params = {p["name"]: p["default"] for p in s["parameters"]}
    assert params["env"] == "dev" and params["fail_at"] == ""
    assert s["tags"]["entorno"] == "dev"
    assert s["max_concurrent_runs"] == 1
    assert s["schedule"]["pause_status"] == "PAUSED"
    assert s["email_notifications"]["on_failure"] == ["a@b.c"]
    assert s["notification_settings"]["no_alert_for_canceled_runs"] is True


def test_workspace_settings_use_absolute_paths():
    s = build_job_settings(env="dev", source=WORKSPACE, repo_root="/Workspace/Users/x/repo/")
    nb = _by_key(s)["tests"]["notebook_task"]
    assert nb["source"] == "WORKSPACE" and nb["notebook_path"] == "/Workspace/Users/x/repo/notebooks/run_tests"
    assert "git_source" not in s and "email_notifications" not in s


def test_file_arrival_trigger():
    s = build_job_settings(env="dev", git_url=GIT_URL, trigger=FILE_ARRIVAL,
                           landing_path="/Volumes/c/bronze/rawdata")
    assert s["trigger"]["file_arrival"]["url"] == "/Volumes/c/bronze/rawdata/"
    assert s["trigger"]["pause_status"] == "PAUSED" and "schedule" not in s


def test_invalid_combinations():
    with pytest.raises(ValueError):
        build_job_settings(env="dev", source=GIT)
    with pytest.raises(ValueError):
        build_job_settings(env="dev", source=WORKSPACE)
    with pytest.raises(ValueError):
        build_job_settings(env="dev", git_url=GIT_URL, trigger=FILE_ARRIVAL)


def test_failpoint():
    maybe_fail("silver_flights", "")
    maybe_fail("silver_flights", "gold_ml")
    maybe_fail("", "silver_flights")  # corrida manual sin task_name
    maybe_fail("{{task.name}}", "silver_flights")
    with pytest.raises(InjectedFailure, match="silver_flights"):
        maybe_fail("silver_flights", " gold_ml, silver_flights ")
