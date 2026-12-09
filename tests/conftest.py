import os
import shutil
import uuid

import pytest


@pytest.fixture(scope="session")
def spark():
    """SparkSession activa en Databricks; local[1] fuera de él. Se salta si no hay pyspark."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from vuelos.common.session import configure_session

    session = SparkSession.getActiveSession()
    if session is None and os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        session = SparkSession.builder.getOrCreate()
    if session is None:
        session = SparkSession.builder.master("local[1]").appName("vuelos-tests").getOrCreate()
    configure_session(session)  # mismo comportamiento que el pipeline, sea cual sea el entorno
    return session


@pytest.fixture
def spark_tmp_dir(tmp_path):
    """Carpeta que Spark puede leer.

    En serverless Spark no lee el disco local del driver: run_tests.py define
    VUELOS_TEST_DIR apuntando a un Volume y acá se crea (y borra) una subcarpeta única.
    """
    base = os.environ.get("VUELOS_TEST_DIR")
    if not base:
        yield str(tmp_path)
        return
    path = os.path.join(base, uuid.uuid4().hex)
    os.makedirs(path)
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)
