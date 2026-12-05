"""Ingesta de feriados públicos de EE.UU. (Nager.Date, F3 opcional) a bronze.holidays_raw.

Una llamada por año del rango [start_date, end_date]; se guarda la respuesta JSON tal como llega,
una fila por año. Re-ejecutar reemplaza los años pedidos (no duplica). Se guardan todos los
feriados que devuelve la API: el filtro a los federales (global = true) se hace en silver.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from vuelos.bronze.audit import (
    REJECTS_SCHEMA,
    IngestError,
    IngestResult,
    append_log,
    ensure_audit_tables,
    replace_rejects,
)
from vuelos.bronze.holidays_api import holidays_url, validate_holidays, years_in_range
from vuelos.common.config import Settings
from vuelos.common.http import ApiError, fetch_json
from vuelos.common.lineage import BATCH_ID, INGESTED_AT

HOLIDAYS_TABLE = "holidays_raw"
SOURCE_URL = "_source_url"

HOLIDAYS_SCHEMA = StructType([
    StructField("year", IntegerType(), False),
    StructField("response_json", StringType(), False),
    StructField(SOURCE_URL, StringType(), False),
    StructField(INGESTED_AT, TimestampType(), False),
    StructField(BATCH_ID, StringType(), False),
])


def ensure_holidays_table(spark: SparkSession, settings: Settings) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {settings.table("bronze", HOLIDAYS_TABLE)} (
            year INT NOT NULL COMMENT 'Año pedido',
            response_json STRING NOT NULL COMMENT 'Respuesta de Nager.Date para ese año, tal como llegó',
            {SOURCE_URL} STRING NOT NULL COMMENT 'URL del request',
            {INGESTED_AT} TIMESTAMP NOT NULL COMMENT 'Momento de la carga',
            {BATCH_ID} STRING NOT NULL COMMENT 'Lote (run id del Job o id manual)'
        ) COMMENT 'Feriados públicos de EE.UU. (Nager.Date API). Una fila por año pedido.'
    """)


def ingest_holidays(
    spark: SparkSession,
    settings: Settings,
    batch_id: str,
    *,
    session: requests.Session | None = None,
) -> IngestResult:
    """Carga los feriados de los años del rango. Lanza IngestError si algún año no cargó."""
    ensure_audit_tables(spark, settings)
    ensure_holidays_table(spark, settings)
    target = settings.table("bronze", HOLIDAYS_TABLE)
    template = settings.holidays_api_url
    started = datetime.now(timezone.utc)
    result = IngestResult(source=HOLIDAYS_TABLE, status="FAILED", rows_loaded=0, rows_rejected=0)
    rows, rejects = [], []

    try:
        http = session or requests.Session()
        for year in years_in_range(settings.start_date, settings.end_date):
            url = holidays_url(template, year)
            now = datetime.now(timezone.utc)
            try:
                payload = fetch_json(http, url, {})
                problem = validate_holidays(payload, year)
            except ApiError as exc:
                payload, problem = None, f"ApiError: {exc}"
            if problem:
                raw = json.dumps({"year": year}) if payload is None else json.dumps(payload)[:100_000]
                rejects.append((HOLIDAYS_TABLE, raw, problem[:4000], None, url, None, now, batch_id))
            else:
                rows.append((year, json.dumps(payload, separators=(",", ":")), url, now, batch_id))

        if rows:
            years = ", ".join(str(r[0]) for r in rows)
            (spark.createDataFrame(rows, HOLIDAYS_SCHEMA).write.format("delta").mode("overwrite")
             .option("replaceWhere", f"year IN ({years})").saveAsTable(target))
        result.rows_loaded = len(rows)
        result.rows_rejected = len(rejects)
        if rejects:
            result.error = f"{len(rejects)} años sin feriados; detalle en bronze.ingest_rejects"
        else:
            result.status = "SUCCESS"
    except Exception as exc:
        result.error = f"{type(exc).__name__}: {exc}"[:4000]
        result.rows_rejected = len(rejects)

    replace_rejects(spark, settings, HOLIDAYS_TABLE, spark.createDataFrame(rejects, REJECTS_SCHEMA))
    append_log(spark, settings, batch_id=batch_id, result=result, source_file=template,
               target_table=target, started_at=started, finished_at=datetime.now(timezone.utc))
    if result.status != "SUCCESS":
        raise IngestError(f"Ingesta de feriados incompleta (lote {batch_id}): {result.error}")
    return result
