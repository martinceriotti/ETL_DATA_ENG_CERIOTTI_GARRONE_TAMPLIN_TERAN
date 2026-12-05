"""Tablas de auditoría de bronze, compartidas por todas las ingestas.

- bronze.ingest_rejects: lo que no pudo ingestarse y por qué (se reemplaza por fuente en cada carga).
- bronze.ingest_log: historial de cargas, una fila por fuente/archivo y lote (sólo se agregan filas).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from vuelos.common.config import Settings
from vuelos.common.lineage import BATCH_ID, FILE_MODIFIED_AT, INGESTED_AT, SOURCE_FILE

REJECTS_TABLE = "ingest_rejects"
LOG_TABLE = "ingest_log"

REJECTS_SCHEMA = StructType([
    StructField("source_table", StringType(), True),
    StructField("raw_record", StringType(), True),
    StructField("reject_reason", StringType(), True),
    StructField("parsed_fields", StringType(), True),
    StructField(SOURCE_FILE, StringType(), True),
    StructField(FILE_MODIFIED_AT, TimestampType(), True),
    StructField(INGESTED_AT, TimestampType(), True),
    StructField(BATCH_ID, StringType(), True),
])

LOG_SCHEMA = StructType([
    StructField("batch_id", StringType(), False),
    StructField("source_table", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("status", StringType(), False),
    StructField("rows_loaded", LongType(), True),
    StructField("rows_rejected", LongType(), True),
    StructField("started_at", TimestampType(), False),
    StructField("finished_at", TimestampType(), False),
    StructField("error", StringType(), True),
])


class IngestError(RuntimeError):
    """Al menos una fuente no pudo cargarse completa; el detalle queda en bronze.ingest_log."""


@dataclass
class IngestResult:
    source: str
    status: str
    rows_loaded: int | None = None
    rows_rejected: int | None = None
    error: str | None = None


def ensure_audit_tables(spark: SparkSession, settings: Settings) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {settings.table("bronze", REJECTS_TABLE)} (
            source_table STRING COMMENT 'Tabla bronze a la que iba el registro',
            raw_record STRING COMMENT 'Registro tal como llegó (línea del CSV o aeropuerto pedido a la API)',
            reject_reason STRING COMMENT 'Motivo del rechazo',
            parsed_fields STRING COMMENT 'Campos que se alcanzaron a parsear, como JSON',
            {SOURCE_FILE} STRING COMMENT 'Archivo o URL de origen',
            {FILE_MODIFIED_AT} TIMESTAMP COMMENT 'Última modificación del archivo de origen (null para APIs)',
            {INGESTED_AT} TIMESTAMP COMMENT 'Momento de la carga',
            {BATCH_ID} STRING COMMENT 'Lote (run id del Job o id manual)'
        ) COMMENT 'Registros que no pudieron ingestarse y por qué. Se reemplazan por fuente en cada carga.'
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {settings.table("bronze", LOG_TABLE)} (
            batch_id STRING COMMENT 'Lote (run id del Job o id manual)',
            source_table STRING COMMENT 'Tabla bronze cargada',
            source_file STRING COMMENT 'Archivo o URL de origen',
            target_table STRING COMMENT 'Nombre completo de la tabla destino',
            status STRING COMMENT 'SUCCESS o FAILED',
            rows_loaded BIGINT COMMENT 'Filas escritas en la tabla destino en esta carga',
            rows_rejected BIGINT COMMENT 'Registros enviados a ingest_rejects',
            started_at TIMESTAMP COMMENT 'Inicio de la carga (UTC)',
            finished_at TIMESTAMP COMMENT 'Fin de la carga (UTC)',
            error STRING COMMENT 'Mensaje de error si falló'
        ) COMMENT 'Historial de cargas a bronze: una fila por fuente y lote. Sólo se agregan filas.'
    """)


def replace_rejects(spark: SparkSession, settings: Settings, source_table: str, rejected: DataFrame) -> None:
    """Reemplaza los rechazos de una fuente (vacío = borra los anteriores)."""
    (rejected.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"source_table = '{source_table}'")
     .saveAsTable(settings.table("bronze", REJECTS_TABLE)))


def append_log(
    spark: SparkSession,
    settings: Settings,
    *,
    batch_id: str,
    result: IngestResult,
    source_file: str,
    target_table: str,
    started_at: datetime,
    finished_at: datetime,
) -> None:
    row = (batch_id, result.source, source_file, target_table, result.status, result.rows_loaded,
           result.rows_rejected, started_at, finished_at, result.error)
    (spark.createDataFrame([row], LOG_SCHEMA)
     .write.format("delta").mode("append").saveAsTable(settings.table("bronze", LOG_TABLE)))
