"""Helpers Spark para controles de calidad y registro en silver.dq_results."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Mapping, Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from vuelos.common.config import Settings
from vuelos.common.quality import CheckResult, enforce, summarize

DQ_TABLE = "dq_results"

DQ_SCHEMA = StructType([
    StructField("batch_id", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("rule", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("failed_rows", LongType(), False),
    StructField("total_rows", LongType(), False),
    StructField("failed_ratio", DoubleType(), False),
    StructField("max_failed_ratio", DoubleType(), False),
    StructField("passed", BooleanType(), False),
    StructField("checked_at", TimestampType(), False),
])


def count_conditions(df: DataFrame, conditions: Mapping[str, Column]) -> dict[str, int]:
    """Cuenta en una sola pasada cuántas filas cumplen cada condición (más el total en '_total')."""
    aggs = [F.count(F.lit(1)).alias("_total")] + [
        F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, cond in conditions.items()
    ]
    row = df.agg(*aggs).first()
    return {k: int(row[k] or 0) for k in ["_total", *conditions]}


def count_duplicate_keys(df: DataFrame, keys: Sequence[str]) -> int:
    """Filas cuya clave está repetida o tiene algún componente nulo."""
    null_key = F.lit(False)
    for k in keys:
        null_key = null_key | F.col(k).isNull()
    nulls = df.filter(null_key).count()
    dups = (df.filter(~null_key).groupBy(*keys).count().filter("count > 1")
            .agg(F.sum("count").alias("n")).first()["n"])
    return nulls + int(dups or 0)


def count_orphans(df: DataFrame, key: str, dim: DataFrame, dim_key: str) -> int:
    """Filas con clave no nula que no existe en la dimensión."""
    return (df.filter(F.col(key).isNotNull())
            .join(dim.select(F.col(dim_key).alias(key)).distinct(), key, "left_anti").count())


def ensure_dq_table(spark: SparkSession, settings: Settings) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {settings.table("silver", DQ_TABLE)} (
            batch_id STRING COMMENT 'Lote (run id del Job o id manual)',
            table_name STRING COMMENT 'Tabla silver controlada',
            rule STRING COMMENT 'Nombre del control',
            severity STRING COMMENT 'error (bloquea el pipeline) o warn (sólo se registra)',
            failed_rows BIGINT COMMENT 'Filas que no cumplen el control',
            total_rows BIGINT COMMENT 'Filas evaluadas',
            failed_ratio DOUBLE COMMENT 'failed_rows / total_rows',
            max_failed_ratio DOUBLE COMMENT 'Tolerancia: el control pasa si failed_ratio <= este valor',
            passed BOOLEAN COMMENT 'Si el control pasó',
            checked_at TIMESTAMP COMMENT 'Momento del control (UTC)'
        ) COMMENT 'Resultados de los controles de calidad de silver. Una fila por control y lote; sólo se agregan filas.'
    """)


def record_and_enforce(spark: SparkSession, settings: Settings, batch_id: str, results: list[CheckResult]) -> None:
    """Guarda los resultados, los imprime y falla si algún control bloqueante no pasó."""
    ensure_dq_table(spark, settings)
    now = datetime.now(timezone.utc)
    rows = [(batch_id, r.table, r.rule, r.severity, r.failed_rows, r.total_rows, float(r.failed_ratio),
             float(r.max_failed_ratio), r.passed, now) for r in results]
    spark.createDataFrame(rows, DQ_SCHEMA).write.format("delta").mode("append").saveAsTable(
        settings.table("silver", DQ_TABLE))
    print(summarize(results))
    enforce(results)
