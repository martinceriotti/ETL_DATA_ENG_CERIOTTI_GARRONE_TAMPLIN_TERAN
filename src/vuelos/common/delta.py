"""Escritura idempotente en tablas Delta de Unity Catalog y comentarios."""

from __future__ import annotations

from typing import Mapping

from pyspark.sql import DataFrame, SparkSession

from vuelos.common.config import Settings


def sql_string(text: str) -> str:
    """Literal SQL entre comillas simples, con las comillas internas escapadas."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\'") + "'"


def comment_table(spark: SparkSession, table: str, comment: str) -> None:
    spark.sql(f"COMMENT ON TABLE {table} IS {sql_string(comment)}")


def comment_columns(spark: SparkSession, table: str, comments: Mapping[str, str]) -> None:
    for column, comment in comments.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {sql_string(comment)}")


def overwrite_table(spark: SparkSession, df: DataFrame, table: str, comment: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    comment_table(spark, table, comment)


def overwrite_range(spark: SparkSession, df: DataFrame, table: str, predicate: str, comment: str) -> None:
    """Reemplaza sólo las filas que cumplen el predicado (el rango procesado); crea la tabla si no existe."""
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(table):
        writer = writer.option("replaceWhere", predicate)
    writer.saveAsTable(table)
    comment_table(spark, table, comment)


def date_range(settings: Settings, column: str) -> str:
    return f"{column} BETWEEN DATE'{settings.start_date.isoformat()}' AND DATE'{settings.end_date.isoformat()}'"
