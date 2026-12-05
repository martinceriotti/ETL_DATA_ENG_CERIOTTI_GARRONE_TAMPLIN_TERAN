"""Ingesta full load de los CSV de Kaggle a bronze.

Por cada archivo:
1. Valida el header (si no coincide, no se escribe nada y la tabla conserva la versión anterior).
2. Lee todas las columnas como STRING (copia fiel) en modo PERMISSIVE.
3. Separa filas válidas de mal formadas (cantidad de campos distinta a la esperada).
4. Sobrescribe la tabla bronze con las válidas y reemplaza los rechazos de esa fuente.
5. Agrega una fila a bronze.ingest_log, haya salido bien o mal.

Re-ejecutar no duplica: tablas y rechazos se reemplazan; sólo el log acumula historial.
"""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from vuelos.bronze.audit import (
    REJECTS_TABLE,
    IngestError,
    IngestResult,
    append_log,
    ensure_audit_tables,
    replace_rejects,
)
from vuelos.bronze.csv_sources import CSV_SOURCES, CsvSource, validate_header
from vuelos.common.config import Settings
from vuelos.common.lineage import BATCH_ID, FILE_MODIFIED_AT, INGESTED_AT, SOURCE_FILE

CORRUPT_COL = "_corrupt_record"


def raw_schema(columns: tuple[str, ...]) -> StructType:
    """Todas las columnas STRING más la columna donde Spark deja la línea mal formada."""
    return StructType(
        [StructField(c, StringType(), True) for c in columns]
        + [StructField(CORRUPT_COL, StringType(), True)]
    )


def read_raw_csv(spark: SparkSession, path: str, columns: tuple[str, ...], batch_id: str) -> DataFrame:
    """Lee un CSV sin inferir tipos y le agrega las columnas de linaje."""
    return (
        spark.read.format("csv")
        .schema(raw_schema(columns))
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COL)
        .load(path)
        .withColumn(SOURCE_FILE, F.col("_metadata.file_path"))
        .withColumn(FILE_MODIFIED_AT, F.col("_metadata.file_modification_time"))
        .withColumn(INGESTED_AT, F.current_timestamp())
        .withColumn(BATCH_ID, F.lit(batch_id))
    )


def split_valid_rejected(
    df: DataFrame, columns: tuple[str, ...], source_table: str
) -> tuple[DataFrame, DataFrame]:
    """Separa filas válidas de rechazadas.

    Los rechazos guardan la línea cruda, el motivo y lo que Spark alcanzó a parsear
    (como JSON, para que fuentes con distinto esquema compartan la tabla). Proyectar
    columnas de datos junto a _corrupt_record además evita la restricción de Spark sobre
    consultas que sólo referencian esa columna.
    """
    lineage = [SOURCE_FILE, FILE_MODIFIED_AT, INGESTED_AT, BATCH_ID]
    valid = df.filter(F.col(CORRUPT_COL).isNull()).select(*columns, *lineage)
    rejected = df.filter(F.col(CORRUPT_COL).isNotNull()).select(
        F.lit(source_table).alias("source_table"),
        F.col(CORRUPT_COL).alias("raw_record"),
        F.lit(f"Cantidad de campos distinta a la esperada ({len(columns)})").alias("reject_reason"),
        F.to_json(F.struct(*columns)).alias("parsed_fields"),
        *lineage,
    )
    return valid, rejected


def _read_header(path: str) -> str:
    with open(path, encoding="utf-8-sig") as fh:
        return fh.readline()


def ingest_source(spark: SparkSession, settings: Settings, source: CsvSource, batch_id: str) -> IngestResult:
    path = f"{settings.landing_path}/{source.filename}"
    target = settings.table("bronze", source.name)
    rejects_table = settings.table("bronze", REJECTS_TABLE)
    started = datetime.now(timezone.utc)
    result = IngestResult(source=source.name, status="FAILED")

    try:
        problem = validate_header(_read_header(path), source.columns)
        if problem:
            raise ValueError(problem)

        valid, rejected = split_valid_rejected(read_raw_csv(spark, path, source.columns, batch_id),
                                               source.columns, source.name)

        (valid.write.format("delta").mode("overwrite")
         .option("overwriteSchema", "true").saveAsTable(target))
        replace_rejects(spark, settings, source.name, rejected)

        spark.sql(f"COMMENT ON TABLE {target} IS '{source.comment}'")

        result.rows_loaded = spark.table(target).count()
        result.rows_rejected = spark.table(rejects_table).filter(F.col("source_table") == source.name).count()
        result.status = "SUCCESS"
    except Exception as exc:  # se registra en el log y se re-lanza al final en ingest_all
        result.error = f"{type(exc).__name__}: {exc}"[:4000]

    append_log(spark, settings, batch_id=batch_id, result=result, source_file=path, target_table=target,
               started_at=started, finished_at=datetime.now(timezone.utc))
    return result


def ingest_all(spark: SparkSession, settings: Settings, batch_id: str) -> list[IngestResult]:
    """Carga los tres CSV. Intenta todos aunque alguno falle; si hubo fallos, lanza IngestError."""
    ensure_audit_tables(spark, settings)
    results = [ingest_source(spark, settings, s, batch_id) for s in CSV_SOURCES]
    failed = [r for r in results if r.status != "SUCCESS"]
    if failed:
        detail = "; ".join(f"{r.source}: {r.error}" for r in failed)
        raise IngestError(f"Fallaron {len(failed)} de {len(results)} archivos (lote {batch_id}). {detail}")
    return results
