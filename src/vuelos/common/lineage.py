"""Columnas de linaje comunes a todas las tablas bronze y resolución del id de lote."""

from __future__ import annotations

import uuid

SOURCE_FILE = "_source_file"
FILE_MODIFIED_AT = "_file_modified_at"
INGESTED_AT = "_ingested_at"
BATCH_ID = "_batch_id"

LINEAGE_COLUMNS = (SOURCE_FILE, FILE_MODIFIED_AT, INGESTED_AT, BATCH_ID)


def resolve_batch_id(value: str | None) -> str:
    """Id del lote: el run id del Job si viene; si no (corrida manual), uno generado.

    Un valor sin resolver como "{{job.run_id}}" (notebook corrido a mano con el
    default del Job) se trata como vacío.
    """
    value = (value or "").strip()
    if not value or value.startswith("{{"):
        return f"manual-{uuid.uuid4().hex[:12]}"
    return value
