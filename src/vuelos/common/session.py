"""Configuración de la sesión de Spark que el pipeline asume.

Bronze guarda todo como texto; silver tipa con `cast`. El diseño es que un valor inválido
(p. ej. un horario "abc") quede en NULL y lo cuenten los controles de calidad (`silver.dq_results`),
que deciden si la corrida se bloquea según la tolerancia.

Con ANSI activado (default en los entornos serverless más nuevos y en Spark 4) ese mismo `cast`
lanza CAST_INVALID_INPUT y la tarea muere sin registrar nada. Por eso se fija explícitamente:
el resultado no depende de la versión del entorno en el que corre el Job o el notebook.
"""

from __future__ import annotations

SESSION_CONF = {
    "spark.sql.ansi.enabled": "false",
}


def configure_session(spark) -> None:
    for key, value in SESSION_CONF.items():
        spark.conf.set(key, value)
