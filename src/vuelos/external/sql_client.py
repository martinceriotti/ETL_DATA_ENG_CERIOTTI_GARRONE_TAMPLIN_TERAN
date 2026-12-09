"""Acceso a gold desde fuera de Databricks, vía SQL Warehouse.

Autenticación preferida: service principal con OAuth máquina a máquina (client id + secret), que sólo
tiene lectura sobre gold. Como alternativa (p. ej. para depurar) acepta un token personal.
Las credenciales salen de variables de entorno (o de un archivo .env local): nunca del repositorio.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, Mapping

HOST = "DATABRICKS_SERVER_HOSTNAME"
HTTP_PATH = "DATABRICKS_HTTP_PATH"
CLIENT_ID = "DATABRICKS_CLIENT_ID"
CLIENT_SECRET = "DATABRICKS_CLIENT_SECRET"
TOKEN = "DATABRICKS_TOKEN"
CATALOG = "DATABRICKS_CATALOG"
SCOPES = "DATABRICKS_OAUTH_SCOPES"

# El secreto OAuth del service principal se genera con el scope más acotado: sólo consultas SQL de lectura.
# El token debe pedir exactamente ese scope (el SDK pide "all-apis" por defecto, que el secreto no permite).
DEFAULT_SCOPES = "sql:read:restricted-query"

OAUTH, PAT = "oauth-m2m", "pat"


@dataclass(frozen=True)
class ConnectionConfig:
    """Los secretos quedan fuera del repr: imprimir la config no los filtra."""

    server_hostname: str
    http_path: str
    auth: str
    catalog: str
    client_id: str | None = None
    client_secret: str | None = None
    token: str | None = None
    scopes: str = DEFAULT_SCOPES

    def __repr__(self) -> str:
        who = f"client_id={self.client_id}" if self.auth == OAUTH else "token=***"
        return (f"ConnectionConfig(server_hostname={self.server_hostname}, http_path={self.http_path}, "
                f"auth={self.auth}, {who}, scopes={self.scopes}, catalog={self.catalog})")


def config_from_env(env: Mapping[str, str] | None = None, default_catalog: str = "") -> ConnectionConfig:
    """Arma la configuración desde variables de entorno. OAuth (service principal) tiene prioridad."""
    env = os.environ if env is None else env
    get = lambda k: (env.get(k) or "").strip()  # noqa: E731

    host = get(HOST).removeprefix("https://").rstrip("/")
    http_path = get(HTTP_PATH)
    catalog = get(CATALOG) or default_catalog
    missing = [k for k, v in ((HOST, host), (HTTP_PATH, http_path)) if not v]
    if not catalog:
        missing.append(CATALOG)

    if get(CLIENT_ID) or get(CLIENT_SECRET):
        missing += [k for k in (CLIENT_ID, CLIENT_SECRET) if not get(k)]
        auth = OAUTH
    elif get(TOKEN):
        auth = PAT
    else:
        missing.append(f"{CLIENT_ID} + {CLIENT_SECRET} (o {TOKEN})")
        auth = ""

    if missing:
        raise ValueError("Faltan variables de entorno: " + ", ".join(missing) + ". Ver .env.example.")
    return ConnectionConfig(
        server_hostname=host, http_path=http_path, auth=auth, catalog=catalog,
        client_id=get(CLIENT_ID) or None, client_secret=get(CLIENT_SECRET) or None, token=get(TOKEN) or None,
        scopes=get(SCOPES) or DEFAULT_SCOPES,
    )


def connect(cfg: ConnectionConfig) -> Any:
    """Abre una conexión al SQL Warehouse (requiere el extra `client` del paquete)."""
    from databricks import sql  # import diferido: sólo hace falta en las máquinas que consultan

    if cfg.auth == OAUTH:
        from databricks.sdk.core import Config, oauth_service_principal

        def credentials_provider():
            return oauth_service_principal(Config(
                host=f"https://{cfg.server_hostname}",
                client_id=cfg.client_id,
                client_secret=cfg.client_secret,
                scopes=cfg.scopes,
            ))

        return sql.connect(server_hostname=cfg.server_hostname, http_path=cfg.http_path,
                           credentials_provider=credentials_provider)
    return sql.connect(server_hostname=cfg.server_hostname, http_path=cfg.http_path, access_token=cfg.token)


def fetch(connection: Any, query: str) -> tuple[list[str], list[tuple]]:
    """Ejecuta una consulta y devuelve (columnas, filas)."""
    with connection.cursor() as cursor:
        cursor.execute(query)
        columns = [d[0] for d in cursor.description]
        return columns, [tuple(r) for r in cursor.fetchall()]
