import pytest

from vuelos.external.sql_client import OAUTH, PAT, config_from_env

BASE = {
    "DATABRICKS_SERVER_HOSTNAME": "https://adb-123.4.azuredatabricks.net/",
    "DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/abc",
}


def test_oauth_has_priority_and_host_is_normalized():
    cfg = config_from_env({**BASE, "DATABRICKS_CLIENT_ID": "app-id", "DATABRICKS_CLIENT_SECRET": "s3cr3t",
                           "DATABRICKS_TOKEN": "dapi"}, default_catalog="cat")
    assert cfg.auth == OAUTH
    assert cfg.server_hostname == "adb-123.4.azuredatabricks.net"
    assert cfg.catalog == "cat"


def test_pat_fallback():
    assert config_from_env({**BASE, "DATABRICKS_TOKEN": "dapi"}, default_catalog="cat").auth == PAT


def test_catalog_env_overrides_default():
    cfg = config_from_env({**BASE, "DATABRICKS_TOKEN": "x", "DATABRICKS_CATALOG": "vuelos_prod"}, default_catalog="cat")
    assert cfg.catalog == "vuelos_prod"


def test_secrets_not_in_repr():
    cfg = config_from_env({**BASE, "DATABRICKS_CLIENT_ID": "app-id", "DATABRICKS_CLIENT_SECRET": "s3cr3t"},
                          default_catalog="cat")
    assert "s3cr3t" not in repr(cfg) and "app-id" in repr(cfg)
    pat = config_from_env({**BASE, "DATABRICKS_TOKEN": "dapi-secret"}, default_catalog="cat")
    assert "dapi-secret" not in repr(pat)


@pytest.mark.parametrize("env, fragment", [
    ({}, "DATABRICKS_SERVER_HOSTNAME"),
    (BASE, "DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET"),
    ({**BASE, "DATABRICKS_CLIENT_ID": "app-id"}, "DATABRICKS_CLIENT_SECRET"),
])
def test_missing_variables(env, fragment):
    with pytest.raises(ValueError, match=fragment.replace("+", r"\+")):
        config_from_env(env, default_catalog="cat")


def test_default_scope_is_sql_and_overridable():
    base = {**BASE, "DATABRICKS_CLIENT_ID": "app-id", "DATABRICKS_CLIENT_SECRET": "s"}
    assert config_from_env(base, default_catalog="cat").scopes == "sql:read:restricted-query"
    assert config_from_env({**base, "DATABRICKS_OAUTH_SCOPES": "all-apis"}, default_catalog="cat").scopes == "all-apis"
