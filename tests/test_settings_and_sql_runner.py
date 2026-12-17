"""Choosing the settings file (local vs Azure) and splitting T-SQL scripts on GO."""

import importlib.util
from pathlib import Path

import pytest

from replayer.config import env_file, load_db_settings

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("run_sql", ROOT / "scripts" / "run_sql.py")
run_sql = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(run_sql)

DB_VARS = (
    "SQL_SERVER",
    "SQL_DATABASE",
    "SQL_USER",
    "SQL_PASSWORD",
    "MSSQL_SA_PASSWORD",
    "SQL_TRUST_SERVER_CERTIFICATE",
)


@pytest.fixture
def clean_env(monkeypatch):
    for var in (*DB_VARS, "ORDER_MONITORING_ENV"):
        monkeypatch.delenv(var, raising=False)
    return monkeypatch


def test_env_file_defaults_to_dot_env(clean_env, tmp_path):
    assert env_file(tmp_path) == tmp_path / ".env"


def test_env_file_follows_order_monitoring_env(clean_env, tmp_path):
    clean_env.setenv("ORDER_MONITORING_ENV", "azure")
    assert env_file(tmp_path) == tmp_path / ".env.azure"


def test_missing_settings_file_stops_with_a_clear_message(clean_env):
    clean_env.setenv("ORDER_MONITORING_ENV", "does-not-exist")
    with pytest.raises(SystemExit, match=r"\.env\.does-not-exist not found"):
        load_db_settings()


def test_sql_password_is_preferred_over_the_sa_password(clean_env):
    for var, value in {
        "SQL_SERVER": "s",
        "SQL_DATABASE": "d",
        "SQL_USER": "u",
        "SQL_PASSWORD": "azure-pw",
        "MSSQL_SA_PASSWORD": "local-pw",
    }.items():
        clean_env.setenv(var, value)
    clean_env.setenv("ORDER_MONITORING_ENV", "example")  # .env.example exists and sets nothing that overrides these
    assert load_db_settings().password == "azure-pw"


def test_split_batches_on_go_lines():
    script = "CREATE TABLE a (x int);\nGO\n\nINSERT a VALUES (1);\n  go  \nSELECT 1;\nGO\n"
    assert run_sql.split_batches(script) == ["CREATE TABLE a (x int);", "INSERT a VALUES (1);", "SELECT 1;"]


def test_go_inside_a_line_is_not_a_separator():
    script = "SELECT 'GO' AS word;\n-- GO here is a comment\nGO"
    assert run_sql.split_batches(script) == ["SELECT 'GO' AS word;\n-- GO here is a comment"]


def test_repo_scripts_split_into_the_expected_batches():
    assert len(run_sql.split_batches((ROOT / "sql" / "002_create_order_events.sql").read_text())) == 1
    assert len(run_sql.split_batches((ROOT / "sql" / "003_create_export_watermark.sql").read_text())) == 2
