"""Settings: non-secret values from config.toml, connection details from environment variables (.env)."""

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class ReplayConfig:
    dataset_dir: Path
    seed: int
    sample_orders: int
    compression_factor: float
    tick_seconds: float
    batch_size: int


@dataclass(frozen=True)
class DbSettings:
    server: str
    database: str
    user: str
    password: str
    trust_server_certificate: bool

    def connection_string(self) -> str:
        # Encrypt=yes is the Driver 18 default and what Azure SQL requires. Locally the Docker server
        # has a self-signed certificate, so it has to be trusted explicitly; on Azure this stays "no".
        trust = "yes" if self.trust_server_certificate else "no"
        return (
            "DRIVER={ODBC Driver 18 for SQL Server};"
            f"SERVER={self.server};DATABASE={self.database};UID={self.user};PWD={self.password};"
            f"Encrypt=yes;TrustServerCertificate={trust};"
        )


def load_replay_config(path: Path = PROJECT_ROOT / "config.toml") -> ReplayConfig:
    with path.open("rb") as f:  # tomllib only accepts binary files
        raw = tomllib.load(f)
    replay = raw["replay"]
    return ReplayConfig(
        dataset_dir=PROJECT_ROOT / raw["data"]["dataset_dir"],
        seed=int(replay["seed"]),
        sample_orders=int(replay["sample_orders"]),
        compression_factor=float(replay["compression_factor"]),
        tick_seconds=float(replay["tick_seconds"]),
        batch_size=int(replay["batch_size"]),
    )


def load_db_settings() -> DbSettings:
    load_dotenv(PROJECT_ROOT / ".env")  # doesn't override variables already set in the environment
    try:
        return DbSettings(
            server=os.environ["SQL_SERVER"],
            database=os.environ["SQL_DATABASE"],
            user=os.environ["SQL_USER"],
            password=os.environ["MSSQL_SA_PASSWORD"],
            trust_server_certificate=os.environ.get("SQL_TRUST_SERVER_CERTIFICATE", "no").lower() == "yes",
        )
    except KeyError as missing:
        raise SystemExit(f"Missing setting {missing} in .env (see .env.example)") from None
