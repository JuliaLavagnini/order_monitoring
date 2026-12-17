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
class FaultConfig:
    duplicate_rate: float = 0.0
    late_rate: float = 0.0
    missing_payment_rate: float = 0.0
    missing_shipment_rate: float = 0.0
    duplicate_delay_seconds: tuple[float, float] = (0.5, 5.0)
    late_delay_seconds: tuple[float, float] = (30.0, 300.0)

    def without_faults(self) -> "FaultConfig":
        """Same delays, every rate 0: the baseline run."""
        return FaultConfig(
            duplicate_delay_seconds=self.duplicate_delay_seconds, late_delay_seconds=self.late_delay_seconds
        )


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


def load_fault_config(path: Path = PROJECT_ROOT / "config.toml") -> FaultConfig:
    with path.open("rb") as f:
        raw = tomllib.load(f)["faults"]
    rates = {k: float(raw[k]) for k in ("duplicate_rate", "late_rate", "missing_payment_rate", "missing_shipment_rate")}
    if any(r < 0 for r in rates.values()) or sum(rates.values()) > 1:
        raise SystemExit("fault rates must be >= 0 and add up to at most 1 (one fault per order)")
    dup_min, dup_max = (float(x) for x in raw["duplicate_delay_seconds"])
    late_min, late_max = (float(x) for x in raw["late_delay_seconds"])
    return FaultConfig(**rates, duplicate_delay_seconds=(dup_min, dup_max), late_delay_seconds=(late_min, late_max))


def env_file(project_root: Path = PROJECT_ROOT) -> Path:
    """Which settings file to read: .env (local Docker) by default, .env.<name> when ORDER_MONITORING_ENV=<name>.

    Lets the same code target the local server or Azure SQL without editing files, e.g.
    `$env:ORDER_MONITORING_ENV = "azure"` in PowerShell reads .env.azure.
    """
    name = os.environ.get("ORDER_MONITORING_ENV", "").strip()
    return project_root / (f".env.{name}" if name else ".env")


def load_db_settings() -> DbSettings:
    path = env_file()
    if not path.exists():
        raise SystemExit(f"Settings file {path.name} not found (see .env.example)")
    load_dotenv(path)  # doesn't override variables already set in the environment
    try:
        return DbSettings(
            server=os.environ["SQL_SERVER"],
            database=os.environ["SQL_DATABASE"],
            user=os.environ["SQL_USER"],
            # SQL_PASSWORD for Azure; locally the replayer logs in as sa, whose password Docker also needs
            password=os.environ.get("SQL_PASSWORD") or os.environ["MSSQL_SA_PASSWORD"],
            trust_server_certificate=os.environ.get("SQL_TRUST_SERVER_CERTIFICATE", "no").lower() == "yes",
        )
    except KeyError as missing:
        raise SystemExit(f"Missing setting {missing} in {path.name} (see .env.example)") from None
