"""Pipeline settings from config.toml at the repo root.

Separate from replayer/config.py on purpose: that module needs python-dotenv and database settings,
and the Databricks side needs neither. The Git folder holds the same config.toml, so both sides read
one file and can't disagree about the compression factor.
"""

import tomllib
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class SlaConfig:
    compression_factor: float
    fallback_source: timedelta  # in source (Olist) time

    @property
    def fallback_replay(self) -> timedelta:
        """The fallback on the replay clock, compressed like every other time in the replay."""
        return self.fallback_source / self.compression_factor


def load_sla_config(path: Path = REPO_ROOT / "config.toml") -> SlaConfig:
    with path.open("rb") as f:
        raw = tomllib.load(f)
    return SlaConfig(
        compression_factor=float(raw["replay"]["compression_factor"]),
        fallback_source=timedelta(days=raw["sla"]["fallback_days"]),
    )


def load_metrics_window(path: Path = REPO_ROOT / "config.toml") -> timedelta:
    """Width of a gold.order_metrics window on the replay clock."""
    with path.open("rb") as f:
        raw = tomllib.load(f)
    return timedelta(minutes=raw["metrics"]["window_minutes"])
