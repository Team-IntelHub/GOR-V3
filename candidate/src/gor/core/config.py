from __future__ import annotations

from pathlib import Path

import yaml
from pydantic_settings import BaseSettings, SettingsConfigDict

from gor.core.hashing import sha256_hex

CONFIG_DIR = Path(__file__).resolve().parents[3] / "config"
CONFIG_FILES = ("sources", "detectors", "risk", "execution", "audit", "evaluation")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="GOR_", env_file=".env", extra="ignore")

    # Owner role: DDL / migrations only.
    database_url: str = "postgresql+psycopg://gor_owner@localhost:5432/gor"
    # Application role: INSERT/SELECT only (spec §5 guards).
    app_database_url: str = "postgresql+psycopg://gor_app@localhost:5432/gor"
    mode: str = "live"  # live | replay


def load_yaml(name: str, config_dir: Path = CONFIG_DIR) -> dict:
    with open(config_dir / f"{name}.yaml", "rb") as fh:
        return yaml.safe_load(fh) or {}


def config_hashes(config_dir: Path = CONFIG_DIR) -> dict[str, str]:
    """Raw-byte hashes of every config file, for the replay manifest (spec §10.6)."""
    return {n: sha256_hex((config_dir / f"{n}.yaml").read_bytes()) for n in CONFIG_FILES}
