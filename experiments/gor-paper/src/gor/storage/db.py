from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

EXPECTED_SCHEMA_REVISION = "0002_raw_observations"


def make_engine(url: str) -> Engine:
    return create_engine(url, pool_pre_ping=True, future=True)
