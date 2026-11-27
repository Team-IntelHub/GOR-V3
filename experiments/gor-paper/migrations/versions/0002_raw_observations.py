"""raw HTTP observations (M1-02)

Revision ID: 0002_raw_observations
Revises: 0001_core_v1_1
"""
from pathlib import Path

from alembic import op

revision = "0002_raw_observations"
down_revision = "0001_core_v1_1"
branch_labels = None
depends_on = None

SQL = Path(__file__).resolve().parents[1] / "sql" / "0002_raw_observations.sql"


def upgrade() -> None:
    dbapi_conn = op.get_bind().connection.dbapi_connection
    with dbapi_conn.cursor() as cur:
        cur.execute(SQL.read_text(encoding="utf-8"))


def downgrade() -> None:
    raise RuntimeError("downgrade is not supported for an append-only ledger")
