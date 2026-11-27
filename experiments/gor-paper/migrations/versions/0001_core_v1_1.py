"""core schema v1.1 (CR-001)

Revision ID: 0001_core_v1_1
Revises:
"""
from pathlib import Path

from alembic import op

revision = "0001_core_v1_1"
down_revision = None
branch_labels = None
depends_on = None

SQL = Path(__file__).resolve().parents[1] / "sql" / "0001_core_v1_1.sql"


def upgrade() -> None:
    # Raw DBAPI cursor without parameters: '%' in PL/pgSQL RAISE formats must not be
    # interpreted as driver placeholders.
    dbapi_conn = op.get_bind().connection.dbapi_connection
    with dbapi_conn.cursor() as cur:
        cur.execute(SQL.read_text(encoding="utf-8"))


def downgrade() -> None:
    # Append-only system: no downgrade path. Restore from backup instead.
    raise RuntimeError("downgrade is not supported for an append-only ledger")
