"""Immutable input manifest candidate; isolated test database only."""
from pathlib import Path
from alembic import op
revision = '0004_input_manifests'
down_revision = '0003_explicit_corrections'
branch_labels = None
depends_on = None


def upgrade():
    with op.get_bind().connection.dbapi_connection.cursor() as cur:
        cur.execute((Path(__file__).resolve().parents[1]/'sql/0004_input_manifests.sql').read_text())


def downgrade():
    raise RuntimeError('append-only input history has no destructive downgrade')
