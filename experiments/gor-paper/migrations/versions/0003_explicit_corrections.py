"""Candidate explicit correction identity; isolated tests only."""
from pathlib import Path
from alembic import op
revision='0003_explicit_corrections'
down_revision='0002_raw_observations'
branch_labels=None
depends_on=None
def upgrade():
    with op.get_bind().connection.dbapi_connection.cursor() as cur:
        cur.execute((Path(__file__).resolve().parents[1]/'sql/0003_explicit_corrections.sql').read_text())
def downgrade():
    raise RuntimeError('append-only correction history has no destructive downgrade')
