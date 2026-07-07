"""increment 4: clip render ref columns

Revision ID: 0003
Revises: 0002
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.add_column(sa.Column("render_bucket", sa.String(), nullable=True))
        batch.add_column(sa.Column("render_key", sa.String(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.drop_column("render_key")
        batch.drop_column("render_bucket")
