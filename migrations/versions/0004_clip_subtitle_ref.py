"""increment 5: clip subtitle ref columns

Revision ID: 0004
Revises: 0003
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.add_column(sa.Column("subtitled_bucket", sa.String(), nullable=True))
        batch.add_column(sa.Column("subtitled_key", sa.String(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.drop_column("subtitled_key")
        batch.drop_column("subtitled_bucket")
