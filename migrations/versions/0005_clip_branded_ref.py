"""increment 6: clip branded ref columns

Revision ID: 0005
Revises: 0004
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.add_column(sa.Column("branded_bucket", sa.String(), nullable=True))
        batch.add_column(sa.Column("branded_key", sa.String(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.drop_column("branded_key")
        batch.drop_column("branded_bucket")
