"""increment 7: clip seo metadata + thumbnail ref columns

Revision ID: 0006
Revises: 0005
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.add_column(sa.Column("seo_title", sa.String(), nullable=True))
        batch.add_column(sa.Column("seo_description", sa.String(), nullable=True))
        batch.add_column(sa.Column("hashtags", sa.JSON(), nullable=False, server_default="[]"))
        batch.add_column(sa.Column("thumb_bucket", sa.String(), nullable=True))
        batch.add_column(sa.Column("thumb_key", sa.String(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.drop_column("thumb_key")
        batch.drop_column("thumb_bucket")
        batch.drop_column("hashtags")
        batch.drop_column("seo_description")
        batch.drop_column("seo_title")
