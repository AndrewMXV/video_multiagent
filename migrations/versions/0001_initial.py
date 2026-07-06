"""initial schema

Revision ID: 0001_initial
Revises:
Create Date: 2026-07-06

"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _timestamps() -> list[sa.Column]:
    """Fresh created_at/updated_at columns (Columns can't be shared across tables)."""
    return [
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    ]


def _create_core() -> None:
    op.create_table(
        "tenants",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("slug", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        *_timestamps(),
        sa.UniqueConstraint("slug", name="uq_tenants_slug"),
    )

    op.create_table(
        "movies",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("title", sa.String(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("genre", sa.String(), nullable=True),
        sa.Column("studio", sa.String(), nullable=True),
        sa.Column("release_year", sa.Integer(), nullable=True),
        sa.Column("duration", sa.Float(), nullable=True),
        sa.Column("source_path", sa.String(), nullable=False),
        sa.Column("subtitle_path", sa.String(), nullable=True),
        sa.Column("metadata", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("status", sa.String(), nullable=False),
        *_timestamps(),
        sa.UniqueConstraint("tenant_id", "source_path", name="uq_movies_tenant_source_path"),
    )
    op.create_index("ix_movies_tenant_id", "movies", ["tenant_id"])

    op.create_table(
        "clips",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("movie_id", sa.Uuid(), nullable=False),
        sa.Column("start_time", sa.Float(), nullable=False),
        sa.Column("end_time", sa.Float(), nullable=False),
        sa.Column("duration", sa.Float(), nullable=False),
        sa.Column("viral_score", sa.Float(), nullable=True),
        sa.Column("emotion", sa.String(), nullable=True),
        sa.Column("characters", sa.JSON(), nullable=False, server_default=sa.text("'[]'")),
        sa.Column("transcript", sa.Text(), nullable=True),
        sa.Column("status", sa.String(), nullable=False),
        *_timestamps(),
        sa.ForeignKeyConstraint(["movie_id"], ["movies.id"], name="fk_clips_movie_id"),
    )
    op.create_index("ix_clips_tenant_id", "clips", ["tenant_id"])
    op.create_index("ix_clips_movie_id", "clips", ["movie_id"])

    op.create_table(
        "tasks",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("workflow_id", sa.String(), nullable=True),
        sa.Column(
            "correlation_id", sa.Uuid(), nullable=False
        ),  # D3: run-correlation, matches TaskORM
        sa.Column("worker", sa.String(), nullable=False),
        sa.Column("entity_type", sa.String(), nullable=False),
        sa.Column("entity_id", sa.String(), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("attempt", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("max_retries", sa.Integer(), nullable=False, server_default=sa.text("5")),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("idempotency_key", sa.String(), nullable=False),
        # ORM: TaskORM.available_at is Mapped[datetime] (not Optional) -> NOT NULL.
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("lease_token", sa.Uuid(), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("payload", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("last_error", sa.Text(), nullable=True),
        *_timestamps(),
        sa.UniqueConstraint("tenant_id", "idempotency_key", name="uq_tasks_tenant_idempotency"),
    )
    op.create_index("ix_tasks_tenant_id", "tasks", ["tenant_id"])
    op.create_index("ix_tasks_worker", "tasks", ["worker"])

    # processed_tasks mirrors T14 ProcessedTaskORM(Base, TenantMixin) EXACTLY:
    # columns id, tenant_id, idempotency_key (+ UNIQUE(tenant_id, idempotency_key)).
    # NO created_at — ProcessedTaskORM does NOT use TimestampMixin.
    op.create_table(
        "processed_tasks",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("idempotency_key", sa.String(), nullable=False),
        sa.UniqueConstraint("tenant_id", "idempotency_key", name="uq_processed_tenant_idempotency"),
    )
    op.create_index("ix_processed_tasks_tenant_id", "processed_tasks", ["tenant_id"])

    op.create_table(
        "outbox",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("meta", sa.JSON(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("event_id", name="uq_outbox_event_id"),
    )
    op.create_index("ix_outbox_tenant_id", "outbox", ["tenant_id"])
    op.create_index("ix_outbox_published_at", "outbox", ["published_at"])
    op.create_index("ix_outbox_event_type", "outbox", ["event_type"])

    # workflow_instances mirrors T15 WorkflowInstanceORM EXACTLY:
    # workflow_id is the STRING PRIMARY KEY (no separate `id` column, and the PK
    # itself supplies UNIQUE(workflow_id) — do NOT add a second UniqueConstraint).
    op.create_table(
        "workflow_instances",
        sa.Column("workflow_id", sa.String(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("definition", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("current_step", sa.String(), nullable=True),
        sa.Column("state", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("version", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("result", sa.JSON(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        *_timestamps(),
    )
    op.create_index("ix_workflow_instances_tenant_id", "workflow_instances", ["tenant_id"])

    # processed_advances mirrors T15 ProcessedAdvanceORM(Base) EXACTLY:
    # composite PRIMARY KEY (workflow_id, causation_event_id) ONLY — no `id`,
    # no `created_at`, no `tenant_id`, no separate UniqueConstraint.
    op.create_table(
        "processed_advances",
        sa.Column("workflow_id", sa.String(), primary_key=True),
        sa.Column("causation_event_id", sa.Uuid(), primary_key=True),
    )


def _create_stubs() -> None:
    op.create_table(
        "channels",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("platform", sa.String(), nullable=False),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("branding_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("subtitle_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("music_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column(
            "advertisement_profile", sa.JSON(), nullable=False, server_default=sa.text("'{}'")
        ),
        sa.Column("publishing_schedule", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column("publishing_rules", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        *_timestamps(),
    )
    op.create_index("ix_channels_tenant_id", "channels", ["tenant_id"])

    op.create_table(
        "publications",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("channel_id", sa.Uuid(), nullable=True),
        sa.Column("clip_id", sa.Uuid(), nullable=True),
        sa.Column("platform", sa.String(), nullable=False),
        sa.Column("external_id", sa.String(), nullable=True),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
    )
    op.create_index("ix_publications_tenant_id", "publications", ["tenant_id"])

    op.create_table(
        "analytics",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("publication_id", sa.Uuid(), nullable=True),
        sa.Column("views", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("likes", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("comments", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("shares", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("collected_at", sa.DateTime(timezone=True), nullable=True),
        *_timestamps(),
    )
    op.create_index("ix_analytics_tenant_id", "analytics", ["tenant_id"])

    op.create_table(
        "compliance_events",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("entity_type", sa.String(), nullable=False),
        sa.Column("entity_id", sa.String(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("details", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )
    op.create_index("ix_compliance_events_tenant_id", "compliance_events", ["tenant_id"])


def upgrade() -> None:
    _create_core()
    _create_stubs()


def downgrade() -> None:
    op.drop_table("analytics")
    op.drop_table("compliance_events")
    op.drop_table("publications")
    op.drop_table("channels")
    op.drop_table("processed_advances")
    op.drop_table("workflow_instances")
    op.drop_table("outbox")
    op.drop_table("processed_tasks")
    op.drop_table("tasks")
    op.drop_table("clips")  # FK -> movies, drop first
    op.drop_table("movies")
    op.drop_table("tenants")
