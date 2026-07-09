"""Publications: per-upload records + insert-only repository (alive since inc 9).

The ORM matches migration 0001 EXACTLY (the compliance lesson, applied at
design time this increment: the stub used to carry a phantom ``meta`` column
and a ``platform_video_id`` name the migration never created — aligned before
the first real INSERT instead of after it crashed a run).
"""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, TenantMixin, TimestampMixin


class PublicationORM(Base, TenantMixin, TimestampMixin):
    """A clip published (or scheduled) to a channel on an external platform."""

    __tablename__ = "publications"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    channel_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)  # channels inc
    clip_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True, index=True)
    platform: Mapped[str] = mapped_column(String)
    external_id: Mapped[str | None] = mapped_column(String, nullable=True)
    status: Mapped[str] = mapped_column(String)
    scheduled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class PublicationsRepo:
    """Insert-only publication history; one row per successful upload."""

    def __init__(self, session, tenant_id) -> None:
        self._session = session
        self._tenant_id = tenant_id

    async def record_published(
        self, *, clip_id: UUID, platform: str, external_id: str, published_at: datetime
    ) -> None:
        self._session.add(
            PublicationORM(
                tenant_id=self._tenant_id,
                clip_id=clip_id,
                platform=platform,
                external_id=external_id,
                status="published",
                published_at=published_at,
            )
        )
