"""Publication ORM stub — schema completeness only, no behavior (spec §6)."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class PublicationORM(Base, TenantMixin, TimestampMixin):
    """A clip published (or scheduled) to a channel on an external platform."""

    __tablename__ = "publications"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    channel_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    clip_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    platform: Mapped[str] = mapped_column(String(64))
    platform_video_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="pending")
    scheduled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    meta: Mapped[dict] = mapped_column(PortableJSON, default=dict)
