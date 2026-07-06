"""Analytics ORM stub — schema completeness only, no behavior (spec §6)."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class AnalyticsORM(Base, TenantMixin, TimestampMixin):
    """Per-publication engagement metrics collected from an external platform."""

    __tablename__ = "analytics"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    publication_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    views: Mapped[int] = mapped_column(default=0)
    likes: Mapped[int] = mapped_column(default=0)
    comments: Mapped[int] = mapped_column(default=0)
    shares: Mapped[int] = mapped_column(default=0)
    collected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    metrics: Mapped[dict] = mapped_column(PortableJSON, default=dict)
