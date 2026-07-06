"""Compliance-event ORM stub — schema completeness only, no behavior (spec §6)."""
from __future__ import annotations

from uuid import UUID, uuid4

from sqlalchemy import String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class ComplianceEventORM(Base, TenantMixin, TimestampMixin):
    """An audit/compliance event recorded against an arbitrary entity."""

    __tablename__ = "compliance_events"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    entity_type: Mapped[str] = mapped_column(String(64))
    entity_id: Mapped[str] = mapped_column(String(255))
    event_type: Mapped[str] = mapped_column(String(128))
    details: Mapped[dict] = mapped_column(PortableJSON, default=dict)
