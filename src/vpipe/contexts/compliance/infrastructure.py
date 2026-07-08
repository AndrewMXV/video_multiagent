"""Compliance events: audit-trail ORM + insert-only repository (alive since inc 8)."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, String, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin


class ComplianceEventORM(Base, TenantMixin):
    """An audit/compliance event recorded against an arbitrary entity."""

    __tablename__ = "compliance_events"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    entity_type: Mapped[str] = mapped_column(String(64))
    entity_id: Mapped[str] = mapped_column(String(255))
    event_type: Mapped[str] = mapped_column(String(128))
    details: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    # Insert-only audit log: created_at only, matching migration 0001 exactly
    # (a TimestampMixin updated_at column crashed the FIRST real qa INSERT --
    # the ORM-built test DBs had it, the migration-built live DB did not).
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class ComplianceRepo:
    """Insert-only audit log; every QA verdict (and future policy event) lands here."""

    def __init__(self, session, tenant_id) -> None:
        self._session = session
        self._tenant_id = tenant_id

    async def record(
        self, *, entity_type: str, entity_id: str, event_type: str, details: dict
    ) -> None:
        self._session.add(
            ComplianceEventORM(
                tenant_id=self._tenant_id,
                entity_type=entity_type,
                entity_id=entity_id,
                event_type=event_type,
                details=details,
            )
        )
