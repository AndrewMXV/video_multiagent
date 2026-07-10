"""Notifications ledger ORM + repo — exactly-once push dedupe (increment 12).

The MonitorBot records every message it sends here; a redelivery or restart
scans "notable events NOT in the ledger", so nothing is ever pushed twice.
"""
from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, String, UniqueConstraint, Uuid, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, TenantMixin


class NotificationORM(Base, TenantMixin):
    """One row per (kind, ref) already pushed to the operator channel."""

    __tablename__ = "notifications"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kind", "ref", name="uq_notifications_tenant_kind_ref"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid4)
    kind: Mapped[str] = mapped_column(String)
    ref: Mapped[str] = mapped_column(String)
    # Insert-only ledger: created_at only, matching migration 0009 exactly (a
    # TimestampMixin updated_at would drift from the migration — the inc-8
    # phantom-updated_at lesson).
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class NotificationsRepo:
    """Insert-only dedupe ledger, scoped to one tenant."""

    def __init__(self, session: AsyncSession, tenant_id: UUID) -> None:
        self._session = session
        self._tenant_id = tenant_id

    async def already_sent(self, kind: str, ref: str) -> bool:
        row = (
            await self._session.execute(
                select(NotificationORM.id).where(
                    NotificationORM.tenant_id == self._tenant_id,
                    NotificationORM.kind == kind,
                    NotificationORM.ref == ref,
                )
            )
        ).scalar_one_or_none()
        return row is not None

    async def mark_sent(self, kind: str, ref: str) -> None:
        self._session.add(
            NotificationORM(tenant_id=self._tenant_id, kind=kind, ref=ref)
        )
