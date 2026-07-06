"""Transactional outbox: staging table, staging helper, and the relay.

The outbox turns the two-step "change state, then publish an event" into a
single atomic database write: events are inserted into the ``outbox`` table in
the SAME transaction that persists domain state (see
:class:`vpipe.persistence.unit_of_work.SqlAlchemyUnitOfWork`). A separate
:class:`OutboxRelay` loop later publishes unpublished rows and stamps
``published_at`` so each event is delivered at-least-once and never lost.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from sqlalchemy import DateTime, String, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.events import DomainEvent, EventMeta, event_from
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, utcnow

if TYPE_CHECKING:
    from structlog.stdlib import BoundLogger


class OutboxRecordORM(Base, TenantMixin):
    """One staged domain event awaiting publication to the event bus."""

    __tablename__ = "outbox"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    event_id: Mapped[uuid.UUID] = mapped_column(Uuid, unique=True, index=True)
    event_type: Mapped[str] = mapped_column(String(255), index=True)
    payload: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    meta: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, index=True
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, default=None
    )


async def stage_outbox(
    session: AsyncSession,
    tenant: TenantContext,
    events: list[tuple[DomainEvent, EventMeta]],
) -> None:
    """Insert staged events into the outbox, deduped on ``event_id``.

    De-dup happens twice: within the batch (same event handed in twice) and
    against rows already present (a redelivered handle re-staging the same
    event). This only ``add``s to the session — the caller's ``commit`` makes
    the rows durable in the SAME transaction as domain state.
    """
    if not events:
        return

    deduped: list[tuple[DomainEvent, EventMeta]] = []
    seen: set[uuid.UUID] = set()
    for event, meta in events:
        if meta.event_id in seen:
            continue
        seen.add(meta.event_id)
        deduped.append((event, meta))

    existing = set(
        (
            await session.execute(
                select(OutboxRecordORM.event_id).where(
                    OutboxRecordORM.event_id.in_([m.event_id for _, m in deduped])
                )
            )
        )
        .scalars()
        .all()
    )

    session.add_all(
        [
            OutboxRecordORM(
                id=uuid.uuid4(),
                tenant_id=tenant.tenant_id,
                event_id=meta.event_id,
                event_type=meta.event_type,
                payload=event.model_dump(mode="json"),
                meta=meta.model_dump(mode="json"),
            )
            for event, meta in deduped
            if meta.event_id not in existing
        ]
    )


class OutboxRelay:
    """Control-plane loop: publish unpublished outbox rows, then stamp them.

    Publish-then-stamp happens inside one transaction. Publishing precedes the
    ``published_at`` write, so a crash after publish but before commit merely
    re-publishes on the next pass (at-least-once) — never a lost event. On
    Postgres the select claims rows with ``FOR UPDATE SKIP LOCKED`` so multiple
    relay replicas never publish the same row twice; SQLite is single-writer.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        bus: EventBus,
        *,
        batch: int = 100,
        logger: BoundLogger | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._bus = bus
        self._batch = batch
        self._log = logger or get_logger("vpipe.persistence.outbox")

    async def run_once(self) -> int:
        """Publish up to ``batch`` unpublished rows; return how many were sent."""
        published = 0
        async with self._session_factory() as session, session.begin():
            stmt = (
                select(OutboxRecordORM)
                .where(OutboxRecordORM.published_at.is_(None))
                .order_by(OutboxRecordORM.created_at)
                .limit(self._batch)
            )
            if session.bind.dialect.name == "postgresql":
                stmt = stmt.with_for_update(skip_locked=True)
            records = (await session.execute(stmt)).scalars().all()
            for record in records:
                event = event_from(record.event_type, record.payload)
                meta = EventMeta.model_validate(record.meta)
                await self._bus.publish(event, meta=meta)
                record.published_at = datetime.now(tz=UTC)
                published += 1
        if published:
            self._log.info("outbox.relayed", count=published)
        return published

    async def run_forever(self, poll: timedelta) -> None:
        """Relay in a loop, sleeping ``poll`` whenever there is nothing to send."""
        while True:
            sent = await self.run_once()
            if sent == 0:
                await asyncio.sleep(poll.total_seconds())
