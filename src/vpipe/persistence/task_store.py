"""Durable, leased task queue on SQLAlchemy (SQLite adapter).

The queue is the control-plane dispatch surface that drives workers. Lease
tokens are fencing tokens: an ack/nack presenting a token that no longer
matches the row's live lease is rejected, which is what prevents an
expired-and-reclaimed worker from double-completing a task.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Enum, Integer, String, Text, UniqueConstraint, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.clock import Clock
from vpipe.core.context import current_correlation, new_correlation
from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec, TaskStatus
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin

if TYPE_CHECKING:  # pragma: no cover - typing-only, avoids a runtime import cycle
    from vpipe.core.ports.repository import UnitOfWork

_logger = get_logger("vpipe.persistence.task_store")


class TaskORM(Base, TenantMixin, TimestampMixin):
    """Control-plane task row. Uniqueness of idempotency_key is per tenant."""

    __tablename__ = "tasks"
    __table_args__ = (
        UniqueConstraint("tenant_id", "idempotency_key", name="uq_tasks_tenant_idempotency"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid4)
    workflow_id: Mapped[str | None] = mapped_column(String, nullable=True)
    # Run-correlation (D3); always populated by enqueue and threaded onto every
    # emitted event/log for a task's run.
    correlation_id: Mapped[UUID] = mapped_column(Uuid())
    worker: Mapped[str] = mapped_column(String, index=True)
    entity_type: Mapped[str] = mapped_column(String)
    entity_id: Mapped[str] = mapped_column(String)
    priority: Mapped[int] = mapped_column(Integer, default=0)
    attempt: Mapped[int] = mapped_column(Integer, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, default=5)
    status: Mapped[TaskStatus] = mapped_column(
        Enum(TaskStatus, native_enum=False, length=16),
        default=TaskStatus.PENDING,
        index=True,
    )
    idempotency_key: Mapped[str] = mapped_column(String)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    lease_token: Mapped[UUID | None] = mapped_column(Uuid(), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    payload: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)


class ProcessedTaskORM(Base, TenantMixin):
    """Dedup marker written by the WorkerRunner (T8) in the worker's commit txn."""

    __tablename__ = "processed_tasks"
    __table_args__ = (
        UniqueConstraint("tenant_id", "idempotency_key", name="uq_processed_tenant_idempotency"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid4)
    idempotency_key: Mapped[str] = mapped_column(String)


def _to_leased(row: TaskORM) -> LeasedTask:
    """Map a freshly-leased ORM row to the transport model. Called inside the txn."""
    assert row.lease_token is not None and row.lease_expires_at is not None
    return LeasedTask(
        id=row.id,
        tenant_id=row.tenant_id,
        worker=row.worker,
        entity_type=row.entity_type,
        entity_id=row.entity_id,
        workflow_id=row.workflow_id,
        correlation_id=row.correlation_id,
        payload=row.payload or {},
        attempt=row.attempt,
        max_retries=row.max_retries,
        idempotency_key=row.idempotency_key,
        lease_token=row.lease_token,
        lease_expires_at=row.lease_expires_at,
    )


class SqliteTaskQueue(TaskQueue):
    """SQLite-backed leased queue. Claims serialise on the database write lock."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def _find_existing(
        self, session: AsyncSession, tenant_id: UUID, idempotency_key: str,
    ) -> UUID | None:
        stmt = select(TaskORM.id).where(
            TaskORM.tenant_id == tenant_id,
            TaskORM.idempotency_key == idempotency_key,
        )
        return (await session.execute(stmt)).scalar_one_or_none()

    def _build_orm(
        self, spec: TaskSpec, task_id: UUID, idempotency_key: str,
        correlation_id: UUID, now: datetime,
    ) -> TaskORM:
        return TaskORM(
            id=task_id,
            tenant_id=spec.tenant_id,
            workflow_id=spec.workflow_id,
            correlation_id=correlation_id,
            worker=spec.worker,
            entity_type=spec.entity_type,
            entity_id=spec.entity_id,
            priority=spec.priority,
            attempt=0,
            max_retries=spec.max_retries,
            status=TaskStatus.PENDING,
            idempotency_key=idempotency_key,
            available_at=spec.available_at or now,
            payload=spec.payload or {},
        )

    async def enqueue(self, spec: TaskSpec, *, uow: UnitOfWork | None = None) -> UUID:
        now = self._clock.now()
        task_id = uuid4()
        idempotency_key = spec.idempotency_key or str(task_id)
        # Every stored task carries a run-correlation. The engine sets spec.correlation_id
        # on dispatch (D3); a direct enqueue outside a run inherits the ambient correlation
        # (or mints one). This is why LeasedTask.correlation_id is always populated.
        correlation_id = spec.correlation_id or current_correlation() or new_correlation()

        if uow is not None:
            # Join the caller's transaction so follow-ups + state commit atomically.
            session: AsyncSession = uow.session  # SqlAlchemyUnitOfWork exposes .session (T13)
            existing = await self._find_existing(session, spec.tenant_id, idempotency_key)
            if existing is not None:
                return existing
            session.add(self._build_orm(spec, task_id, idempotency_key, correlation_id, now))
            await session.flush()
            return task_id

        async with self._session_factory() as session:
            async with session.begin():
                existing = await self._find_existing(session, spec.tenant_id, idempotency_key)
                if existing is not None:
                    _logger.debug("task.enqueue.dedup", idempotency_key=idempotency_key)
                    return existing
                session.add(self._build_orm(spec, task_id, idempotency_key, correlation_id, now))
        return task_id

    async def dequeue(
        self, worker: str, *, lease: timedelta, max_tasks: int = 1
    ) -> list[LeasedTask]:
        now = self._clock.now()
        leased: list[LeasedTask] = []
        async with self._session_factory() as session:
            async with session.begin():
                # Reclaim leases whose deadline has passed: back to PENDING, attempt+1.
                reclaim_stmt = select(TaskORM).where(
                    TaskORM.worker == worker,
                    TaskORM.status == TaskStatus.LEASED,
                    TaskORM.lease_expires_at < now,
                )
                for expired in (await session.execute(reclaim_stmt)).scalars().all():
                    expired.status = TaskStatus.PENDING
                    expired.attempt += 1
                    expired.lease_token = None
                    expired.lease_expires_at = None
                    expired.available_at = now
                    _logger.info(
                        "task.lease.reclaimed", task_id=str(expired.id),
                        worker=worker, attempt=expired.attempt,
                    )

                stmt = (
                    select(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.PENDING,
                        TaskORM.available_at <= now,
                    )
                    .order_by(TaskORM.priority.desc(), TaskORM.created_at.asc())
                    .limit(max_tasks)
                )
                for row in (await session.execute(stmt)).scalars().all():
                    row.status = TaskStatus.LEASED
                    row.lease_token = uuid4()
                    row.lease_expires_at = now + lease
                    leased.append(_to_leased(row))
        return leased

    async def ack(self, task_id: UUID, lease_token: UUID) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id)
                if row is None:
                    raise InvariantViolation(f"ack: task {task_id} not found")
                if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(f"ack: stale lease token for task {task_id}")
                row.status = TaskStatus.SUCCEEDED
                row.lease_token = None
                row.lease_expires_at = None

    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None:
        """Renew a live lease (fenced). Absolute renewal: expiry becomes now + by."""
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id)
                if row is None:
                    raise InvariantViolation(f"extend_lease: task {task_id} not found")
                if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(f"extend_lease: stale lease token for task {task_id}")
                row.lease_expires_at = now + by

    async def nack(
        self, task_id: UUID, lease_token: UUID, *, error: str, retry_in: timedelta | None,
    ) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id)
                if row is None:
                    raise InvariantViolation(f"nack: task {task_id} not found")
                if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(f"nack: stale lease token for task {task_id}")
                row.last_error = error
                row.lease_token = None
                row.lease_expires_at = None
                if retry_in is None:
                    # Terminal failure: dead-letter immediately. The runner only
                    # passes retry_in=None for a non-retryable error, or for a
                    # retryable one that has exhausted max_retries -- either way,
                    # there is nothing to gain (and a paid API call to lose) by
                    # re-running the same failure again.
                    row.status = TaskStatus.DEAD
                    _logger.warning(
                        "task.dead_lettered", task_id=str(row.id), worker=row.worker,
                        entity_type=row.entity_type, entity_id=row.entity_id,
                        attempts=row.attempt, last_error=error,
                    )
                else:
                    row.status = TaskStatus.PENDING
                    row.attempt += 1
                    row.available_at = now + retry_in

    async def defer(
        self, task_id: UUID, lease_token: UUID, *, until: datetime, reason: str,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id)
                if row is None:
                    raise InvariantViolation(f"defer: task {task_id} not found")
                if row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(f"defer: stale lease token for task {task_id}")
                # Park, NOT a failure: attempt is left untouched so a multi-hour
                # wait (quota reset) never exhausts max_retries or burns the key.
                row.status = TaskStatus.PENDING
                row.lease_token = None
                row.lease_expires_at = None
                row.available_at = until
                row.last_error = reason
                _logger.info(
                    "task.deferred", task_id=str(row.id), worker=row.worker,
                    until=until.isoformat(), reason=reason,
                )
