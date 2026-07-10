"""Postgres TaskQueue adapter.

Same behaviour and contract as the SQLite queue (T14); the only difference is the
claim strategy: ``SELECT ... FOR UPDATE SKIP LOCKED`` lets many concurrent workers
dequeue disjoint tasks without blocking. Each claimed task gets its own fencing
``lease_token`` so an ack/nack from an expired-and-reclaimed lease is rejected.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.core.clock import Clock
from vpipe.core.context import current_correlation, new_correlation
from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec, TaskStatus
from vpipe.persistence.task_store import TaskORM

if TYPE_CHECKING:  # pragma: no cover - typing-only, avoids a runtime import cycle
    from vpipe.core.ports.repository import UnitOfWork

_logger = get_logger(__name__)


def _to_leased(row: TaskORM) -> LeasedTask:
    """Map a leased ORM row to the port DTO. Requires lease fields to be set."""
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


class PostgresTaskQueue(TaskQueue):
    """Durable leased-task queue backed by Postgres (SKIP LOCKED claim)."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def enqueue(self, spec: TaskSpec, *, uow: UnitOfWork | None = None) -> UUID:
        task_id = uuid4()
        idem = spec.idempotency_key or str(task_id)
        now = self._clock.now()
        # Every stored task carries a run-correlation (D3): the engine sets
        # spec.correlation_id on dispatch; a direct enqueue outside a run
        # inherits the ambient correlation (or mints one).
        correlation_id = spec.correlation_id or current_correlation() or new_correlation()
        values = dict(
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
            idempotency_key=idem,
            available_at=spec.available_at or now,
            lease_token=None,
            lease_expires_at=None,
            payload=spec.payload or {},
            last_error=None,
        )
        if uow is not None:
            # Join the caller's transaction (follow-ups + state commit atomically).
            return await self._insert(uow.session, values, spec.tenant_id, idem)
        async with self._session_factory() as session:
            async with session.begin():
                return await self._insert(session, values, spec.tenant_id, idem)

    async def _insert(
        self, session: AsyncSession, values: dict, tenant_id: UUID, idem: str
    ) -> UUID:
        stmt = (
            pg_insert(TaskORM)
            .values(**values)
            .on_conflict_do_nothing(
                index_elements=[TaskORM.tenant_id, TaskORM.idempotency_key]
            )
            .returning(TaskORM.id)
        )
        inserted = (await session.execute(stmt)).scalar_one_or_none()
        if inserted is not None:
            return inserted
        # Duplicate idempotency_key: enqueue is a no-op; return the existing task id.
        existing = await session.execute(
            select(TaskORM.id).where(
                TaskORM.tenant_id == tenant_id,
                TaskORM.idempotency_key == idem,
            )
        )
        return existing.scalar_one()

    async def dequeue(
        self, worker: str, *, lease: timedelta, max_tasks: int = 1
    ) -> list[LeasedTask]:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                # 1) Reclaim expired leases back to PENDING (attempt already spent).
                await session.execute(
                    update(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.LEASED,
                        TaskORM.lease_expires_at < now,
                    )
                    .values(
                        status=TaskStatus.PENDING,
                        attempt=TaskORM.attempt + 1,
                        lease_token=None,
                        lease_expires_at=None,
                    )
                )
                # 2) Claim PENDING rows, skipping any locked by a concurrent worker.
                claim = (
                    select(TaskORM)
                    .where(
                        TaskORM.worker == worker,
                        TaskORM.status == TaskStatus.PENDING,
                        TaskORM.available_at <= now,
                    )
                    .order_by(
                        TaskORM.priority.desc(),
                        TaskORM.available_at.asc(),
                        TaskORM.created_at.asc(),
                    )
                    .limit(max_tasks)
                    .with_for_update(skip_locked=True)
                )
                rows = (await session.execute(claim)).scalars().all()
                leased: list[LeasedTask] = []
                for row in rows:
                    row.status = TaskStatus.LEASED
                    row.lease_token = uuid4()
                    row.lease_expires_at = now + lease
                    leased.append(_to_leased(row))
                if leased:
                    _logger.info(
                        "taskqueue.dequeued", worker=worker, count=len(leased)
                    )
                return leased

    async def ack(self, task_id: UUID, lease_token: UUID) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"ack rejected: stale or missing lease for task {task_id}"
                    )
                row.status = TaskStatus.SUCCEEDED
                row.lease_token = None
                row.lease_expires_at = None

    async def nack(
        self,
        task_id: UUID,
        lease_token: UUID,
        *,
        error: str,
        retry_in: timedelta | None,
    ) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"nack rejected: stale or missing lease for task {task_id}"
                    )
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
                        "task.dead_lettered",
                        task_id=str(task_id),
                        worker=row.worker,
                        attempts=row.attempt,
                        last_error=error,
                    )
                else:
                    row.status = TaskStatus.PENDING
                    row.attempt = row.attempt + 1
                    row.available_at = now + retry_in

    async def defer(
        self, task_id: UUID, lease_token: UUID, *, until: datetime, reason: str,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"defer rejected: stale or missing lease for task {task_id}"
                    )
                # Park, NOT a failure: attempt untouched (see port/DeferTask docs).
                row.status = TaskStatus.PENDING
                row.lease_token = None
                row.lease_expires_at = None
                row.available_at = until
                row.last_error = reason
                _logger.info(
                    "task.deferred", task_id=str(task_id), worker=row.worker,
                    until=until.isoformat(), reason=reason,
                )

    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TaskORM, task_id, with_for_update=True)
                if row is None or row.status != TaskStatus.LEASED or row.lease_token != lease_token:
                    raise InvariantViolation(
                        f"extend_lease rejected: stale lease for task {task_id}"
                    )
                row.lease_expires_at = now + by
