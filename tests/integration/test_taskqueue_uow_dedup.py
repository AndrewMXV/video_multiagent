"""Coverage for the uow-joined enqueue dedup path (SqliteTaskQueue.enqueue(spec, uow=...)).

The contract suite exercises the own-txn (uow=None) dedup path; T13/T15/T18 depend on
the joined-session path where a follow-up task is enqueued inside a caller's UnitOfWork.
"""
from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from vpipe.core.clock import FixedClock
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.task_store import SqliteTaskQueue, TaskORM
from vpipe.persistence.unit_of_work import SqlAlchemyUnitOfWork

pytestmark = pytest.mark.asyncio


async def _count_tasks(session_factory) -> int:
    async with session_factory() as session:
        return (await session.execute(select(func.count()).select_from(TaskORM))).scalar_one()


async def test_uow_joined_enqueue_dedup(tmp_path) -> None:
    clock = FixedClock(datetime(2026, 7, 5, 12, 0, 0, tzinfo=UTC))
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / f'q_{uuid4().hex}.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = create_session_factory(engine)
    queue = SqliteTaskQueue(session_factory, clock)
    tenant = TenantContext(tenant_id=new_tenant_id())
    spec = TaskSpec(
        tenant_id=tenant.tenant_id,
        worker="scanner",
        entity_type="movie",
        entity_id="m1",
        idempotency_key="dup-key",
    )

    # Two enqueues sharing one UoW session dedupe to the same id, one row.
    async with SqlAlchemyUnitOfWork(session_factory, tenant, clock) as uow:
        first = await queue.enqueue(spec, uow=uow)
        second = await queue.enqueue(spec, uow=uow)
        assert first == second
        await uow.commit()
    assert await _count_tasks(session_factory) == 1

    # A later own-txn enqueue with the same key still dedupes to the same id.
    third = await queue.enqueue(spec)
    assert third == first
    assert await _count_tasks(session_factory) == 1
