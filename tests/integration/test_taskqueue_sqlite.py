"""SQLite binding of the shared TaskQueue contract suite."""
from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from tests.integration._taskqueue_contract import taskqueue_contract_tests
from vpipe.core.clock import FixedClock
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.task_store import SqliteTaskQueue

pytestmark = pytest.mark.asyncio


async def test_sqlite_taskqueue_contract(tmp_path) -> None:
    async def make_queue() -> tuple[SqliteTaskQueue, FixedClock]:
        clock = FixedClock(datetime(2026, 7, 5, 12, 0, 0, tzinfo=UTC))
        db_path = tmp_path / f"queue_{uuid4().hex}.db"
        engine = create_engine(f"sqlite+aiosqlite:///{db_path}")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = create_session_factory(engine)
        return SqliteTaskQueue(session_factory, clock), clock

    await taskqueue_contract_tests(make_queue)
