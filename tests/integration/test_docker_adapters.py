"""Docker-gated integration tests for the realistic adapters (Postgres/Redis/MinIO).

All live tests require the docker-compose stack (`docker compose up -d`) and are
skipped unless VPIPE_DOCKER=1.
"""
from __future__ import annotations

import asyncio
import os
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from vpipe.core.clock import FixedClock, SystemClock
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.persistence.engine import create_engine, create_session_factory

DOCKER = pytest.mark.skipif(
    os.getenv("VPIPE_DOCKER") != "1",
    reason="requires docker services (set VPIPE_DOCKER=1 and `docker compose up -d`)",
)

PG_DSN = os.getenv("VPIPE_POSTGRES_DSN", "postgresql+asyncpg://vpipe:vpipe@localhost:5432/vpipe")
REDIS_URL = os.getenv("VPIPE_REDIS_URL", "redis://localhost:6379/0")
MINIO_ENDPOINT = os.getenv("VPIPE_MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS = os.getenv("VPIPE_MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.getenv("VPIPE_MINIO_SECRET_KEY", "minioadmin")


@DOCKER
async def test_postgres_taskqueue_contract() -> None:
    from tests.integration._taskqueue_contract import taskqueue_contract_tests
    from vpipe.persistence.base import Base
    from vpipe.persistence.task_store import ProcessedTaskORM, TaskORM
    from vpipe.persistence.task_store_postgres import PostgresTaskQueue

    engine = create_engine(PG_DSN)
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda c: Base.metadata.create_all(
                c, tables=[TaskORM.__table__, ProcessedTaskORM.__table__]
            )
        )
    session_factory = create_session_factory(engine)

    async def make_queue() -> tuple[TaskQueue, FixedClock]:
        async with session_factory() as session:
            async with session.begin():
                await session.execute(
                    text("TRUNCATE tasks, processed_tasks RESTART IDENTITY CASCADE")
                )
        clock = FixedClock(datetime(2026, 7, 5, 12, 0, 0, tzinfo=UTC))
        return PostgresTaskQueue(session_factory, clock), clock

    try:
        await taskqueue_contract_tests(make_queue)
    finally:
        await engine.dispose()


@DOCKER
async def test_minio_storage_contract() -> None:
    from tests.integration._storage_contract import storage_contract_tests
    from vpipe.plugins.storage_minio import MinioConfig, MinioStorageProvider

    def make_provider():
        return MinioStorageProvider(
            MinioConfig(
                endpoint=MINIO_ENDPOINT,
                access_key=MINIO_ACCESS,
                secret_key=MINIO_SECRET,
                secure=False,
            )
        )

    await storage_contract_tests(make_provider)


async def _wait_for(predicate, *, timeout_s: float = 5.0) -> None:
    """Poll ``predicate`` until true or timeout (async, no busy loop)."""
    deadline = asyncio.get_event_loop().time() + timeout_s
    while asyncio.get_event_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not met within timeout")


@DOCKER
async def test_redis_bus_competing_and_broadcast() -> None:
    from vpipe.contexts.movies.integration import MovieAdded
    from vpipe.core.events import EVENT_REGISTRY, EventMeta
    from vpipe.eventbus.redis_streams import RedisStreamsEventBus

    # Unique event_type per run so consumer groups start from an empty stream.
    suffix = uuid.uuid4().hex[:8]
    event_type = f"movie.added.{suffix}"

    # Register a throwaway event class under the unique type for round-trip decode.
    class _TestEvt(MovieAdded):
        event_type = event_type  # type: ignore[assignment]

    EVENT_REGISTRY[event_type] = _TestEvt

    bus = RedisStreamsEventBus(REDIS_URL, clock=SystemClock())
    group_a1: list[str] = []
    group_a2: list[str] = []
    group_b: list[str] = []

    async def h_a1(meta: EventMeta, ev) -> None:
        group_a1.append(ev.movie_id)

    async def h_a2(meta: EventMeta, ev) -> None:
        group_a2.append(ev.movie_id)

    async def h_b(meta: EventMeta, ev) -> None:
        group_b.append(ev.movie_id)

    await bus.subscribe(event_type, h_a1, group="A")
    await bus.subscribe(event_type, h_a2, group="A")   # competing consumer in A
    await bus.subscribe(event_type, h_b, group="B")     # broadcast group
    await bus.start()
    try:
        tenant = uuid.uuid4()
        for _ in range(6):
            mid = str(uuid.uuid4())
            ev = _TestEvt(
                movie_id=mid,
                source_path=f"/m/{mid}.mp4",
                source="upload",
                language="en",
                title="t",
            )
            meta = EventMeta(
                event_type=event_type,
                occurred_at=SystemClock().now(),
                tenant_id=tenant,
                correlation_id=uuid.uuid4(),
                producer="test",
            )
            await bus.publish(ev, meta=meta)

        # Group A: competing -> union == 6, no message delivered twice within the group.
        await _wait_for(lambda: len(group_a1) + len(group_a2) == 6)
        # Group B: broadcast -> receives all 6 independently.
        await _wait_for(lambda: len(group_b) == 6)
    finally:
        await bus.close()

    assert len(group_a1) + len(group_a2) == 6
    assert len(set(group_a1) & set(group_a2)) == 0   # no double-delivery in one group
    assert len(group_b) == 6


def test_registry_exposes_docker_adapters() -> None:
    """Registry tables gain postgres/redis/minio entries (no live services needed)."""
    from vpipe.composition.registry import (
        EVENT_BUS_ADAPTERS,
        STORAGE_FACTORIES,
        TASK_QUEUE_ADAPTERS,
    )
    from vpipe.plugins.storage_minio import MinioStorageFactory

    assert "postgres" in TASK_QUEUE_ADAPTERS
    assert "redis" in EVENT_BUS_ADAPTERS
    assert any(isinstance(f, MinioStorageFactory) for f in STORAGE_FACTORIES)


@DOCKER
async def test_concurrent_double_delivery_advances_once() -> None:
    """Two concurrent deliveries of the SAME causation event advance the workflow
    exactly once: `version` bumps once and exactly one follow-up task is enqueued
    (FOR UPDATE row lock + (workflow_id, causation_event_id) dedup marker)."""
    from sqlalchemy import func, select

    from vpipe.core.events import DomainEvent, EventMeta
    from vpipe.core.ports.task_queue import TaskSpec
    from vpipe.core.ports.workflow import DispatchTask
    from vpipe.persistence.base import Base
    from vpipe.persistence.task_store import ProcessedTaskORM, TaskORM
    from vpipe.persistence.task_store_postgres import PostgresTaskQueue
    from vpipe.persistence.workflow_store import (
        ProcessedAdvanceORM,
        StateMachineWorkflowEngine,
        WorkflowInstanceORM,
    )

    class _Stage1Done(DomainEvent):
        event_type = "stage1.done"
        movie_id: str

    engine = create_engine(PG_DSN)
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda c: Base.metadata.create_all(
                c,
                tables=[
                    TaskORM.__table__,
                    ProcessedTaskORM.__table__,
                    WorkflowInstanceORM.__table__,
                    ProcessedAdvanceORM.__table__,
                ],
            )
        )
    session_factory = create_session_factory(engine)
    async with session_factory() as s:
        async with s.begin():
            await s.execute(
                text(
                    "TRUNCATE tasks, processed_tasks, workflow_instances, "
                    "processed_advances RESTART IDENTITY CASCADE"
                )
            )

    clock = SystemClock()
    queue = PostgresTaskQueue(session_factory, clock)
    wf_engine = StateMachineWorkflowEngine(session_factory, queue, clock)

    movie_id = uuid.uuid4()
    tenant_id = uuid.uuid4()
    workflow_id = f"movie:{movie_id}"

    def reducer(state: dict, event_type: str, payload: dict):
        # Advance exactly once on the first stage1.done; ignore anything else.
        if event_type == "stage1.done" and not state.get("advanced"):
            state["advanced"] = True
            return [
                DispatchTask(
                    spec=TaskSpec(
                        tenant_id=tenant_id,
                        worker="w2",
                        entity_type="movie",
                        entity_id=str(movie_id),
                        workflow_id=workflow_id,
                    )
                )
            ]
        return []

    wf_engine.register("wf", reducer)
    await wf_engine.start("wf", {}, workflow_id=workflow_id, tenant_id=tenant_id)

    # Same causation event_id on BOTH deliveries -> the dedup key is identical.
    event_id = uuid.uuid4()

    def _meta() -> EventMeta:
        return EventMeta(
            event_id=event_id,
            event_type="stage1.done",
            occurred_at=datetime.now(UTC),
            tenant_id=tenant_id,
            correlation_id=uuid.uuid4(),
            producer="test",
            aggregate_id=movie_id,
        )

    try:
        # Fire the two deliveries concurrently; the FOR UPDATE lock serialises them
        # and the second sees the dedup marker committed by the first.
        await asyncio.gather(
            wf_engine.on_event(_meta(), _Stage1Done(movie_id=str(movie_id))),
            wf_engine.on_event(_meta(), _Stage1Done(movie_id=str(movie_id))),
        )

        async with session_factory() as s:
            inst = await s.get(WorkflowInstanceORM, workflow_id)
            assert inst is not None
            assert inst.version == 1                 # advanced EXACTLY once
            assert inst.current_step == "w2"
            task_count = await s.scalar(
                select(func.count())
                .select_from(TaskORM)
                .where(TaskORM.worker == "w2")
            )
            assert task_count == 1                   # exactly one follow-up task
            advance_count = await s.scalar(
                select(func.count()).select_from(ProcessedAdvanceORM)
            )
            assert advance_count == 1                # one dedup marker for the event
    finally:
        await engine.dispose()
