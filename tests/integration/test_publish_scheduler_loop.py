"""Integration: drive the PublishScheduler loop against a real SQLite stack.

Exercises the stateless gates end to end — FIFO order, even pacing, the daily
cap, and the quota-defer pause/resume — with a controllable clock and the real
SqliteTaskQueue (so enqueue/defer actually hit the tasks table).
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

# Import every ORM the shared metadata needs so create_all resolves all FKs.
from vpipe.contexts.clips.infrastructure import ClipORM
from vpipe.contexts.movies.infrastructure import MovieORM  # noqa: F401 - FK target
from vpipe.contexts.publishing.infrastructure import PublicationORM
from vpipe.core.clock import FixedClock
from vpipe.core.ids import new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.task_store import SqliteTaskQueue
from vpipe.workers.publish_scheduler import PublishScheduler, SchedulerConfig

pytestmark = pytest.mark.asyncio

# 2026-07-10 20:00 UTC = 13:00 PT — inside the 09-23 PT window.
_T0 = datetime(2026, 7, 10, 20, 0, tzinfo=UTC)
_MOVIE = uuid4()


async def _stack(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/sched.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = create_session_factory(engine)
    clock = FixedClock(_T0)
    queue = SqliteTaskQueue(sf, clock)
    return engine, sf, clock, queue


async def _seed_clips(sf, tenant, n: int) -> list[str]:
    """Seed n APPROVED clips with strictly increasing created_at (FIFO order)."""
    ids: list[str] = []
    async with sf() as session:
        session.add(MovieORM(
            id=_MOVIE, tenant_id=tenant.tenant_id, title="M", source="local",
            language="en", source_path="/library/m.mp4", status="analyzed",
            created_at=_T0, updated_at=_T0,
        ))
        await session.flush()          # movie row exists before its clips (FK)
        for i in range(n):
            cid = uuid4()
            ids.append(str(cid))
            ts = _T0 - timedelta(hours=n - i)  # older first
            session.add(ClipORM(
                id=cid, tenant_id=tenant.tenant_id, movie_id=_MOVIE,
                start_time=float(i), end_time=float(i) + 30.0, duration=30.0,
                status="approved", characters=[], hashtags=[], qa_reasons=[],
                branded_key=f"renders/m/{cid}.branded.mp4", seo_title="Clip",
                created_at=ts, updated_at=ts,
            ))
        await session.commit()
    return ids


def _scheduler(sf, queue, clock, tenant, **cfg) -> PublishScheduler:
    base = dict(daily_cap=6, window_start_hour=9, window_end_hour=23,
                timezone="America/Los_Angeles", interval_min=60)
    return PublishScheduler(
        session_factory=sf, queue=queue, clock=clock, tenant=tenant,
        config=SchedulerConfig(**{**base, **cfg}),
    )


async def _publish_task_entity_ids(sf, tenant) -> list[str]:
    from sqlalchemy import select

    from vpipe.persistence.task_store import TaskORM
    async with sf() as session:
        rows = (await session.execute(
            select(TaskORM.entity_id).where(
                TaskORM.tenant_id == tenant.tenant_id, TaskORM.worker == "publishing",
            ).order_by(TaskORM.created_at.asc())
        )).scalars().all()
    return list(rows)


async def test_scheduler_enqueues_fifo_one_per_interval(tmp_path) -> None:
    _engine, sf, clock, queue = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    ids = await _seed_clips(sf, tenant, 3)          # oldest = ids[0]
    sched = _scheduler(sf, queue, clock, tenant, interval_min=60)

    assert await sched.run_once() is True           # first tick enqueues oldest
    assert await sched.run_once() is False           # paced: too soon
    clock.advance(timedelta(minutes=61))
    assert await sched.run_once() is True            # next interval -> second clip
    clock.advance(timedelta(minutes=61))
    assert await sched.run_once() is True            # third

    assert await _publish_task_entity_ids(sf, tenant) == ids   # strict FIFO


async def test_scheduler_stops_at_daily_cap(tmp_path) -> None:
    _engine, sf, clock, queue = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    await _seed_clips(sf, tenant, 5)
    # 2 already published today -> cap of 3 leaves room for exactly 1 more.
    async with sf() as session:
        for _ in range(2):
            session.add(PublicationORM(
                id=uuid4(), tenant_id=tenant.tenant_id, clip_id=uuid4(),
                platform="youtube", external_id="x", status="published",
                published_at=_T0 - timedelta(hours=1),
            ))
        await session.commit()
    sched = _scheduler(sf, queue, clock, tenant, daily_cap=3, interval_min=0)

    # Budget is on PUBLISHED (successful uploads), not enqueued tasks: 2 < 3, so
    # it keeps enqueuing. The cap bites once publications reach the cap.
    assert await sched.run_once() is True
    async with sf() as session:                       # a 3rd upload succeeds
        session.add(PublicationORM(
            id=uuid4(), tenant_id=tenant.tenant_id, clip_id=uuid4(),
            platform="youtube", external_id="x", status="published",
            published_at=_T0,
        ))
        await session.commit()
    assert await sched.run_once() is False            # 3 published >= cap 3

    # A tick in the NEXT local day (after the PT reset) resets the count.
    clock.advance(timedelta(days=1))
    assert await sched.run_once() is True


async def test_two_platforms_schedule_independently(tmp_path) -> None:
    """Fan-out: one clip is enqueued to BOTH platforms (distinct keys), and a
    per-platform cap on one does not block the other (increment 13)."""
    _engine, sf, clock, queue = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    ids = await _seed_clips(sf, tenant, 2)
    yt = _scheduler(sf, queue, clock, tenant, platform="youtube", interval_min=0)
    tt = _scheduler(sf, queue, clock, tenant, platform="tiktok", interval_min=0)

    assert await yt.run_once() is True          # clip -> youtube
    assert await tt.run_once() is True          # SAME oldest clip -> tiktok (independent)

    from sqlalchemy import select

    from vpipe.persistence.task_store import TaskORM
    async with sf() as session:
        keys = set((await session.execute(
            select(TaskORM.idempotency_key).where(TaskORM.tenant_id == tenant.tenant_id)
        )).scalars())
    assert f"publish:youtube:{ids[0]}" in keys
    assert f"publish:tiktok:{ids[0]}" in keys    # same clip, both platforms

    # tiktok hits its cap (record a publication) -> tiktok stops, youtube unaffected
    async with sf() as session:
        session.add(PublicationORM(
            id=uuid4(), tenant_id=tenant.tenant_id, clip_id=uuid4(),
            platform="tiktok", external_id="x", status="published", published_at=_T0,
        ))
        await session.commit()
    tt_capped = _scheduler(sf, queue, clock, tenant, platform="tiktok",
                           daily_cap=1, interval_min=0)
    assert await tt_capped.run_once() is False   # tiktok cap 1 reached
    assert await yt.run_once() is True           # youtube still drains clip 2


async def test_clip_published_to_one_platform_still_eligible_for_another(tmp_path) -> None:
    _engine, sf, clock, queue = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    ids = await _seed_clips(sf, tenant, 1)
    # mark the only clip PUBLISHED (on youtube) with a publications row
    async with sf() as session:
        from vpipe.contexts.clips.infrastructure import ClipORM
        clip = await session.get(ClipORM, __import__("uuid").UUID(ids[0]))
        clip.status = "published"
        session.add(PublicationORM(
            id=uuid4(), tenant_id=tenant.tenant_id,
            clip_id=__import__("uuid").UUID(ids[0]), platform="youtube",
            external_id="yt1", status="published", published_at=_T0,
        ))
        await session.commit()
    tt = _scheduler(sf, queue, clock, tenant, platform="tiktok", interval_min=0)
    assert await tt.run_once() is True           # PUBLISHED clip still eligible for tiktok
    yt = _scheduler(sf, queue, clock, tenant, platform="youtube", interval_min=0)
    assert await yt.run_once() is False          # already published to youtube


async def test_quota_defer_pauses_then_resumes(tmp_path) -> None:
    _engine, sf, clock, queue = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    ids = await _seed_clips(sf, tenant, 2)
    sched = _scheduler(sf, queue, clock, tenant, interval_min=0)

    # First enqueue, then simulate the publishing worker hitting quota: lease
    # the task and DEFER it to a future reset.
    assert await sched.run_once() is True
    leased = (await queue.dequeue("publishing", lease=timedelta(seconds=60)))[0]
    reset = clock.now() + timedelta(hours=6)
    await queue.defer(leased.id, leased.lease_token, until=reset, reason="quota")

    # A deferred publish task in the future -> scheduler is quota-blocked.
    assert await sched.run_once() is False
    # After the reset the block lifts and the next clip can be enqueued.
    clock.advance(timedelta(hours=6, minutes=1))
    assert await sched.run_once() is True
    assert set(await _publish_task_entity_ids(sf, tenant)) == set(ids)
