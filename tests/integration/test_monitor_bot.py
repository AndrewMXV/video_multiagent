"""Integration: MonitorBot push over a seeded trail + exactly-once ledger."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from vpipe.contexts.clips.infrastructure import ClipORM
from vpipe.contexts.compliance.infrastructure import ComplianceEventORM
from vpipe.contexts.movies.infrastructure import MovieORM  # noqa: F401 - FK target
from vpipe.contexts.publishing.infrastructure import PublicationORM
from vpipe.core.clock import FixedClock
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.notifications import NotificationORM  # noqa: F401 - metadata
from vpipe.persistence.task_store import TaskORM
from vpipe.plugins.notifier_fake import FakeNotifier
from vpipe.workers.monitor_bot import MonitorBot, MonitorConfig

pytestmark = pytest.mark.asyncio

_T0 = datetime(2026, 7, 10, 20, 0, tzinfo=UTC)
_MOVIE = uuid4()


async def _stack(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/bot.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return create_session_factory(engine)


async def _seed_trail(sf, tenant):
    async with sf() as session:
        session.add(MovieORM(
            id=_MOVIE, tenant_id=tenant.tenant_id, title="M", source="local",
            language="en", source_path="/library/m.mp4", status="analyzed",
            created_at=_T0, updated_at=_T0,
        ))
        await session.flush()
        # one APPROVED clip waiting (summary), one published (notify)
        approved_id = uuid4()
        session.add(ClipORM(
            id=approved_id, tenant_id=tenant.tenant_id, movie_id=_MOVIE,
            start_time=0.0, end_time=30.0, duration=30.0, status="approved",
            characters=[], hashtags=[], qa_reasons=[], created_at=_T0, updated_at=_T0,
        ))
        session.add(PublicationORM(
            id=uuid4(), tenant_id=tenant.tenant_id, clip_id=uuid4(),
            platform="youtube", external_id="VID12345", status="published",
            published_at=_T0,
        ))
        # a dead task (dlq), a future-deferred publishing task (quota)
        session.add(TaskORM(
            id=uuid4(), tenant_id=tenant.tenant_id, worker="video_cutter",
            entity_type="clip", entity_id=str(uuid4()), status=TaskStatus.DEAD,
            idempotency_key=str(uuid4()), available_at=_T0, attempt=1,
            last_error="ffmpeg boom", correlation_id=uuid4(),
            created_at=_T0, updated_at=_T0,
        ))
        session.add(TaskORM(
            id=uuid4(), tenant_id=tenant.tenant_id, worker="publishing",
            entity_type="clip", entity_id=str(uuid4()), status=TaskStatus.PENDING,
            idempotency_key=str(uuid4()), available_at=_T0 + timedelta(hours=6),
            attempt=0, correlation_id=uuid4(), created_at=_T0, updated_at=_T0,
        ))
        # a rejected upload (compliance)
        session.add(ComplianceEventORM(
            tenant_id=tenant.tenant_id, entity_type="clip", entity_id=str(uuid4()),
            event_type="publish.rejected",
            details={"reason": "copyright", "video_id": "VIDREJECT"},
        ))
        await session.commit()


def _bot(sf, tenant) -> MonitorBot:
    return MonitorBot(
        session_factory=sf, notifier=FakeNotifier(), clock=FixedClock(_T0),
        tenant=tenant, config=MonitorConfig(daily_cap=6, timezone="America/Los_Angeles"),
    )


async def test_push_sends_each_event_once(tmp_path) -> None:
    sf = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    await _seed_trail(sf, tenant)
    bot = _bot(sf, tenant)

    sent = await bot.push_tick()
    assert sent == 4                                   # published + dlq + quota + rejected
    kinds = "\n".join(bot._notifier.sent)
    assert "PUBLISHED" in kinds and "youtu.be/VID12345" in kinds
    assert "DEAD-LETTERED" in kinds and "ffmpeg boom" in kinds
    assert "quota" in kinds.lower()
    assert "rejected" in kinds.lower() and "copyright" in kinds

    # Second tick: everything is in the ledger -> nothing re-sent.
    assert await bot.push_tick() == 0
    assert len(bot._notifier.sent) == 4


async def test_summary_counts_today(tmp_path) -> None:
    sf = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    await _seed_trail(sf, tenant)
    bot = _bot(sf, tenant)

    text = await bot.summary()
    assert "published: 1" in text          # one publication today
    assert "quota left: 5" in text         # cap 6 - 1
    assert "APPROVED waiting: 1" in text    # one approved clip
    assert "dead-lettered: 1" in text


class _SpyClient:
    def __init__(self):
        self.sent: list[str] = []

    async def send(self, text, *, reply_markup=None):
        self.sent.append(text)


async def test_command_stats_shows_live_metrics(tmp_path) -> None:
    sf = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    await _seed_trail(sf, tenant)          # one published VID12345
    bot = _bot(sf, tenant)
    client = _SpyClient()

    async def _stats(ids):
        return {ids[0]: {"views": 42, "likes": 7, "comments": 3, "title": "Clip"}}

    await bot.handle_update(
        {"update_id": 1, "message": {"text": "/stats", "chat": {"id": 5}}},
        client, _stats,
    )
    (reply,) = client.sent
    assert "42" in reply and "VID12345" in reply


async def test_command_summary_and_start(tmp_path) -> None:
    sf = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    await _seed_trail(sf, tenant)
    bot = _bot(sf, tenant)
    client = _SpyClient()

    async def _stats(ids):  # unused here
        return {}

    await bot.handle_update(
        {"update_id": 1, "message": {"text": "/summary", "chat": {"id": 5}}}, client, _stats
    )
    await bot.handle_update(
        {"update_id": 2, "message": {"text": "/start", "chat": {"id": 5}}}, client, _stats
    )
    assert "published: 1" in client.sent[0]
    assert "chat id is `5`" in client.sent[1]


async def test_failed_send_is_retried_next_tick(tmp_path) -> None:
    """A delivery error leaves the event UNLEDGERED so the next tick resends it."""
    sf = await _stack(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    await _seed_trail(sf, tenant)

    class _FlakyNotifier(FakeNotifier):
        def __init__(self):
            super().__init__()
            self.fail_next = True

        async def send(self, text: str) -> None:
            if self.fail_next:
                self.fail_next = False
                raise RuntimeError("telegram 500")
            await super().send(text)

    bot = MonitorBot(
        session_factory=sf, notifier=_FlakyNotifier(), clock=FixedClock(_T0),
        tenant=tenant, config=MonitorConfig(),
    )
    # First event raises -> push_tick propagates, but the rest of that tick is
    # rolled back (nothing ledgered), so a retry re-sends all 4.
    with pytest.raises(RuntimeError):
        await bot.push_tick()
    sent = await bot.push_tick()
    assert sent == 4
