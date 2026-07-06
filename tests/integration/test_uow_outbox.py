"""Integration tests: UnitOfWork + transactional outbox atomicity and relay."""
from __future__ import annotations

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vpipe.contexts.clips.infrastructure import (
    ClipORM,  # noqa: F401  # register clips table on Base
)
from vpipe.contexts.movies.domain import Movie
from vpipe.contexts.movies.infrastructure import MovieORM
from vpipe.contexts.movies.integration import (
    MovieAdded,  # noqa: F401  # register "movie.added" event
)
from vpipe.core.clock import SystemClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.outbox import OutboxRecordORM, OutboxRelay
from vpipe.persistence.unit_of_work import SqlAlchemyUnitOfWork


@pytest_asyncio.fixture
async def session_factory(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / 'uow.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield create_session_factory(engine)
    await engine.dispose()


@pytest.fixture
def tenant() -> TenantContext:
    return TenantContext(tenant_id=new_tenant_id())


def _movie(tenant: TenantContext) -> Movie:
    return Movie.register(
        tenant_id=tenant.tenant_id,
        title="Casablanca",
        source_path="/library/casablanca.mp4",
        source="library",
        language="en",
    )


async def test_commit_persists_state_and_outbox_atomically(session_factory, tenant):
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    movie = _movie(tenant)
    events = movie.pull_events()
    assert events, "Movie.register must record MovieAdded"

    async with uow:
        await uow.movies.add(movie)
        for event, meta in events:
            uow.add_event(event, meta)
        await uow.commit()

    async with session_factory() as session:
        movies = (await session.execute(select(MovieORM))).scalars().all()
        outbox = (await session.execute(select(OutboxRecordORM))).scalars().all()

    assert len(movies) == 1
    assert len(outbox) == 1
    assert outbox[0].event_type == "movie.added"
    assert outbox[0].tenant_id == tenant.tenant_id
    assert outbox[0].published_at is None


async def test_rollback_persists_neither_state_nor_outbox(session_factory, tenant):
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    movie = _movie(tenant)
    events = movie.pull_events()

    with pytest.raises(RuntimeError, match="boom"):
        async with uow:
            await uow.movies.add(movie)
            for event, meta in events:
                uow.add_event(event, meta)
            raise RuntimeError("boom before commit")

    async with session_factory() as session:
        movies = (await session.execute(select(MovieORM))).scalars().all()
        outbox = (await session.execute(select(OutboxRecordORM))).scalars().all()

    assert movies == []
    assert outbox == []


async def test_session_property_exposes_active_session(session_factory, tenant):
    """D5: `uow.session` is a public property that queues/bridge use to join the txn."""
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    with pytest.raises(InvariantViolation):
        _ = uow.session  # not inside `async with`
    async with uow:
        assert isinstance(uow.session, AsyncSession)
        assert uow.session is uow.session  # stable within the block
    with pytest.raises(InvariantViolation):
        _ = uow.session  # closed again after the block


class _FakeBus(EventBus):
    """Records every publish; refuses subscribe (relay never subscribes)."""

    def __init__(self) -> None:
        self.published: list[tuple[str, DomainEvent, EventMeta]] = []

    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        self.published.append((meta.event_type, event, meta))

    async def subscribe(
        self, event_type: str, handler: EventHandler, *, group: str = "default"
    ) -> Subscription:
        raise NotImplementedError


async def _stage_one_movie(session_factory, tenant: TenantContext) -> None:
    uow = SqlAlchemyUnitOfWork(session_factory, tenant, SystemClock())
    movie = _movie(tenant)
    async with uow:
        await uow.movies.add(movie)
        for event, meta in movie.pull_events():
            uow.add_event(event, meta)
        await uow.commit()


async def test_relay_publishes_unpublished_and_stamps(session_factory, tenant):
    await _stage_one_movie(session_factory, tenant)
    bus = _FakeBus()
    relay = OutboxRelay(session_factory, bus)

    first = await relay.run_once()

    assert first == 1
    assert bus.published[0][0] == "movie.added"
    assert isinstance(bus.published[0][1], MovieAdded)
    assert isinstance(bus.published[0][2], EventMeta)

    async with session_factory() as session:
        record = (await session.execute(select(OutboxRecordORM))).scalar_one()
    assert record.published_at is not None


async def test_relay_second_run_publishes_nothing(session_factory, tenant):
    await _stage_one_movie(session_factory, tenant)
    bus = _FakeBus()
    relay = OutboxRelay(session_factory, bus)

    assert await relay.run_once() == 1
    assert await relay.run_once() == 0
    assert len(bus.published) == 1
