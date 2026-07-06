"""Unit tests for the in-memory EventBus adapter (T19)."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.eventbus.in_memory import InMemoryEventBus


class _Ping(DomainEvent):
    """Test-only event carrying a sequence number."""

    event_type = "test.ping"
    seq: int


class _Pong(DomainEvent):
    """A different event type, used to prove routing isolation."""

    event_type = "test.pong"
    seq: int


def _meta(event_type: str = "test.ping") -> EventMeta:
    return EventMeta(
        event_type=event_type,
        occurred_at=datetime.now(UTC),
        tenant_id=uuid4(),
        correlation_id=uuid4(),
        producer="test",
    )


async def test_same_group_handlers_compete() -> None:
    bus = InMemoryEventBus()
    got_a: list[int] = []
    got_b: list[int] = []

    async def handler_a(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        got_a.append(event.seq)

    async def handler_b(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        got_b.append(event.seq)

    await bus.subscribe("test.ping", handler_a, group="workers")
    await bus.subscribe("test.ping", handler_b, group="workers")

    for i in range(4):
        await bus.publish(_Ping(seq=i), meta=_meta())

    # Each event delivered exactly once total across the competing group...
    assert sorted(got_a + got_b) == [0, 1, 2, 3]
    # ...and split round-robin between the two handlers.
    assert len(got_a) == 2
    assert len(got_b) == 2


async def test_distinct_groups_broadcast() -> None:
    bus = InMemoryEventBus()
    engine: list[int] = []
    analytics: list[int] = []

    async def to_engine(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        engine.append(event.seq)

    async def to_analytics(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        analytics.append(event.seq)

    await bus.subscribe("test.ping", to_engine, group="wf")
    await bus.subscribe("test.ping", to_analytics, group="analytics")

    await bus.publish(_Ping(seq=7), meta=_meta())

    assert engine == [7]
    assert analytics == [7]


async def test_group_failure_does_not_suppress_other_groups() -> None:
    bus = InMemoryEventBus()
    received_b: list[int] = []

    async def raising_handler(meta: EventMeta, event: DomainEvent) -> None:
        raise RuntimeError("boom")

    async def recording_handler(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        received_b.append(event.seq)

    # group_a (raising) is subscribed first so it is dispatched before
    # group_b in the snapshot iteration order.
    await bus.subscribe("test.ping", raising_handler, group="group_a")
    await bus.subscribe("test.ping", recording_handler, group="group_b")

    try:
        await bus.publish(_Ping(seq=7), meta=_meta())
    except RuntimeError:
        pass
    else:
        raise AssertionError("publish() must surface the handler failure")

    # group_b must still have received the event despite group_a raising.
    assert received_b == [7]


async def test_unsubscribe_stops_delivery() -> None:
    bus = InMemoryEventBus()
    received: list[int] = []

    async def handler(meta: EventMeta, event: DomainEvent) -> None:
        assert isinstance(event, _Ping)
        received.append(event.seq)

    sub = await bus.subscribe("test.ping", handler)  # default group
    await bus.publish(_Ping(seq=1), meta=_meta())
    await sub.unsubscribe()
    await bus.publish(_Ping(seq=2), meta=_meta())

    assert received == [1]


async def test_unsubscribe_is_idempotent() -> None:
    bus = InMemoryEventBus()

    async def handler(meta: EventMeta, event: DomainEvent) -> None:
        return None

    sub = await bus.subscribe("test.ping", handler)
    await sub.unsubscribe()
    await sub.unsubscribe()  # second call must not raise


async def test_routes_by_meta_event_type() -> None:
    bus = InMemoryEventBus()
    pings: list[int] = []

    async def handler(meta: EventMeta, event: DomainEvent) -> None:
        pings.append(event.seq)  # type: ignore[attr-defined]

    await bus.subscribe("test.ping", handler)
    # Publish an unrelated event type -> handler must NOT fire.
    await bus.publish(_Pong(seq=99), meta=_meta("test.pong"))

    assert pings == []


async def test_publish_without_subscribers_is_noop() -> None:
    bus = InMemoryEventBus()
    # No handlers registered; must not raise.
    await bus.publish(_Ping(seq=1), meta=_meta())


async def test_start_and_close_are_noops() -> None:
    bus = InMemoryEventBus()
    await bus.start()
    await bus.close()
