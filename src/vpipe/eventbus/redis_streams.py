"""Redis Streams EventBus adapter.

One stream per event_type. A consumer *group* gives competing consumers (same
group splits the work); distinct groups each get their own copy (broadcast).
Delivery is at-least-once: handlers must dedupe on ``meta.event_id``. Unacked
messages left by a crashed consumer are reclaimed via ``XAUTOCLAIM``.
"""
from __future__ import annotations

import asyncio
import json

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from vpipe.core.clock import Clock
from vpipe.core.events import DomainEvent, EventMeta, event_from
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription

_logger = get_logger(__name__)
_STREAM_PREFIX = "vpipe:events:"


def _stream_key(event_type: str) -> str:
    return f"{_STREAM_PREFIX}{event_type}"


class _Consumer:
    """One (stream, group, consumer-name, handler) delivery loop registration."""

    __slots__ = ("key", "group", "consumer", "handler", "event_type")

    def __init__(
        self, key: str, group: str, consumer: str, handler: EventHandler, event_type: str
    ) -> None:
        self.key = key
        self.group = group
        self.consumer = consumer
        self.handler = handler
        self.event_type = event_type


class _RedisSubscription(Subscription):
    """Subscription handle: unsubscribe cancels this consumer's loop."""

    def __init__(self, bus: RedisStreamsEventBus, consumer: _Consumer) -> None:
        self._bus = bus
        self._consumer = consumer

    async def unsubscribe(self) -> None:
        await self._bus._cancel_consumer(self._consumer)


class RedisStreamsEventBus(EventBus):
    """EventBus backed by Redis Streams + consumer groups."""

    def __init__(
        self,
        url: str,
        *,
        clock: Clock,
        block_ms: int = 1000,
        reclaim_min_idle_ms: int = 30000,
    ) -> None:
        self._redis: Redis = Redis.from_url(url, decode_responses=True)
        self._clock = clock
        self._block_ms = block_ms
        self._reclaim_min_idle_ms = reclaim_min_idle_ms
        self._consumers: list[_Consumer] = []
        self._tasks: dict[_Consumer, asyncio.Task] = {}
        self._running = False
        self._counter = 0

    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        key = _stream_key(meta.event_type)
        await self._redis.xadd(
            key,
            {
                "event_type": meta.event_type,
                "meta": meta.model_dump_json(),
                "event": event.model_dump_json(),
            },
        )
        _logger.info("bus.published", event_type=meta.event_type, event_id=str(meta.event_id))

    async def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        *,
        group: str = "default",
    ) -> _RedisSubscription:
        key = _stream_key(event_type)
        try:
            await self._redis.xgroup_create(key, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._counter += 1
        consumer = _Consumer(
            key=key,
            group=group,
            consumer=f"{group}-c{self._counter}",
            handler=handler,
            event_type=event_type,
        )
        self._consumers.append(consumer)
        if self._running:
            self._tasks[consumer] = asyncio.create_task(self._consume(consumer))
        return _RedisSubscription(self, consumer)

    async def start(self) -> None:
        self._running = True
        for consumer in self._consumers:
            if consumer not in self._tasks:
                self._tasks[consumer] = asyncio.create_task(self._consume(consumer))

    async def close(self) -> None:
        self._running = False
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._tasks.clear()
        await self._redis.aclose()

    async def _cancel_consumer(self, consumer: _Consumer) -> None:
        task = self._tasks.pop(consumer, None)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        if consumer in self._consumers:
            self._consumers.remove(consumer)

    async def _consume(self, consumer: _Consumer) -> None:
        while self._running:
            try:
                await self._reclaim(consumer)
                resp = await self._redis.xreadgroup(
                    consumer.group,
                    consumer.consumer,
                    {consumer.key: ">"},
                    count=10,
                    block=self._block_ms,
                )
                if not resp:
                    continue
                for _stream, messages in resp:
                    for msg_id, fields in messages:
                        await self._dispatch(consumer, msg_id, fields)
            except asyncio.CancelledError:
                raise
            except Exception:
                _logger.exception("bus.consume_error", group=consumer.group, key=consumer.key)
                await asyncio.sleep(0.1)

    async def _reclaim(self, consumer: _Consumer) -> None:
        try:
            _cursor, claimed, _deleted = await self._redis.xautoclaim(
                consumer.key,
                consumer.group,
                consumer.consumer,
                min_idle_time=self._reclaim_min_idle_ms,
                count=10,
            )
        except ResponseError:
            return
        for msg_id, fields in claimed:
            if fields:
                await self._dispatch(consumer, msg_id, fields)

    async def _dispatch(self, consumer: _Consumer, msg_id: str, fields: dict) -> None:
        try:
            meta = EventMeta.model_validate_json(fields["meta"])
            event = event_from(fields["event_type"], json.loads(fields["event"]))
            await consumer.handler(meta, event)
            await self._redis.xack(consumer.key, consumer.group, msg_id)
        except Exception:
            # Leave unacked; XAUTOCLAIM will redeliver after min-idle. At-least-once.
            _logger.exception(
                "bus.dispatch_error", group=consumer.group, msg_id=msg_id
            )
