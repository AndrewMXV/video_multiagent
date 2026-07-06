"""EventBus port: fan-out of immutable past-tense domain facts.

Publishers never know their subscribers. Handlers subscribed under the same
``group`` compete for each event (exactly one wins); distinct groups each
receive a copy (broadcast). Delivery is at-least-once, so handlers MUST dedupe
on ``meta.event_id``.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Protocol, runtime_checkable

from vpipe.core.events import DomainEvent, EventMeta

EventHandler = Callable[[EventMeta, DomainEvent], Awaitable[None]]
"""Async callback invoked by an adapter for each delivered event."""


@runtime_checkable
class Subscription(Protocol):
    """Handle returned by :meth:`EventBus.subscribe`; cancels delivery."""

    async def unsubscribe(self) -> None:
        """Stop delivering to the associated handler and release resources."""
        ...


class EventBus(ABC):
    """Port for publishing and subscribing to domain events."""

    @abstractmethod
    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        """Publish ``event`` carried by its ``meta`` envelope (at-least-once)."""
        raise NotImplementedError

    @abstractmethod
    async def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        *,
        group: str = "default",
    ) -> Subscription:
        """Register ``handler`` for ``event_type`` within a consumer ``group``."""
        raise NotImplementedError

    async def start(self) -> None:
        """Begin consuming from the backend. No-op for in-process adapters."""
        return None

    async def close(self) -> None:
        """Release resources / stop consumers. No-op default."""
        return None
