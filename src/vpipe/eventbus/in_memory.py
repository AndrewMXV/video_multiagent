"""In-memory EventBus adapter (local profile).

Implements the :class:`~vpipe.core.ports.event_bus.EventBus` port with plain
asyncio in-process delivery. Semantics:

* Handlers subscribed under the same ``group`` are *competing consumers*: each
  published event is delivered to exactly one of them, chosen round-robin.
* Handlers in *distinct* groups all receive every matching event (broadcast).

Routing is by ``EventMeta.event_type``. Delivery is synchronous with respect to
``publish`` (each handler is awaited before returning). This adapter is
at-least-once by contract, so downstream handlers still dedupe on
``meta.event_id``; in-process there are no redeliveries, but the contract is
kept identical to the Redis adapter so consumers are portable.
"""

from __future__ import annotations

from collections import defaultdict

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription

logger = get_logger(__name__)


class _GroupRegistry:
    """Handlers for a single ``(event_type, group)`` with a round-robin cursor."""

    __slots__ = ("handlers", "_next")

    def __init__(self) -> None:
        self.handlers: list[EventHandler] = []
        self._next = 0

    def add(self, handler: EventHandler) -> None:
        self.handlers.append(handler)

    def remove(self, handler: EventHandler) -> bool:
        """Remove ``handler`` if present; return True if it was removed."""
        try:
            self.handlers.remove(handler)
        except ValueError:
            return False
        return True

    def next_handler(self) -> EventHandler | None:
        """Return the next competing handler round-robin, or None if empty."""
        if not self.handlers:
            return None
        idx = self._next % len(self.handlers)
        self._next += 1
        return self.handlers[idx]


class _Subscription(Subscription):
    """Handle returned by :meth:`InMemoryEventBus.subscribe`."""

    __slots__ = ("_bus", "_event_type", "_group", "_handler", "_active")

    def __init__(
        self,
        bus: InMemoryEventBus,
        event_type: str,
        group: str,
        handler: EventHandler,
    ) -> None:
        self._bus = bus
        self._event_type = event_type
        self._group = group
        self._handler = handler
        self._active = True

    async def unsubscribe(self) -> None:
        """Stop delivering to this handler. Idempotent."""
        if not self._active:
            return
        self._active = False
        self._bus._remove(self._event_type, self._group, self._handler)


class InMemoryEventBus(EventBus):
    """asyncio in-process EventBus adapter for the local profile."""

    def __init__(self) -> None:
        # event_type -> group -> _GroupRegistry
        self._registry: defaultdict[str, dict[str, _GroupRegistry]] = defaultdict(dict)

    async def publish(self, event: DomainEvent, *, meta: EventMeta) -> None:
        """Deliver ``event`` to one handler per group registered for its type."""
        groups = self._registry.get(meta.event_type)
        if not groups:
            logger.debug(
                "eventbus.publish.no_subscribers",
                event_type=meta.event_type,
                event_id=str(meta.event_id),
            )
            return
        # Snapshot items so a handler unsubscribing mid-dispatch is safe.
        # Every group must be dispatched even if another group's handler
        # raises; failures are collected and re-raised only after all groups
        # have been attempted, so one group's failure cannot suppress
        # delivery to the others.
        errors: list[Exception] = []
        for group_name, group_registry in list(groups.items()):
            handler = group_registry.next_handler()
            if handler is None:
                continue
            try:
                await handler(meta, event)
            except Exception as exc:
                logger.exception(
                    "eventbus.handler.error",
                    event_type=meta.event_type,
                    event_id=str(meta.event_id),
                    group=group_name,
                )
                errors.append(exc)
        if errors:
            raise errors[0]

    async def subscribe(
        self,
        event_type: str,
        handler: EventHandler,
        *,
        group: str = "default",
    ) -> Subscription:
        """Register ``handler`` under ``(event_type, group)``."""
        groups = self._registry[event_type]
        group_registry = groups.get(group)
        if group_registry is None:
            group_registry = _GroupRegistry()
            groups[group] = group_registry
        group_registry.add(handler)
        logger.debug(
            "eventbus.subscribed",
            event_type=event_type,
            group=group,
            handlers=len(group_registry.handlers),
        )
        return _Subscription(self, event_type, group, handler)

    def _remove(self, event_type: str, group: str, handler: EventHandler) -> None:
        """Detach a handler and prune empty registry entries."""
        groups = self._registry.get(event_type)
        if groups is None:
            return
        group_registry = groups.get(group)
        if group_registry is None:
            return
        if not group_registry.remove(handler):
            return
        if not group_registry.handlers:
            del groups[group]
        if not groups:
            del self._registry[event_type]
        logger.debug("eventbus.unsubscribed", event_type=event_type, group=group)
