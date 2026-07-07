"""Domain event base, event envelope, and the event-type registry.

`DomainEvent` is the immutable Pydantic base every integration event extends.
`EventMeta` is the transport envelope carrying tenant/correlation/causation ids.
`EVENT_REGISTRY` maps ``event_type`` -> class so a serialized event can be
rehydrated by `event_from`. Events forbid extra fields to catch schema drift.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import ClassVar

from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.context import current_correlation, new_correlation
from vpipe.core.errors import InvariantViolation, ProviderNotFound

__all__ = [
    "EVENT_REGISTRY",
    "DomainEvent",
    "EventMeta",
    "event_from",
    "make_meta",
    "register",
]


class DomainEvent(BaseModel):
    """Immutable past-tense fact. Subclasses set a unique ``event_type``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_type: ClassVar[str] = "domain.event"


class EventMeta(BaseModel):
    """Transport envelope wrapping a `DomainEvent` on the bus and in the outbox."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: str
    occurred_at: datetime
    tenant_id: uuid.UUID
    correlation_id: uuid.UUID
    causation_id: uuid.UUID | None = None
    producer: str
    aggregate_id: uuid.UUID | None = None
    schema_version: int = 1


EVENT_REGISTRY: dict[str, type[DomainEvent]] = {}


def register[E: type[DomainEvent]](cls: E) -> E:
    """Class decorator registering ``cls`` under its ``event_type``.

    Raises:
        InvariantViolation: if the class did not override the base ``event_type``
            or if ``event_type`` is already registered to a different class.
    """

    event_type = cls.event_type
    if event_type == DomainEvent.event_type:
        raise InvariantViolation(
            f"{cls.__name__} must override the class-level 'event_type'"
        )
    existing = EVENT_REGISTRY.get(event_type)
    if existing is not None and existing is not cls:
        raise InvariantViolation(
            f"event_type {event_type!r} already registered to {existing.__name__}"
        )
    EVENT_REGISTRY[event_type] = cls
    return cls


def event_from(type: str, payload: dict) -> DomainEvent:
    """Rebuild a `DomainEvent` subclass instance from its type name and payload.

    Raises:
        ProviderNotFound: if ``type`` is not present in `EVENT_REGISTRY`.
        pydantic.ValidationError: if ``payload`` violates the event schema.
    """

    try:
        cls = EVENT_REGISTRY[type]
    except KeyError as exc:
        raise ProviderNotFound(f"no event registered for type {type!r}") from exc
    return cls.model_validate(payload)


def make_meta(
    *,
    event_type: str,
    tenant_id: uuid.UUID,
    aggregate_id: uuid.UUID,
    producer: str,
    causation_id: uuid.UUID | None = None,
    schema_version: int = 1,
) -> EventMeta:
    """Build an `EventMeta`, threading the run's correlation id (per D3).

    ``correlation_id`` is ``current_correlation()`` when one is bound (so every
    event on a run shares it), otherwise a freshly minted-and-bound id. This is
    the single construction site for EventMeta — never set ``correlation_id``
    inline, or each event would get a distinct correlation and the run would no
    longer be reconstructable from one id (spec §8/§10).

    ``schema_version`` defaults to 1 so existing call sites are unaffected;
    callers whose event body carries its own ``schema_version`` should pass it
    through so the envelope matches the payload it wraps.
    """

    return EventMeta(
        event_type=event_type,
        occurred_at=datetime.now(UTC),
        tenant_id=tenant_id,
        correlation_id=current_correlation() or new_correlation(),
        causation_id=causation_id,
        producer=producer,
        aggregate_id=aggregate_id,
        schema_version=schema_version,
    )
