"""Unit tests for the DomainEvent base, EventMeta envelope, and registry."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from vpipe.core.errors import InvariantViolation, ProviderNotFound
from vpipe.core.events import (
    EVENT_REGISTRY,
    DomainEvent,
    EventMeta,
    event_from,
    register,
)


@register
class _MovieAdded(DomainEvent):
    event_type = "test.movie.added"
    movie_id: uuid.UUID
    title: str


@register
class _MovieScanned(DomainEvent):
    event_type = "test.movie.scanned"
    movie_id: uuid.UUID
    duration: float


def test_two_events_registered() -> None:
    assert EVENT_REGISTRY["test.movie.added"] is _MovieAdded
    assert EVENT_REGISTRY["test.movie.scanned"] is _MovieScanned


def test_event_from_roundtrip() -> None:
    mid = uuid.uuid4()
    original = _MovieAdded(movie_id=mid, title="Blade Runner")
    rebuilt = event_from("test.movie.added", original.model_dump(mode="json"))
    assert isinstance(rebuilt, _MovieAdded)
    assert rebuilt.movie_id == mid
    assert rebuilt.title == "Blade Runner"


def test_event_from_unknown_raises() -> None:
    with pytest.raises(ProviderNotFound):
        event_from("test.does.not.exist", {})


def test_extra_field_forbidden() -> None:
    with pytest.raises(ValidationError):
        _MovieAdded(movie_id=uuid.uuid4(), title="X", bogus=1)


def test_register_requires_overridden_event_type() -> None:
    with pytest.raises(InvariantViolation):

        @register
        class _Unnamed(DomainEvent):
            value: int


def test_event_meta_defaults_and_optional_causation() -> None:
    meta = EventMeta(
        event_type="test.movie.added",
        occurred_at=datetime.now(UTC),
        tenant_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        producer="unit-test",
    )
    assert isinstance(meta.event_id, uuid.UUID)
    assert meta.causation_id is None
    assert meta.aggregate_id is None
    assert meta.schema_version == 1
