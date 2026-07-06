"""Unit tests for the make_meta EventMeta factory (single construction path)."""

from __future__ import annotations

import uuid

import pytest

from vpipe.core.context import bind_correlation, current_correlation
from vpipe.core.events import EventMeta, make_meta


@pytest.fixture(autouse=True)
def _reset_correlation():
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def test_make_meta_builds_event_meta() -> None:
    tenant = uuid.uuid4()
    agg = uuid.uuid4()
    meta = make_meta(
        event_type="movie.added",
        tenant_id=tenant,
        aggregate_id=agg,
        producer="vpipe.contexts.movies",
    )
    assert isinstance(meta, EventMeta)
    assert meta.event_type == "movie.added"
    assert meta.tenant_id == tenant
    assert meta.aggregate_id == agg
    assert meta.producer == "vpipe.contexts.movies"
    assert meta.causation_id is None
    assert isinstance(meta.correlation_id, uuid.UUID)


def test_make_meta_uses_bound_correlation() -> None:
    cid = uuid.uuid4()
    bind_correlation(cid)
    meta = make_meta(
        event_type="movie.added",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    assert meta.correlation_id == cid


def test_make_meta_mints_and_binds_when_unbound() -> None:
    assert current_correlation() is None
    meta = make_meta(
        event_type="movie.added",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    # the minted id is now bound for the rest of the run
    assert current_correlation() == meta.correlation_id


def test_make_meta_threads_one_correlation_across_events() -> None:
    first = make_meta(
        event_type="movie.added",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    second = make_meta(
        event_type="movie.scanned",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
    )
    assert first.correlation_id == second.correlation_id


def test_make_meta_passes_causation_id() -> None:
    caus = uuid.uuid4()
    meta = make_meta(
        event_type="movie.scanned",
        tenant_id=uuid.uuid4(),
        aggregate_id=uuid.uuid4(),
        producer="p",
        causation_id=caus,
    )
    assert meta.causation_id == caus
