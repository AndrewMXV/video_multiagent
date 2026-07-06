"""Unit tests for core primitives: ids, errors, clock, tenancy."""
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from vpipe.core import ids


def test_typed_ids_are_uuid_subclasses() -> None:
    for factory in (
        ids.new_tenant_id,
        ids.new_movie_id,
        ids.new_clip_id,
        ids.new_task_id,
        ids.new_workflow_id,
    ):
        value = factory()
        assert isinstance(value, uuid.UUID)


def test_typed_ids_are_distinct_types() -> None:
    assert issubclass(ids.TenantId, uuid.UUID)
    assert ids.TenantId is not ids.MovieId
    tenant = ids.new_tenant_id()
    movie = ids.new_movie_id()
    assert type(tenant) is ids.TenantId
    assert type(movie) is ids.MovieId


def test_typed_id_uuid_roundtrip() -> None:
    original = ids.new_movie_id()
    restored = ids.MovieId(str(original))
    assert restored == original
    assert isinstance(restored, ids.MovieId)
    # bytes roundtrip too
    from_bytes = ids.MovieId(bytes=original.bytes)
    assert from_bytes == original


def test_factories_produce_unique_values() -> None:
    values = {ids.new_task_id() for _ in range(100)}
    assert len(values) == 100


# ============ errors tests ============

def test_error_hierarchy_isinstance() -> None:
    from vpipe.core import errors

    for cls in (
        errors.RetryableError,
        errors.ProviderNotFound,
        errors.InvariantViolation,
        errors.InvalidStateTransition,
        errors.CrossTenantAccess,
    ):
        assert issubclass(cls, errors.VpipeError)
        assert issubclass(cls, Exception)
        instance = cls("boom")
        assert isinstance(instance, errors.VpipeError)
        assert str(instance) == "boom"


def test_errors_are_catchable_as_base() -> None:
    from vpipe.core import errors

    with pytest.raises(errors.VpipeError):
        raise errors.CrossTenantAccess("tenant mismatch")
    # a non-vpipe error is NOT a VpipeError
    assert not isinstance(ValueError("x"), errors.VpipeError)


# ============ clock tests ============

def test_system_clock_now_is_tz_aware_utc() -> None:
    from vpipe.core import clock as clock_mod

    sc = clock_mod.SystemClock()
    before = datetime.now(UTC)
    value = sc.now()
    after = datetime.now(UTC)
    assert value.tzinfo is not None
    assert value.utcoffset() == timedelta(0)  # UTC
    assert before <= value <= after


def test_system_clock_satisfies_protocol() -> None:
    from vpipe.core import clock as clock_mod

    # runtime_checkable Protocol membership
    assert isinstance(clock_mod.SystemClock(), clock_mod.Clock)
    assert isinstance(clock_mod.FixedClock(datetime.now(UTC)), clock_mod.Clock)


def test_fixed_clock_returns_fixed_value_and_advances() -> None:
    from vpipe.core import clock as clock_mod

    start = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    fc = clock_mod.FixedClock(start)
    assert fc.now() == start
    assert fc.now() == start  # stable across calls
    fc.advance(timedelta(seconds=30))
    assert fc.now() == start + timedelta(seconds=30)
    fc.advance(timedelta(hours=1))
    assert fc.now() == start + timedelta(seconds=30) + timedelta(hours=1)


def test_fixed_clock_rejects_naive_datetime() -> None:
    from vpipe.core import clock as clock_mod
    from vpipe.core import errors

    naive = datetime(2026, 1, 1, 12, 0, 0)
    with pytest.raises(errors.InvariantViolation):
        clock_mod.FixedClock(naive)


# ============ tenancy tests ============

def test_tenant_context_is_frozen_and_slotted() -> None:
    from vpipe.core import tenancy

    ctx = tenancy.TenantContext(tenant_id=ids.new_tenant_id())
    with pytest.raises(Exception):  # noqa: B017 # FrozenInstanceError (a dataclasses subclass)
        ctx.tenant_id = ids.new_tenant_id()  # type: ignore[misc]
    # slots => no __dict__
    assert not hasattr(ctx, "__dict__")


def test_current_tenant_raises_when_unbound() -> None:
    from vpipe.core import errors, tenancy

    with pytest.raises(errors.InvariantViolation):
        tenancy.current_tenant()


def test_bind_and_current_tenant_roundtrip() -> None:
    from vpipe.core import errors, tenancy

    tid = ids.new_tenant_id()
    ctx = tenancy.TenantContext(tenant_id=tid)
    token = tenancy.bind_tenant(ctx)
    try:
        assert tenancy.current_tenant() is ctx
        assert tenancy.current_tenant().tenant_id == tid
    finally:
        tenancy.unbind_tenant(token)
    # after unbind it raises again
    with pytest.raises(errors.InvariantViolation):
        tenancy.current_tenant()


def test_nested_bind_restores_previous_on_unbind() -> None:
    from vpipe.core import tenancy

    outer = tenancy.TenantContext(tenant_id=ids.new_tenant_id())
    inner = tenancy.TenantContext(tenant_id=ids.new_tenant_id())
    outer_token = tenancy.bind_tenant(outer)
    try:
        inner_token = tenancy.bind_tenant(inner)
        assert tenancy.current_tenant() is inner
        tenancy.unbind_tenant(inner_token)
        assert tenancy.current_tenant() is outer
    finally:
        tenancy.unbind_tenant(outer_token)
