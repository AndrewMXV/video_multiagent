"""Unit tests for correlation-id context propagation (core/context.py)."""

from __future__ import annotations

import json
import uuid

import pytest
import structlog

from vpipe.core.context import bind_correlation, current_correlation, new_correlation


@pytest.fixture(autouse=True)
def _reset_correlation():
    """Isolate the correlation ContextVar per test (sync tests share a context)."""
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def test_current_correlation_is_none_when_unbound() -> None:
    assert current_correlation() is None


def test_new_correlation_mints_binds_and_returns() -> None:
    cid = new_correlation()
    assert isinstance(cid, uuid.UUID)
    assert current_correlation() == cid


def test_bind_correlation_sets_current_and_returns_resettable_token() -> None:
    from vpipe.core import context as ctx

    cid = uuid.uuid4()
    token = bind_correlation(cid)
    assert current_correlation() == cid
    ctx._correlation.reset(token)
    assert current_correlation() is None


def test_new_correlation_replaces_prior_binding() -> None:
    first = new_correlation()
    second = new_correlation()
    assert first != second
    assert current_correlation() == second


def test_bind_correlation_stamps_structlog(capsys) -> None:
    from vpipe.core.observability import configure_logging, get_logger

    structlog.contextvars.clear_contextvars()
    configure_logging(json=True)
    cid = uuid.uuid4()
    bind_correlation(cid)
    get_logger("test").info("hello")

    line = capsys.readouterr().out.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["correlation_id"] == str(cid)
    structlog.contextvars.clear_contextvars()
