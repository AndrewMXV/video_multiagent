"""Correlation-id propagation for a single run (spec §8/§10, per D3).

One ``correlation_id`` threads a whole run so the spine is reconstructable from
structlog + the control-plane tables. ``new_correlation`` mints and binds a
fresh id at the start of a run (``RegisterMovie.execute``, ``WorkerRunner``);
``make_meta`` (core/events.py) reads ``current_correlation() or
new_correlation()`` so every event emitted on the run shares that id. Binding
also stamps the id into structlog so every log line on the run carries it.

Part of ``core`` and importable by the domain — imports nothing from
``contexts``/``workers``/``plugins``.
"""

from __future__ import annotations

import uuid
from contextvars import ContextVar, Token

from vpipe.core.observability import bind_context

__all__ = ["bind_correlation", "current_correlation", "new_correlation"]

_correlation: ContextVar[uuid.UUID | None] = ContextVar(
    "vpipe_correlation_id", default=None
)


def bind_correlation(cid: uuid.UUID) -> Token:
    """Bind ``cid`` as the current correlation id and stamp it into structlog.

    Returns the ContextVar ``Token`` so a caller can ``_correlation.reset(token)``
    to restore the previous binding (used by scoped runs and tests).
    """

    token = _correlation.set(cid)
    bind_context(correlation_id=cid)
    return token


def current_correlation() -> uuid.UUID | None:
    """Return the correlation id bound to the current context, or ``None``."""

    return _correlation.get()


def new_correlation() -> uuid.UUID:
    """Mint a fresh uuid4 correlation id, bind it, and return it."""

    cid = uuid.uuid4()
    bind_correlation(cid)
    return cid
