"""Exception hierarchy for the vpipe platform.

Every deliberate failure raised by platform code derives from
:class:`VpipeError` so callers can catch the whole family. ``RetryableError``
is special-cased by the :class:`~vpipe.core.runner.WorkerRunner`: it triggers a
backoff-and-retry ``nack`` instead of a terminal one.
"""
from __future__ import annotations

__all__ = [
    "VpipeError",
    "RetryableError",
    "DeferTask",
    "ProviderNotFound",
    "InvariantViolation",
    "InvalidStateTransition",
    "CrossTenantAccess",
    "LlmOutputError",
]


class VpipeError(Exception):
    """Base class for all deliberate platform errors."""


class RetryableError(VpipeError):
    """A transient failure; the runner should nack with backoff and retry."""


class DeferTask(VpipeError):
    """A worker asks to park this task until ``until`` — NOT a failure.

    Unlike ``RetryableError`` (backoff nack, bumps ``attempt``), a defer is a
    deliberate "not now, come back at ``until``": the runner re-queues the SAME
    task with ``available_at = until`` and LEAVES ``attempt`` untouched, so a
    long wait (e.g. until the daily API-quota reset) never exhausts the retry
    budget or dead-letters the task. The clip/entity is never re-enqueued, so
    the idempotency key is never burned.
    """

    def __init__(self, until, reason: str = "") -> None:
        super().__init__(reason or f"deferred until {until}")
        self.until = until
        self.reason = reason


class ProviderNotFound(VpipeError):
    """A requested plugin provider (kind, name) is not registered."""


class InvariantViolation(VpipeError):
    """A domain or platform invariant was violated."""


class InvalidStateTransition(VpipeError):
    """An aggregate was asked to move between states in a way its state machine forbids."""


class CrossTenantAccess(VpipeError):
    """An operation attempted to read or write data belonging to another tenant."""


class LlmOutputError(VpipeError):
    """LLM produced unusable output (refusal, content filter, truncation, schema-invalid).

    Terminal by design — retrying a refusal or an undersized output budget
    re-pays for the same failure, so the runner dead-letters it.
    """
