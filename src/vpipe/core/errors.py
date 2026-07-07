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
