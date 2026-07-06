"""Time abstraction so business code never calls ``datetime.now`` directly.

A :class:`Clock` is injected everywhere a timestamp is needed. Production uses
:class:`SystemClock`; tests use :class:`FixedClock` to make time deterministic.
All clocks return timezone-aware UTC datetimes.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol, runtime_checkable

from vpipe.core.errors import InvariantViolation

__all__ = ["Clock", "SystemClock", "FixedClock"]


@runtime_checkable
class Clock(Protocol):
    """Source of the current time as a tz-aware UTC ``datetime``."""

    def now(self) -> datetime:
        """Return the current time as a timezone-aware UTC datetime."""
        ...


class SystemClock:
    """Real wall-clock time in UTC."""

    def now(self) -> datetime:
        """Return :func:`datetime.now` in UTC."""
        return datetime.now(UTC)


class FixedClock:
    """A controllable clock for tests.

    Holds a fixed instant that only moves when :meth:`advance` is called.
    """

    def __init__(self, now_value: datetime) -> None:
        if now_value.tzinfo is None or now_value.utcoffset() is None:
            raise InvariantViolation("FixedClock requires a timezone-aware datetime")
        self._now = now_value.astimezone(UTC)

    def now(self) -> datetime:
        """Return the current fixed instant (UTC)."""
        return self._now

    def advance(self, delta: timedelta) -> None:
        """Move the clock forward (or backward) by ``delta``."""
        self._now = self._now + delta
