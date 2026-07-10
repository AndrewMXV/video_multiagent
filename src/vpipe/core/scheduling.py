"""Pure scheduling-time helpers (domain-agnostic, stdlib only).

Used by the publish scheduler (daily-window + quota-reset boundaries) and the
YouTube adapter (quota-exhausted defer target). Kept in ``core`` so both the
plugin and the context depend only inward.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

# YouTube Data API quota resets at midnight US Pacific.
YOUTUBE_QUOTA_TZ = "America/Los_Angeles"


def _as_aware(now: datetime) -> datetime:
    if now.tzinfo is None:
        raise ValueError("scheduling helpers require a timezone-aware datetime")
    return now


def next_local_midnight(now: datetime, tz: str) -> datetime:
    """Return the next 00:00 in ``tz`` strictly after ``now``, as tz-aware UTC.

    DST-safe: the arithmetic is done in the local zone (so a day is the local
    calendar day, not a fixed 24 h), then converted back to UTC.
    """
    zone = ZoneInfo(tz)
    local = _as_aware(now).astimezone(zone)
    tomorrow = (local + timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return tomorrow.astimezone(ZoneInfo("UTC"))


def last_local_midnight(now: datetime, tz: str) -> datetime:
    """Return the most recent 00:00 in ``tz`` at or before ``now`` (UTC-aware).

    The start of the current local day — the boundary for "uploads today".
    """
    zone = ZoneInfo(tz)
    local = _as_aware(now).astimezone(zone)
    today = local.replace(hour=0, minute=0, second=0, microsecond=0)
    return today.astimezone(ZoneInfo("UTC"))


def next_youtube_quota_reset(now: datetime) -> datetime:
    """Next YouTube Data API quota reset (midnight US Pacific) after ``now``."""
    return next_local_midnight(now, YOUTUBE_QUOTA_TZ)
