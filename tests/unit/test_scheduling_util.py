"""Unit tests for the pure scheduling-time helpers."""
from __future__ import annotations

from datetime import UTC, datetime

from vpipe.core.scheduling import (
    last_local_midnight,
    next_local_midnight,
    next_youtube_quota_reset,
)


def _utc(y, mo, d, h, mi=0) -> datetime:
    return datetime(y, mo, d, h, mi, tzinfo=UTC)


def test_next_pt_midnight_in_summer_is_0700_utc() -> None:
    # 2026-07-10 14:40 PT (PDT, UTC-7) -> next midnight = 2026-07-11 07:00 UTC
    got = next_youtube_quota_reset(_utc(2026, 7, 10, 21, 40))
    assert got == _utc(2026, 7, 11, 7, 0)


def test_next_pt_midnight_in_winter_is_0800_utc() -> None:
    # January = PST (UTC-8): next midnight = 08:00 UTC
    got = next_youtube_quota_reset(_utc(2026, 1, 15, 12, 0))
    assert got == _utc(2026, 1, 16, 8, 0)


def test_next_midnight_is_strictly_after_now_even_at_local_midnight() -> None:
    # exactly PT midnight (07:00 UTC in summer) -> the NEXT one, not the same
    got = next_local_midnight(_utc(2026, 7, 11, 7, 0), "America/Los_Angeles")
    assert got == _utc(2026, 7, 12, 7, 0)


def test_last_local_midnight_is_start_of_current_local_day() -> None:
    # 2026-07-10 21:40 UTC = 14:40 PT -> current local day started 2026-07-10 07:00 UTC
    got = last_local_midnight(_utc(2026, 7, 10, 21, 40), "America/Los_Angeles")
    assert got == _utc(2026, 7, 10, 7, 0)


def test_last_and_next_bracket_now() -> None:
    now = _utc(2026, 7, 10, 21, 40)
    assert last_local_midnight(now, "America/Los_Angeles") <= now
    assert next_youtube_quota_reset(now) > now


def test_naive_datetime_is_rejected() -> None:
    import pytest
    with pytest.raises(ValueError):
        next_local_midnight(datetime(2026, 7, 10, 12, 0), "America/Los_Angeles")
