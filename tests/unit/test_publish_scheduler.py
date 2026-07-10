"""Unit tests for the pure publish-scheduler gate cascade."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

from vpipe.workers.publish_scheduler import (
    SchedulerConfig,
    Snapshot,
    build_scheduler_config,
    plan_publish,
)

# 2026-07-10 20:00 UTC = 13:00 PT — inside the default 09-23 PT window.
_NOW = datetime(2026, 7, 10, 20, 0, tzinfo=UTC)
_CFG = SchedulerConfig()  # daily_cap=6, 09-23 PT, even spread


def _snap(**kw) -> Snapshot:
    base = dict(
        now=_NOW, published_today=0, deferred_until=None,
        last_enqueue_at=None, eligible_clip_id="clip-1",
    )
    return Snapshot(**{**base, **kw})


def test_enqueues_the_eligible_clip_when_all_gates_pass() -> None:
    plan = plan_publish(_snap(), _CFG)
    assert plan.clip_id == "clip-1" and plan.reason == "enqueue"


def test_outside_window_skips() -> None:
    # 08:00 UTC = 01:00 PT — before the 09:00 window
    plan = plan_publish(_snap(now=datetime(2026, 7, 10, 8, 0, tzinfo=UTC)), _CFG)
    assert plan.clip_id is None and plan.reason == "outside-window"


def test_quota_block_pauses_until_deferred_time() -> None:
    plan = plan_publish(_snap(deferred_until=_NOW + timedelta(hours=3)), _CFG)
    assert plan.clip_id is None and plan.reason == "quota-blocked"
    # once the defer time has passed it no longer blocks
    passed = plan_publish(_snap(deferred_until=_NOW - timedelta(seconds=1)), _CFG)
    assert passed.reason == "enqueue"


def test_daily_cap_reached_skips() -> None:
    plan = plan_publish(_snap(published_today=6), _CFG)
    assert plan.clip_id is None and plan.reason == "daily-cap-reached"


def test_pace_gate_holds_until_interval_elapses() -> None:
    # even spread over 14h / 6 ≈ 2h20m; 1h ago is still too soon
    recent = plan_publish(_snap(last_enqueue_at=_NOW - timedelta(hours=1)), _CFG)
    assert recent.reason == "paced"
    old = plan_publish(_snap(last_enqueue_at=_NOW - timedelta(hours=3)), _CFG)
    assert old.reason == "enqueue"


def test_no_eligible_clip_skips() -> None:
    plan = plan_publish(_snap(eligible_clip_id=None), _CFG)
    assert plan.clip_id is None and plan.reason == "no-eligible-clip"


def test_gate_order_window_before_everything() -> None:
    # outside window AND over cap AND no clip -> window wins (first gate)
    plan = plan_publish(
        _snap(now=datetime(2026, 7, 10, 8, 0, tzinfo=UTC),
              published_today=99, eligible_clip_id=None),
        _CFG,
    )
    assert plan.reason == "outside-window"


def test_interval_override_beats_even_spread() -> None:
    cfg = SchedulerConfig(interval_min=30)
    assert cfg.interval() == timedelta(minutes=30)
    # 40 min since last enqueue > 30 min override -> enqueue
    plan = plan_publish(_snap(last_enqueue_at=_NOW - timedelta(minutes=40)), cfg)
    assert plan.reason == "enqueue"


def test_even_spread_interval_derives_from_window_and_cap() -> None:
    # (23-9)h / 6 = 2h20m
    assert SchedulerConfig().interval() == timedelta(hours=14) / 6


def test_build_config_maps_platform() -> None:
    from vpipe.core.config import PlatformSettings

    cfg = build_scheduler_config(
        PlatformSettings(name="tiktok", provider="dryrun", daily_cap=10, interval_min=15)
    )
    assert cfg.platform == "tiktok" and cfg.daily_cap == 10 and cfg.interval_min == 15
