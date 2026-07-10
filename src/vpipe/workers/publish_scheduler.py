"""Autonomous publish scheduler — paces uploads under the daily API quota.

A control-plane loop (like the OutboxRelay), NOT a task worker: each tick it
reads the world (clips / tasks / publications) through one session and decides
whether to enqueue ONE ``publish:{clip_id}`` task. Stateless by construction —
every gate is derived from persisted rows, so it is restart-safe and needs no
scheduler state table (increment 11).

Gates (first failing one ends the tick), per the user's decisions:
  window     -> only inside the local active window [start, end)
  quota-block-> a publishing task deferred to the future (quota hit) pauses us
  budget     -> stop once ``daily_cap`` uploads have SUCCEEDED since local reset
  pace       -> even spacing: one enqueue per ``interval``
  eligible   -> oldest APPROVED clip (FIFO) with no publishing task yet
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.contexts.clips.infrastructure import ClipORM
from vpipe.contexts.publishing.infrastructure import PublicationORM
from vpipe.core.clock import Clock
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import TaskQueue, TaskSpec
from vpipe.core.scheduling import last_local_midnight
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.task_store import TaskORM


@dataclass(frozen=True)
class SchedulerConfig:
    platform: str = "youtube"        # publications.platform + publish:{platform}: key prefix
    daily_cap: int = 6
    window_start_hour: int = 9
    window_end_hour: int = 23
    timezone: str = "America/Los_Angeles"
    interval_min: int | None = None
    poll_s: float = 60.0

    def interval(self) -> timedelta:
        """Even spread across the window, unless an explicit override is set."""
        if self.interval_min is not None:
            return timedelta(minutes=self.interval_min)
        hours = max(1, self.window_end_hour - self.window_start_hour)
        return timedelta(hours=hours) / max(1, self.daily_cap)


class Snapshot(NamedTuple):
    """Everything the pure planner needs, gathered once per tick."""

    now: datetime
    published_today: int
    deferred_until: datetime | None      # earliest future available_at of a publish task
    last_enqueue_at: datetime | None     # newest publish-task created_at
    eligible_clip_id: str | None


class Plan(NamedTuple):
    clip_id: str | None                  # enqueue this, or None
    reason: str                          # why (for logs)


def _in_window(now_local_hour: int, start: int, end: int) -> bool:
    return start <= now_local_hour < end


def plan_publish(snap: Snapshot, config: SchedulerConfig) -> Plan:
    """Pure gate cascade → the clip to enqueue (or None + a skip reason)."""
    from zoneinfo import ZoneInfo

    local = snap.now.astimezone(ZoneInfo(config.timezone))
    if not _in_window(local.hour, config.window_start_hour, config.window_end_hour):
        return Plan(None, "outside-window")
    if snap.deferred_until is not None and snap.now < snap.deferred_until:
        return Plan(None, "quota-blocked")
    if snap.published_today >= config.daily_cap:
        return Plan(None, "daily-cap-reached")
    if (
        snap.last_enqueue_at is not None
        and snap.now - snap.last_enqueue_at < config.interval()
    ):
        return Plan(None, "paced")
    if snap.eligible_clip_id is None:
        return Plan(None, "no-eligible-clip")
    return Plan(snap.eligible_clip_id, "enqueue")


class PublishScheduler:
    """The loop: gather a :class:`Snapshot`, apply :func:`plan_publish`, enqueue."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        queue: TaskQueue,
        clock: Clock,
        tenant: TenantContext,
        config: SchedulerConfig,
        logger=None,
    ) -> None:
        self._session_factory = session_factory
        self._queue = queue
        self._clock = clock
        self._tenant = tenant
        self._config = config
        self._log = logger or get_logger("vpipe.workers.publish_scheduler")

    def _key_prefix(self) -> str:
        return f"publish:{self._config.platform}:"

    async def _snapshot(self, session: AsyncSession, now: datetime) -> Snapshot:
        tid = self._tenant.tenant_id
        platform = self._config.platform
        day_start = last_local_midnight(now, self._config.timezone)
        # Tasks for THIS platform only: the platform is encoded in the
        # idempotency key (`publish:{platform}:{clip}`), so a key-prefix filter
        # scopes every task query without touching the JSON payload.
        key_like = self._key_prefix() + "%"

        published_today = (
            await session.execute(
                select(func.count()).select_from(PublicationORM).where(
                    PublicationORM.tenant_id == tid,
                    PublicationORM.platform == platform,
                    PublicationORM.status == "published",
                    PublicationORM.published_at >= day_start,
                )
            )
        ).scalar_one()

        deferred_until = (
            await session.execute(
                select(func.min(TaskORM.available_at)).where(
                    TaskORM.tenant_id == tid,
                    TaskORM.worker == "publishing",
                    TaskORM.idempotency_key.like(key_like),
                    TaskORM.status == "pending",
                    TaskORM.available_at > now,
                )
            )
        ).scalar_one_or_none()

        # Pace on ``available_at`` (set to enqueue-time by the injected clock),
        # NOT ``created_at`` (TimestampMixin's wall clock — diverges from a test
        # clock and, more subtly, from the scheduler's own clock). Future
        # defers (available_at > now) are the quota-block signal, not enqueues,
        # so exclude them.
        last_enqueue_at = (
            await session.execute(
                select(func.max(TaskORM.available_at)).where(
                    TaskORM.tenant_id == tid,
                    TaskORM.worker == "publishing",
                    TaskORM.idempotency_key.like(key_like),
                    TaskORM.available_at <= now,
                )
            )
        ).scalar_one_or_none()

        # Eligible: oldest clip that is publishable (APPROVED or already
        # PUBLISHED to ANOTHER platform — fan-out) and not yet handled for THIS
        # platform (no publish:{platform}: task AND no publication row for it).
        # entity_id stores the dashed str(clip_id); compared in Python since a
        # SQL cast of the Uuid column yields the un-dashed hex form.
        taken = {
            row for row in (
                await session.execute(
                    select(TaskORM.entity_id).where(
                        TaskORM.tenant_id == tid,
                        TaskORM.worker == "publishing",
                        TaskORM.idempotency_key.like(key_like),
                    )
                )
            ).scalars()
        }
        published_ids = {
            str(row) for row in (
                await session.execute(
                    select(PublicationORM.clip_id).where(
                        PublicationORM.tenant_id == tid,
                        PublicationORM.platform == platform,
                        PublicationORM.status == "published",
                    )
                )
            ).scalars()
        }
        candidates = (
            await session.execute(
                select(ClipORM.id)
                .where(
                    ClipORM.tenant_id == tid,
                    ClipORM.status.in_(("approved", "published")),
                    ClipORM.branded_key.is_not(None),
                    ClipORM.seo_title.is_not(None),
                )
                .order_by(ClipORM.created_at.asc())
            )
        ).scalars().all()
        eligible = next(
            (str(cid) for cid in candidates
             if str(cid) not in taken and str(cid) not in published_ids),
            None,
        )

        return Snapshot(
            now=now,
            published_today=int(published_today or 0),
            deferred_until=_aware(deferred_until),
            last_enqueue_at=_aware(last_enqueue_at),
            eligible_clip_id=eligible,
        )

    async def run_once(self) -> bool:
        """One tick. Returns True iff a publish task was enqueued."""
        now = self._clock.now()
        async with self._session_factory() as session:
            snap = await self._snapshot(session, now)
        plan = plan_publish(snap, self._config)
        if plan.clip_id is None:
            self._log.debug("scheduler.skip", reason=plan.reason,
                            published_today=snap.published_today)
            return False
        await self._queue.enqueue(
            TaskSpec(
                tenant_id=self._tenant.tenant_id,
                worker="publishing",
                entity_type="clip",
                entity_id=plan.clip_id,
                idempotency_key=f"{self._key_prefix()}{plan.clip_id}",
                payload={"platform": self._config.platform},
            )
        )
        self._log.info(
            "scheduler.enqueued", clip_id=plan.clip_id, platform=self._config.platform,
            published_today=snap.published_today, daily_cap=self._config.daily_cap,
        )
        return True

    async def run_forever(self, poll: timedelta | None = None) -> None:
        interval = poll or timedelta(seconds=self._config.poll_s)
        self._log.info(
            "scheduler.started", daily_cap=self._config.daily_cap,
            window=f"{self._config.window_start_hour}-{self._config.window_end_hour}",
            tz=self._config.timezone,
        )
        while True:
            await self.run_once()
            await asyncio.sleep(interval.total_seconds())


def _aware(dt: datetime | None) -> datetime | None:
    """Coerce a possibly-naive DB timestamp to UTC-aware (SQLite drops tzinfo)."""
    if dt is None:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def build_scheduler_config(platform, poll_s: float | None = None) -> SchedulerConfig:
    """Adapt a ``PlatformSettings`` to the loop's per-platform config."""
    return SchedulerConfig(
        platform=platform.name,
        daily_cap=platform.daily_cap,
        window_start_hour=platform.window_start_hour,
        window_end_hour=platform.window_end_hour,
        timezone=platform.timezone,
        interval_min=platform.interval_min,
        poll_s=poll_s if poll_s is not None else 60.0,
    )
