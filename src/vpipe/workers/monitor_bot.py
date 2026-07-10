"""MonitorBot — pushes monitoring events to Telegram + answers stat queries.

Push side (poll the persisted trail, dedupe via the notifications ledger, send
exactly once): mirrors the scheduler's stateless philosophy — no live coupling
of core/runner to the notifier. Pull side (optional, Telegram only): long-poll
getUpdates for /summary (derived counts) and /stats (live YouTube metrics).
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import ClassVar, NamedTuple

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.contexts.clips.infrastructure import ClipORM
from vpipe.contexts.compliance.infrastructure import ComplianceEventORM
from vpipe.contexts.publishing.infrastructure import PublicationORM
from vpipe.core.clock import Clock
from vpipe.core.observability import get_logger
from vpipe.core.ports.notifier import Notifier
from vpipe.core.scheduling import last_local_midnight
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.notifications import NotificationsRepo
from vpipe.persistence.task_store import TaskORM


class Pending(NamedTuple):
    kind: str          # ledger dedupe kind
    ref: str           # ledger dedupe ref (stable per event)
    text: str          # Markdown message


# --------------------------- pure message formatters -------------------------
def _platform_url(platform: str, external_id: str) -> str:
    if platform == "youtube":
        return f"https://youtu.be/{external_id}"
    return f"{platform}: {external_id}"


# Plain text only (no Markdown) — messages mix arbitrary ids/errors/URLs that
# break Telegram entity parsing; emoji + UPPERCASE carry the emphasis.
def fmt_published(platform: str, external_id: str) -> str:
    return f"✅ PUBLISHED to {platform}\n{_platform_url(platform, external_id)}"


def fmt_quota() -> str:
    return "⏳ QUOTA EXHAUSTED for today — publishing deferred to the next reset."


def fmt_dlq(worker: str, entity_id: str, error: str) -> str:
    return (
        f"🛑 TASK DEAD-LETTERED ({worker})\n"
        f"entity {entity_id[:12]}\n{(error or '')[:200]}"
    )


def fmt_rejected(reason: str, video_id: str) -> str:
    return f"⛔ UPLOAD REJECTED ({reason})\nvideo {video_id} — not published."


def fmt_summary(published_today: int, quota_left: int, waiting: int, dead: int) -> str:
    return (
        "📊 TODAY\n"
        f"published: {published_today}\n"
        f"quota left: {quota_left}\n"
        f"APPROVED waiting: {waiting}\n"
        f"dead-lettered: {dead}"
    )


@dataclass(frozen=True)
class MonitorConfig:
    daily_cap: int = 6
    timezone: str = "America/Los_Angeles"
    poll_s: float = 5.0


class MonitorBot:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        notifier: Notifier,
        clock: Clock,
        tenant: TenantContext,
        config: MonitorConfig,
        logger=None,
    ) -> None:
        self._sf = session_factory
        self._notifier = notifier
        self._clock = clock
        self._tenant = tenant
        self._config = config
        self._log = logger or get_logger("vpipe.workers.monitor_bot")

    async def _collect(self, session: AsyncSession, now: datetime) -> list[Pending]:
        tid = self._tenant.tenant_id
        out: list[Pending] = []

        # published — one per publication row, across ALL platforms
        pubs = (
            await session.execute(
                select(PublicationORM).where(
                    PublicationORM.tenant_id == tid,
                    PublicationORM.status == "published",
                )
            )
        ).scalars().all()
        for p in pubs:
            out.append(Pending(
                "published", f"{p.platform}:{p.external_id}",
                fmt_published(p.platform, str(p.external_id)),
            ))

        # dlq — one per dead task
        dead = (
            await session.execute(
                select(TaskORM).where(
                    TaskORM.tenant_id == tid, TaskORM.status == "dead",
                )
            )
        ).scalars().all()
        for t in dead:
            out.append(
                Pending("dlq", str(t.id), fmt_dlq(t.worker, t.entity_id, t.last_error or ""))
            )

        # quota — a publishing task deferred into the future (scheduler's signal)
        deferred = (
            await session.execute(
                select(TaskORM).where(
                    TaskORM.tenant_id == tid,
                    TaskORM.worker == "publishing",
                    TaskORM.status == "pending",
                    TaskORM.available_at > now,
                )
            )
        ).scalars().all()
        for t in deferred:
            out.append(Pending("quota", str(t.id), fmt_quota()))

        # rejected/strike — compliance event recorded by the publishing worker
        rejects = (
            await session.execute(
                select(ComplianceEventORM).where(
                    ComplianceEventORM.tenant_id == tid,
                    ComplianceEventORM.event_type == "publish.rejected",
                )
            )
        ).scalars().all()
        for e in rejects:
            details = e.details or {}
            out.append(Pending(
                "rejected", str(e.id),
                fmt_rejected(str(details.get("reason", "rejected")),
                             str(details.get("video_id", "?"))),
            ))
        return out

    async def push_tick(self) -> int:
        """Send every not-yet-sent notable event. Returns how many were sent.

        The ledger row is committed PER ITEM, right after its send: a delivery
        error mid-tick never rolls back events already sent (which would resend
        them), and a restart resumes cleanly. Exactly-once in steady state;
        a crash strictly between send and commit degrades to at-least-once
        (acceptable for monitoring, and unavoidable without 2PC).
        """
        now = self._clock.now()
        async with self._sf() as session:
            pending = await self._collect(session, now)
            ledger = NotificationsRepo(session, self._tenant.tenant_id)
            fresh = [i for i in pending if not await ledger.already_sent(i.kind, i.ref)]

        sent = 0
        for item in fresh:
            await self._notifier.send(item.text)          # may raise -> retry next tick
            async with self._sf() as session:
                await NotificationsRepo(session, self._tenant.tenant_id).mark_sent(
                    item.kind, item.ref
                )
                await session.commit()
            sent += 1
        if sent:
            self._log.info("monitor.pushed", count=sent)
        return sent

    async def recent_published(self, limit: int = 5) -> list[tuple[str, str]]:
        """(external_id, title-or-none) of the newest published YOUTUBE videos.

        Scoped to youtube: /stats reads live metrics via the YouTube Data API,
        which only that platform exposes here (other platforms have no metrics
        fetcher yet).
        """
        tid = self._tenant.tenant_id
        async with self._sf() as session:
            rows = (await session.execute(
                select(PublicationORM.external_id, PublicationORM.clip_id)
                .where(
                    PublicationORM.tenant_id == tid,
                    PublicationORM.platform == "youtube",
                    PublicationORM.status == "published",
                )
                .order_by(PublicationORM.published_at.desc())
                .limit(limit)
            )).all()
        return [(str(r[0]), "") for r in rows]

    async def stats(self, stats_fn: Callable[[list[str]], Awaitable[dict]]) -> str:
        """Live metrics for recent published videos via the injected fetcher."""
        recent = await self.recent_published()
        if not recent:
            return "No published videos yet."
        ids = [vid for vid, _ in recent]
        try:
            metrics = await stats_fn(ids)
        except Exception as exc:  # noqa: BLE001 - surfaced to the operator
            return f"⚠️ stats unavailable: {exc}"
        lines = ["📈 Recent videos"]
        for vid in ids:
            m = metrics.get(vid, {})
            title = (m.get("title") or "")[:40]
            lines.append(
                f"https://youtu.be/{vid} {title}\n"
                f"  👁 {m.get('views', 0)}  👍 {m.get('likes', 0)}  💬 {m.get('comments', 0)}"
            )
        return "\n".join(lines)

    async def summary(self) -> str:
        """Derive today's counts (same boundaries as the scheduler)."""
        now = self._clock.now()
        tid = self._tenant.tenant_id
        day_start = last_local_midnight(now, self._config.timezone)
        async with self._sf() as session:
            # published today across ALL platforms (multi-platform overview)
            published = (await session.execute(
                select(func.count()).select_from(PublicationORM).where(
                    PublicationORM.tenant_id == tid,
                    PublicationORM.status == "published",
                    PublicationORM.published_at >= day_start,
                )
            )).scalar_one()
            waiting = (await session.execute(
                select(func.count()).select_from(ClipORM).where(
                    ClipORM.tenant_id == tid, ClipORM.status == "approved",
                )
            )).scalar_one()
            dead = (await session.execute(
                select(func.count()).select_from(TaskORM).where(
                    TaskORM.tenant_id == tid, TaskORM.status == "dead",
                )
            )).scalar_one()
        quota_left = max(0, self._config.daily_cap - int(published or 0))
        return fmt_summary(int(published or 0), quota_left, int(waiting or 0), int(dead or 0))

    async def run_forever(self, poll: timedelta | None = None) -> None:
        interval = poll or timedelta(seconds=self._config.poll_s)
        self._log.info("monitor.started", poll_s=interval.total_seconds())
        while True:
            try:
                await self.push_tick()
            except Exception as exc:  # noqa: BLE001 - a delivery blip must not kill the loop
                self._log.warning("monitor.push_failed", error=str(exc))
            await asyncio.sleep(interval.total_seconds())

    async def serve_commands(
        self, client, stats_fn: Callable[[list[str]], Awaitable[dict]],
    ) -> None:
        """Long-poll getUpdates and answer /start, /summary, /stats.

        ``client`` is a TelegramClient (pull side); ``stats_fn`` fetches live
        metrics. Best-effort: a getUpdates hiccup is logged and retried, never
        fatal. Runs concurrently with the push loop.
        """
        offset: int | None = None
        while True:
            try:
                updates = await client.get_updates(offset)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("monitor.getupdates_failed", error=str(exc))
                await asyncio.sleep(3)
                continue
            for upd in updates:
                offset = int(upd["update_id"]) + 1
                await self.handle_update(upd, client, stats_fn)

    _KEYBOARD: ClassVar[dict] = {
        "keyboard": [["/summary", "/stats"]], "resize_keyboard": True,
    }

    async def handle_update(
        self, upd: dict, client, stats_fn: Callable[[list[str]], Awaitable[dict]],
    ) -> None:
        """Dispatch one getUpdates entry to a reply (extracted for testing)."""
        message = upd.get("message") or {}
        text = (message.get("text") or "").strip()
        cmd = text.split()[0] if text else ""
        if cmd == "/start":
            chat = message.get("chat", {}).get("id")
            await client.send(
                f"Monitoring bot ready. This chat id is `{chat}`.",
                reply_markup=self._KEYBOARD,
            )
        elif cmd == "/summary":
            await client.send(await self.summary(), reply_markup=self._KEYBOARD)
        elif cmd == "/stats":
            await client.send(await self.stats(stats_fn), reply_markup=self._KEYBOARD)


def build_monitor_config(settings) -> MonitorConfig:
    return MonitorConfig(
        daily_cap=settings.scheduler.daily_cap,
        timezone=settings.scheduler.timezone,
        poll_s=settings.telegram.poll_s,
    )


def build_notifier(settings) -> Notifier:
    """Pick the notifier from config: Telegram when enabled+configured, else fake."""
    tg = settings.telegram
    if tg.enabled and tg.token and tg.chat_id:
        from vpipe.plugins.notifier_telegram import TelegramConfig, TelegramNotifier
        return TelegramNotifier(TelegramConfig(token=tg.token, chat_id=tg.chat_id))
    from vpipe.plugins.notifier_fake import FakeNotifier
    return FakeNotifier()
