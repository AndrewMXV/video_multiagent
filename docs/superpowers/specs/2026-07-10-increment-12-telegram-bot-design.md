# Increment 12 — Telegram bot (monitoring push + stats on demand)

**Goal (user):** a Telegram bot that pushes monitoring events (video published,
quota exhausted, DLQ/error, strike/rejected) and, on a button, replies with
per-video stats.

**User decisions (2026-07-10):** push all four event kinds; stats = live
YouTube metrics (views/likes/comments); strike detection = upload-time only
(`status.uploadStatus`/`rejectionReason`), no polling.

## Empirical pre-checks
1. **Telegram API reachable via the corporate proxy** — `getMe` with a dummy
   token returned HTTP 401 in 0.38 s (auth-rejected but reached). httpx honors
   the env proxy, so no pysocks needed here (unlike httplib2/youtube).
2. **`youtube.upload` scope CANNOT read stats (design-changing).** `videos.list`
   `part=statistics|status|snippet` on a published id returned **403 "insufficient
   authentication scopes"** on all three. Live metrics require the broader
   `youtube.readonly` scope → a one-time re-auth. Consequence:
   - `_SCOPES` gains `youtube.readonly`; a fresh `vpipe youtube-auth` grants both.
   - The `/stats` button degrades gracefully until re-auth (403 → "re-run
     `vpipe youtube-auth` to enable live stats"). Push events need no re-auth.

## Design

### Notifier port (core) + adapters
- `core/ports/notifier.py`: `Notifier.send(text: str) -> None` (Markdown text;
  formatting lives in the bot, not the port).
- `plugins/notifier_fake.py`: collects messages (tests/CI, default).
- `plugins/notifier_telegram.py`: httpx POST `sendMessage` to a configured
  `chat_id`, via env proxy. `[telegram]` extra (lazy import), mirrors youtube.

### Push side — poll the persisted trail (no core→notifier coupling)
A `MonitorBot` control-plane loop (`vpipe run-bot`; folded into `run-all` when
enabled) scans, each tick, for notable events NOT yet in a dedupe ledger, sends
each, and records it — exactly-once, restart-safe, uniform with the scheduler's
stateless philosophy. Sources already in the DB (+ one worker addition):
- **published** → `PublicationORM` rows (`kind='published'`, `ref=external_id`).
- **quota exhausted** → a `publishing` task PENDING with `available_at > now`
  (the scheduler's quota-block signal), `kind='quota'`, `ref=task_id`.
- **dlq** → `tasks` with `status=DEAD` (`kind='dlq'`, `ref=task_id`).
- **rejected/strike** → compliance `publish.rejected` (NEW — worker records it;
  there is no other trail), `kind='rejected'`, `ref=clip_id`.

### notifications ledger (migration 0009)
`notifications(id, tenant_id, kind, ref, created_at)`, unique
`(tenant_id, kind, ref)`. The bot inserts-on-send; a redelivery/restart never
double-notifies. Also the audit trail of what was pushed.

### Pull side — long-poll getUpdates
The same loop long-polls `getUpdates` (offset-tracked) and handles:
- `/start` → replies with the chat id (helps the user set `VPIPE_TELEGRAM__CHAT_ID`).
- `/summary` (+ inline button) → today's counts: published, quota left, APPROVED
  waiting, DLQ — all derived (reuses the scheduler's snapshot queries).
- `/stats` (+ inline button) → live YouTube metrics for recent published videos
  via `videos.list?part=statistics,status` (needs `youtube.readonly`), shown
  next to our stored title/url.

### Publisher rejection handling (worker + adapter)
- `PublishResult` gains `upload_status: str | None`, `rejection_reason: str | None`
  (from the insert response's `status` part).
- Publishing worker: if `upload_status == 'rejected'` (or a rejectionReason is
  present) → record compliance `publish.rejected` with the reason, ACK the task
  (no retry — a copyright rejection must not re-upload), and do NOT `mark_published`
  (no valid video). Success path unchanged.

### YouTube stats reader
`YouTubePublisher.video_stats(ids) -> dict[id, {views, likes, comments, status}]`
via `videos.list`. 403-insufficient-scope is caught and surfaced as a re-auth hint.

### Config `TelegramSettings` (`VPIPE_TELEGRAM__*`)
`enabled: bool = False`, `token: str | None`, `chat_id: str | None`,
`poll_s: float = 5.0`. OFF by default; `run-all` starts the bot only when enabled.

### CLI + composition
`vpipe run-bot`; `run-all` appends the bot loop when `settings.telegram.enabled`.

## Tests
- Unit: message formatters (published/quota/dlq/rejected) — pure text.
- Unit: FakeNotifier collects; TelegramNotifier builds the right sendMessage
  payload (monkeypatched httpx, no network).
- Unit: publisher maps a rejected insert-response → PublishResult with reason;
  worker on rejection records compliance + no mark_published + acks.
- Integration: MonitorBot push tick over a seeded trail (publication + DEAD task
  + deferred task + compliance rejected) → 4 sends, ledger deduped on a second
  tick (0 new sends); getUpdates parsing for /summary via a fake transport.
- Migration drift-guard extended for `notifications`.

## Real-run verification (gated on user)
User provides `VPIPE_TELEGRAM__TOKEN` + `CHAT_ID` and re-runs `vpipe youtube-auth`
(expanded scope). Then: publish → observe the push; press the stats button →
live metrics. Real uploads/quota stay behind the existing gates.

## Rollback
`enabled=False` (default) → no bot, no notifier calls. The publisher rejection
branch and expanded scope are additive; success path byte-identical to inc 11.
