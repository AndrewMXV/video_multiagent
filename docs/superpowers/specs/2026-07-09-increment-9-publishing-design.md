# Increment 9 — Publishing (YouTube): APPROVED → PUBLISHED

- **Status:** Approved design (user Qs answered), pending build
- **Builds on:** increments 0–8. 423 tests passing. Real OAuth client secret provisioned at `.secrets/client_secret.json` (gitignored; Desktop-app type, localhost redirect).
- **Scope:** APPROVED clips get uploaded to the user's YouTube channel as private Shorts with SEO metadata + custom thumbnail, triggered by an operator command (`vpipe publish --limit N`) that respects the daily API quota. The foundation's `publications` stub table comes alive. Real uploads via YouTube Data API v3; the fake publisher keeps CI/e2e offline.
- **Out of scope:** scheduling/cadence + per-channel targeting (channels increment); other platforms (TikTok/Reels — same port later); analytics ingestion (inc 10).

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | Privacy | **private** (config `publisher.privacy_status`; switch to public/unlisted later by env). |
| 2 | Trigger | **`vpipe publish --limit N` command** (default limit 3): picks top-N APPROVED-without-publication by `viral_score` desc, enqueues one `publishing` task per clip (idempotency_key=`publish:{clip_id}` — re-running the command never duplicates). Quota stays under operator control (~6 uploads/day at default quota). Auto-stage + scheduling come with channels. Pipeline DAG unchanged (workflow still completes at QA). |
| 3 | Payload | **Video + metadata + custom thumbnail**: `branded.mp4` upload (resumable), snippet from `seo_title`/`seo_description`/`hashtags`+`language`, then `thumbnails.set` with `thumb.jpg`. Unverified accounts can't set custom thumbnails → that call failing with the known "account not verified" error is a WARNING, not a failure (Shorts covers are secondary anyway). |
| 4 | Quota semantics | `quotaExceeded` is TERMINAL for the day (DLQ with a clear message; replay tomorrow) — retrying hourly would burn nothing but time. Transient 5xx/network → `RetryableError`. Auth errors (invalid_grant etc.) → terminal with a "re-run vpipe youtube-auth" hint. |
| 5 | Persistence | `Clip.mark_published(video_id, url)` guard-first from APPROVED (PUBLISHED enum already exists); `ClipPublished{clip_id, movie_id, video_id, url}`. The **`publications` stub comes ALIVE**: one row per upload (`platform="youtube"`, `external_id`, `status="published"`, `published_at`) via insert-only `PublicationsRepo` in the worker UoW. Compliance event `publish.succeeded` completes the audit trail. |
| 6 | Stub drift (preempted) | The compliance lesson applied at DESIGN time: `PublicationORM` already drifts from migration 0001 (`platform_video_id` vs `external_id`, an extra `meta` column, NOT-NULL `channel_id`/`clip_id` vs nullable). ORM is aligned to the MIGRATION TRUTH (no live-DB migration needed); `publications` graduates into the drift-guard CORE column comparison; a production-path insert test (alembic-migrated schema) pins it. |
| 7 | OAuth | New CLI `vpipe youtube-auth`: InstalledAppFlow (loopback, localhost) over `.secrets/client_secret.json`, scope `youtube.upload` only (least privilege), token cached at `.secrets/youtube_token.json` (gitignored), auto-refresh on use. Optional deps extra `[youtube]` (google-api-python-client + google-auth-oauthlib), lazy-imported like whisper. |

## 2. Port — `core/ports/publisher.py` (new, 7th provider kind)

```python
@dataclass(frozen=True, slots=True)
class PublishResult:
    video_id: str
    url: str

class Publisher(ABC):
    @abstractmethod
    async def upload_video(self, video: Path, *, title: str, description: str,
                           tags: list[str], privacy: str, language: str) -> PublishResult: ...
    @abstractmethod
    async def set_thumbnail(self, video_id: str, thumbnail: Path) -> bool:
        """True = set; False = platform refused benignly (unverified account)."""
```

- **Fake** (`publisher_fake.py`): deterministic 11-char video_id from sha1(title+video-bytes-len), url `https://youtu.be/{id}`; records calls for e2e; `set_thumbnail` returns the configured bool.
- **YouTube** (`publisher_youtube.py`): googleapiclient (sync) wrapped in `asyncio.to_thread`; resumable `MediaFileUpload`; snippet: title (<=100 chars hard-cut), description = seo_description + "\n\n" + hashtags line, tags = hashtags without '#', `defaultLanguage`; `status.privacyStatus` from config, `selfDeclaredMadeForKids=False`. Error mapping per decision #4. Config: `client_secret_path`, `token_path`, `privacy_status`.
- `ProviderKind.PUBLISHER`; registry factories fake+youtube; container default from `PublisherSettings{provider: fake|youtube, ...}` (fake everywhere by default; youtube selected in `.env.realrun`).

## 3. Worker `Publishing` (10th), `task_type="publishing"`

Guard order: reload → idempotent (`PUBLISHED` → no-op BEFORE any resolve) → precondition `APPROVED` + `branded_key` + metadata present → resolve STORAGE + PUBLISHER → temp: download branded + thumb → `upload_video` → `set_thumbnail` (False → `publish.thumbnail_skipped` warning log) → `mark_published(video_id, url)` → publications row + compliance `publish.succeeded` → events. Heartbeat covers the (potentially minutes-long) resumable upload; `handle_timeout` bounds it.

## 4. CLI

- `vpipe publish --limit N [--tenant T]`: SELECT clips WHERE status=APPROVED ORDER BY viral_score DESC LIMIT N → enqueue `publishing` tasks (dedup via idempotency key) → print the picked list (title + score). Requires the stack (run-all) to be up for actual processing — the command only enqueues.
- `vpipe youtube-auth`: consent flow → token file; prints the channel it authorized.

## 5. Tests

Unit: port fakes; domain `mark_published` guard-first + event; worker (upload args carry the exact metadata; idempotency-no-resolve; thumb-refused → published anyway + warning; quota error → DLQ propagation; missing metadata → terminal). Integration: publications alive against a MIGRATED db (production-path, the compliance lesson); drift-guard graduation; registry/factories; CLI enqueue (limit, ordering, idempotent re-run). E2E: publish 2 approved clips through the fake (PUBLISHED status, publications rows, compliance events, idempotent second run). Real: manual gated run (spends quota) — NOT in CI.

## 6. Risks

1. **Quota (1600 units/upload, 10k/day)** — operator-triggered with limit; quotaExceeded → clear DLQ message.
2. **OAuth token lifecycle** — testing-mode tokens expire in 7 days: documented; auth errors carry the re-auth hint.
3. **Thumbnail verification wall** — treated as benign refusal (decision #3).
4. **Upload duration** — resumable + heartbeat + handle_timeout; ~10-50MB Shorts upload is seconds-to-minutes on home bandwidth.
