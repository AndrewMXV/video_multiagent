# Increment 13 — multi-platform uploaders (per-platform schedules)

**Goal (user):** different uploaders for several platforms; the scheduler has
its own schedule per platform. Decisions (2026-07-10): build the architecture
+ a fake stub second platform now (real TikTok/Reels adapters land in the ready
seam when their API creds exist); fully independent per-platform schedule; every
APPROVED clip fans out to every enabled platform (one 9:16 render for all).

## Empirical pre-check
- `publications` has NO unique constraint on `clip_id` (only a nullable index)
  — two rows for the same clip on different platforms already work; **no
  migration needed**. Per-platform state lives in `publications(clip_id,
  platform)`, decoupling it from the single `clip.status`.
- Everything else here is deterministic fan-out logic (no live external system)
  — covered by unit/integration tests, not a live probe.

## Design

### Config — platforms list
`PlatformSettings(name, provider, enabled, daily_cap, window_start_hour,
window_end_hour, timezone, interval_min)`. `Settings.platforms: list[...]`.
`resolve_platforms(settings)`: if `platforms` is set use it; else synthesize a
single `youtube` platform from the existing `settings.publisher`/`scheduler`
(back-compat — inc 11/12 behavior byte-identical when `platforms` is unset).
YAML-driven (a list of objects); scalars still overridable via env.

### Publisher registry (composition, not the resolver)
`build_publishers(settings) -> dict[str, Publisher]` — platform name → adapter
instance (each platform's `provider`+config). Bypasses the per-kind resolver
cache, which keys one config per provider name and can't hold two platforms on
the same provider. The publishing worker is constructed with this map.

### Per-platform state & idempotency (the core change)
- Task carries `payload["platform"]`; idempotency key
  `publish:{platform}:{clip_id}` (was `publish:{clip_id}`) — a clip publishes
  to each platform independently, one paid attempt each.
- Publishing worker idempotency gates on `publications.exists(clip, platform)`,
  NOT `clip.status` (which is now "published to ≥1 platform").
- Precondition relaxed: proceed when clip is APPROVED **or** PUBLISHED (with
  branded_key + seo_title) — a clip already on YouTube is still eligible for
  the next platform.
- On success: `publications.record(clip, platform, external_id)`; call
  `clip.mark_published(...)` only on the FIRST platform (when status is still
  APPROVED) — the domain guard is unchanged, just gated by status. Rejection
  path unchanged (records `publish.rejected` per platform, no publish).

### Scheduler — one instance per enabled platform
Each platform gets its own `PublishScheduler` with a platform-scoped config and
all queries filtered to that platform:
- budget → `publications` for THIS platform since its local reset;
- pace / quota-block / in-flight → publish tasks whose `idempotency_key` has the
  `publish:{platform}:` prefix (SQL prefix filter — platform is encoded in the
  key, avoiding JSON-payload filtering);
- eligible → oldest clip that is APPROVED-or-PUBLISHED, branded+seo, with NO
  `publications` row for this platform and no in-flight task for it (FIFO).
`run-all`/`run-scheduler` build one scheduler per enabled platform.

### CLI
`vpipe publish --platform NAME` (default: all enabled) enqueues per platform
with the platform-scoped key. `run-scheduler`/`run-all` fan schedulers over
enabled platforms.

### Monitor bot
Publication/quota queries drop the hard `platform=="youtube"` filter → report
across all platforms; messages name the platform (parsed from the publications
row / idempotency key).

### Second adapter (stub)
A `dryrun` publisher provider (logs + returns a deterministic fake video id, no
network) registered as a real provider name, so a second platform
(`name="preview", provider="dryrun"`) exercises the whole multi-platform path
locally with no external creds. Real TikTok/Reels adapters implement the same
`Publisher` port and drop into the registry + a `platforms` entry.

## Tests
- Unit: `resolve_platforms` (default youtube back-compat + explicit list);
  `build_publishers` maps names→adapters; dryrun publisher returns a stable id.
- Unit: publishing worker — per-platform idempotency (publications.exists),
  APPROVED-or-PUBLISHED precondition, first-platform mark_published vs
  subsequent record-only, platform in the key/payload/publications/compliance.
- Integration: scheduler fans one clip to two platforms on independent
  schedules; a clip already published to A is still enqueued for B; per-platform
  cap/pace/quota isolation (platform A capped doesn't block B).
- e2e: two enabled platforms (youtube-fake + dryrun) → one clip yields two
  publications rows with distinct platforms, zero DLQ.
- Drift-guard unchanged (no schema change).

## Real-run verification (gated)
With `platforms=[youtube, <a real one once creds exist>]`: confirm independent
pacing + one publications row per platform. Locally verifiable now with
youtube-fake + dryrun (no creds).

## Rollback
`platforms` unset → single synthesized youtube platform → inc-11/12 behavior
byte-identical. The key format change is contained to the scheduler+worker+CLI
that all move together; old `publish:{clip_id}` tasks don't exist in a fresh DB.
