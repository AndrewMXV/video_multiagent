# Increment 11 — autonomous publish scheduler

**Goal (user):** a scheduler that continuously paces uploads under the API
quota (~6/day), autonomously. It only cares whether a clip is already
uploaded + the schedule; on an API quota error it defers for N time.

**User decisions (2026-07-10 brainstorm):** even interval within a daily
window; FIFO — oldest approved first; quota-exhausted → wait for the real
YouTube reset (midnight America/Los_Angeles).

## Empirical pre-checks (done, no NIM / no upload)
1. **Eligibility is derivable & correct.** Against `local-cq.db`: the query
   "APPROVED clips with NO publishing task, ordered by `created_at` ASC"
   returns exactly the 3 un-published clips and excludes the 4 PUBLISHED
   (whose tasks are SUCCEEDED). So the scheduler needs NO state table — it
   reads eligibility, budget, pace and quota-block straight from
   clips/tasks/publications.
2. **`available_at` withholds a task from claim** (task-store claim query
   filters `available_at <= now`), so deferring a task = setting a future
   `available_at`. Confirmed by reading; the no-attempt-bump defer path is new
   code, tested in the build.
3. **Quota-reset time.** `zoneinfo("America/Los_Angeles")` is available; next
   PT midnight computes to 07:00 UTC in summer (PDT). Pure, unit-testable.

## Design

### Stateless scheduler (control-plane loop, like OutboxRelay)
`PublishScheduler.run_forever(poll)` — NOT a task worker. Each tick opens a
UoW and evaluates gates in order; the FIRST that fails ends the tick (sleep
`poll`, re-evaluate). No persisted scheduler state — everything is derived:

1. **Window** — now (in `tz`) within `[window_start, window_end)`? Else skip.
2. **Quota-block** — any `publishing` task PENDING with `available_at > now`
   (i.e. deferred by a quota hit)? Then we are quota-blocked until then; skip.
3. **Budget** — `count(clips PUBLISHED with published-time ≥ last PT reset)`
   ≥ `daily_cap`? Then the day's quota is spent; skip.
4. **Pace** — `now − max(publishing task created_at)` < `interval`? Skip.
   `interval = (window_end − window_start) / daily_cap` (even spread), or an
   explicit `interval_min` override.
5. **Eligible clip** — oldest APPROVED clip (FIFO `created_at` ASC) with NO
   publishing task (any status). None → skip. Else enqueue `publish:{clip_id}`
   (the existing idempotent key) and end the tick.

Budget on PUBLISHED clips (successful uploads), not tasks: a failed/deferred
task never counts against the day. Pace on the latest task keeps spacing even
across restarts. All idempotent & restart-safe by construction.

### Quota-defer primitive (the crux — reused-safe, general)
The idempotency key `publish:{clip_id}` matches ANY existing task regardless
of status (verified), so a quota failure must NOT dead-letter the task (that
burns the key and strands the clip) and must NOT re-enqueue. And `nack`
bumps `attempt`, so it can't defer for hours without exhausting `max_retries`.
So add a clean, general primitive:

- `TaskQueue.defer(task_id, lease_token, *, until, reason)` — set PENDING,
  `available_at = until`, `attempt UNCHANGED`, record reason. (Same lease-fence
  as `nack`.)
- `core.errors.DeferTask(until: datetime, reason: str)` — a worker raises it to
  say "not now, come back at `until`". The runner catches it (beside
  `RetryableError`), rolls back, and calls `queue.defer(...)`. Attempt budget
  is untouched — deferral is not failure.

`publisher_youtube._map_error`: quota reasons now raise `DeferTask(
until=next_reset())` instead of the terminal `InvariantViolation`. The one
in-flight upload task parks until the real reset and then runs once — no
duplicate, no burned key, no lost clip. The scheduler's budget gate keeps us
under cap in normal operation, so this is the backstop for external quota
drift, and the scheduler's quota-block gate (deferred task in the future)
naturally pauses new enqueues until reset.

### Quota-reset util (`contexts/publishing/quota.py`, pure)
`next_quota_reset(now, tz="America/Los_Angeles") -> datetime` — next midnight
in `tz`, returned as tz-aware UTC. Used by both the defer target and the
budget window boundary (`last reset ≤ published_at`).

### Config (`SchedulerSettings`, `VPIPE_SCHEDULER__*`)
`enabled: bool = False` (opt-in — real uploads; run-all includes it only when
on), `daily_cap: int = 6`, `window_start_hour: int = 9`,
`window_end_hour: int = 23`, `timezone: str = "America/Los_Angeles"`,
`interval_min: int | None = None` (None → even spread), `poll_s: float = 60`.

### CLI + composition
- `vpipe run-scheduler` — build container, run `PublishScheduler.run_forever`.
- `run-all` includes the scheduler ONLY when `settings.scheduler.enabled`
  (default off keeps every existing run/ test byte-identical; publishing stays
  manual via `vpipe publish` until the user arms the scheduler).

### Migrations
None (stateless; no schema change).

## Tests
- Unit (pure gates): a `SchedulerDecision` function over injected
  (now, window, published_count, last_task_at, deferred_until, eligible) →
  enqueue-or-skip-with-reason; table-driven over every gate boundary.
- Unit: `next_quota_reset` (PDT/PST, exactly-midnight, DST edges).
- Unit: `queue.defer` no attempt bump + future `available_at` withholds claim
  (real SQLite store); `DeferTask` → runner → defer (no DLQ, attempt stable).
- Unit: publisher `_map_error` quota reason → `DeferTask`, not InvariantViolation.
- e2e: seed N APPROVED clips + a fake publisher; drive the scheduler loop
  a few ticks with a controllable clock; assert it enqueues FIFO, one per
  interval, stops at daily_cap, and resumes after a simulated reset; a
  quota-DeferTask parks the task and the scheduler pauses then resumes.

## Real-run verification
With `VPIPE_SCHEDULER__ENABLED=true` and a low `daily_cap`/short window on the
user's clips: confirm it paces uploads, respects the cap, and defers cleanly
on a simulated quota error — GATED on the user's go (real uploads + quota).

## Rollback
`enabled=False` (default) → scheduler never runs; `DeferTask`/`defer` are
additive and unused unless a quota error fires. Publishing path otherwise
byte-identical to increment 10.
