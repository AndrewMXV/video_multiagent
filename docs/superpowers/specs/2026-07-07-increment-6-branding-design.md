# Increment 6 — Branding (logo watermark)

- **Status:** Approved design, pending spec review
- **Builds on:** foundation (0+1), transcription (2), LLM discovery + heartbeat (3), video render (4), subtitles (5). 333 tests passing at start.
- **Scope:** every subtitled Short gets the tenant's logo watermarked top-right, semi-transparent. A new `Branding` worker consumes `clip.subtitled`, overlays the logo via the VIDEO port, and stores `renders/{clip_id}.branded.mp4` — the final artifact publishing (inc 9) will consume. The pipeline gains a THIRD chained fan-out-join stage — **pure YAML; zero `pipeline.py` changes** (the inc-5 validator generalization already permits chaining).
- **Out of scope:** native-ad CAMPAIGNS (sponsor profiles, scheduling, per-channel ad rules — genuinely need channel/campaign config objects that don't exist yet; an "ad" without campaign data is a hardcoded placeholder, so it waits for the channels increment); per-channel brand profiles (channels become real config later); animated/video overlays, lower-thirds, intro/outro bumpers (later); a dedicated asset-upload CLI (a one-line note for now; a real `upload-asset` command ships with channels).

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | Increment content | **Branding only** — logo watermark. Native-ad campaigns deferred to the channels increment (an ad without campaign data is a placeholder, not a feature). |
| 2 | Watermark look | **Top-right, semi-transparent**: logo scaled to ~12% of frame width (130px on 1080), top-right corner with margin, 70% opacity — the standard creator/broadcast watermark that never collides with the lower-third captions from inc 5. Fixed `BrandProfile` baseline (like `RenderProfile`/`SubtitleStyle`); per-channel brand profiles later. |
| 3 | Missing logo asset | **Copy-through unbranded** (mirrors inc 5's no-speech decision): a clip whose tenant has no logo at `assets/logo.png` passes through unchanged to the branded key and transitions to `BRANDED`. "No logo uploaded" is a config STATE, not an error; a structured warning is logged; the pipeline stays uniform (publishing always reads `branded_key`) and the join always completes. |
| 4 | Overlay ownership | The VIDEO port's `overlay_logo` is a mechanical overlay given a logo file + a `BrandProfile`; the WORKER owns the "is a logo configured?" decision (fetch-or-copy-through). No new pure domain module is needed (unlike subtitles' ASS generation — there is no text to compute; the profile is constants and the logo is an opaque asset). |
| 5 | Artifact + lifecycle | **New `BRANDED` status + separate object**: `renders/{clip_id}.branded.mp4` with `branded_bucket`/`branded_key` columns; the subtitled and clean renders are both kept (QA/debug/reuse). |
| 6 | Failure posture | Unchanged from inc 4/5: a DEAD branding task leaves the workflow RUNNING; the shared-join topology means a dead UPSTREAM (render/subtitle) starves all downstream branding — the same structural consequence documented in inc 5, now one stage deeper. Workflow-level policy remains the control-plane increment's job. |
| 7 | Result shape | Unchanged: the workflow completes at the branding join with `{"clip_ids": [...]}`. |

---

## 2. Port extension — `VideoProcessor.overlay_logo` (additive, 4th reuse of this port)

`core/ports/video.py` gains a `BrandProfile` frozen dataclass (mirrors `RenderProfile`'s style, sits beside it) and one abstract method:

```python
@dataclass(frozen=True, slots=True)
class BrandProfile:
    """Fixed Shorts watermark baseline. Becomes per-channel config in a later increment."""

    logo_key: str = "assets/logo.png"   # tenant-scoped storage key the WORKER reads
    logo_width_px: int = 130             # ~12% of a 1080-wide frame
    margin_px: int = 48
    opacity: float = 0.7                 # 0..1


class VideoProcessor(ABC):
    # probe / extract_audio / render_clip / burn_subtitles unchanged

    @abstractmethod
    async def overlay_logo(
        self, src: Path, dst: Path, *, logo: Path, profile: BrandProfile
    ) -> None:
        """Overlay ``logo`` top-right at ``profile`` opacity/size, writing ``dst``."""
```

Note: `logo_key` lives on `BrandProfile` for the worker's convenience, but `overlay_logo` itself takes a concrete `logo: Path` (the already-downloaded asset) — the port never touches storage, staying pure-mechanical like every other method. The width/margin/opacity are the only fields the FFmpeg filter consumes.

Adapters (same two files, additive):

- **`FakeVideoProcessor.overlay_logo`** — deterministic content-derived bytes, SAME pattern as the burn fake so tests can assert "branded with THIS logo": `b"FAKE-BRAND-" + hashlib.sha1(logo_bytes).hexdigest()[:8].encode() + b"-" + src_bytes[:16]`. Distinct prefix from `FAKE-RENDER`/`FAKE-SUB`.
- **`FfmpegVideoProcessor.overlay_logo`** — a second input + `filter_complex`:
  `[1:v]scale=130:-1,format=rgba,colorchannelmixer=aa=0.70[logo];[0:v][logo]overlay=W-w-48:48`
  with `-c:v libx264 -crf 23 -preset veryfast -c:a copy -movflags +faststart`. Arg-list only (no shell); the logo path is a plain argv item (an input file, NOT a filter-string path — no lavfi escaping concern, unlike the ASS filter). Values interpolated from `profile` (width, `aa=opacity`, `W-w-margin:margin`). Resilience via the existing `_run_subprocess` (timeout → `RetryableError`; nonzero exit → terminal).
- Gated real test (`VPIPE_FFMPEG=1`, runnable here): render the sample span (inc-4 path) → overlay a tiny committed PNG fixture → ffprobe the output: valid h264, 1080×1920 preserved, duration ≈ unchanged, size > 0. Requires a committed `tests/fixtures/logo.png` (small solid-color PNG; generate deterministically in the task and commit it).

---

## 3. Domain + persistence (clips context)

- **`ClipStatus.BRANDED`** added between `SUBTITLED` and `PUBLISHED`; forward-only edge `SUBTITLED → BRANDED` (`mark_branded` raises `InvalidStateTransition` from any other status).
- **`Clip` gains `branded_bucket: str | None = None` / `branded_key: str | None = None`.**
- **`Clip.mark_branded(*, bucket, key)`** — guard-first (non-empty refs validated BEFORE transition; rejection leaves the aggregate untouched), transitions, sets refs, records **`ClipBranded`**. Line-for-line mirror of `mark_subtitled`.
- **`ClipBranded`** (event_type `clip.branded`, registered): `clip_id, movie_id, bucket, key` — `movie_id` required (D2 routing).
- **Migration `0005`**: add the two nullable String columns to `clips` (`batch_alter_table`; `down_revision` = the ACTUAL `0004` revision id — read the file). Drift-guard auto-covers via the `clips` column-set comparison.

---

## 4. `Branding` worker (7th worker)

`workers/branding.py`, `task_type="branding"`, entity = clip. Pure; heartbeat/timeout covered by the runner as always. Mirrors `subtitle.py`'s structure closely.

1. Reload clip; not-found → `InvariantViolation`. **Idempotent:** `status is BRANDED` → empty `WorkerResult()` BEFORE any resolve.
2. Precondition: clip must be `SUBTITLED` with a `subtitled_key` (else `InvariantViolation` — terminal; a branding task for an unsubtitled clip is a routing bug).
3. Resolve STORAGE. Download the subtitled clip (`clip.subtitled_bucket`/`subtitled_key`) to temp.
4. **Logo probe (decision #3):** build the logo ref (`ObjectRef(bucket="media", key=BrandProfile().logo_key)` — tenant scoping is applied by the resolver's storage wrapper, same as every other key) and check `await storage.exists(logo_ref)`.
   - **Logo present (`exists()` → True):** `_download` it to a temp file; resolve VIDEO; `overlay_logo(subtitled, out, logo=logo_path, profile=BrandProfile())`; put `out` at `renders/{clip_id}.branded.mp4` (`content_type="video/mp4"`).
   - **Logo absent (`exists()` → False):** put the subtitled bytes unchanged at the branded key (no VIDEO provider call; VIDEO NOT resolved on this path); log a structured `branding.logo_absent` warning (tenant_id, clip_id).
5. `clip.mark_branded(bucket="media", key=f"renders/{clip_id}.branded.mp4")`; `uow.clips.update`; return `WorkerResult(events=clip.pull_events())`.

**Missing-logo detection uses `storage.exists()`, not exception-catching.** The port already defines `exists(ref) -> bool` (implemented in both real adapters via `is_file()` / object-stat). This is precise by construction: a genuine absence returns `False` (→ copy-through), while a TRANSIENT storage fault raises out of `exists()` and propagates — a storage outage can never be silently mistaken for "no logo configured." No `except` around the probe, no new error type needed. (There is a benign TOCTOU gap between `exists()` and the later `get`: if the logo vanished in between, `get` raises and propagates — an acceptable terminal/retryable, not a wrong-output.) Resilience otherwise unchanged: `RetryableError` propagates, terminal errors propagate (immediate DLQ, one attempt). Per-test fakes must implement `exists()`.

---

## 5. Pipeline — pure YAML; NO reducer or validator change

Append one stage to `clip_pipeline.yaml`:

```yaml
  - name: branding
    worker: branding
    on_event: clip.branded
    fan_out: false
    fan_out_from_join: true
    entity_type: clip
```

The inc-5 validator already accepts a `fan_out_from_join` stage preceded by another id-collecting stage (`subtitle`), and `_finish_join` already chains to arbitrary depth (proven by inc-5's full-chain-drive test). So this increment touches `core/pipeline.py` ZERO times — the third chained fan-out-join is a config-only addition. The branding join completes with the unchanged `{"clip_ids": [...]}`.
- `build_worker_registry` gains `Branding()`; engine subscriptions 7 → 8 (`clip.branded` picked up from config automatically).
- Zero-span composition unchanged (empty discovery join completes before any downstream stage). DEAD-branding → workflow RUNNING (decision #6).

---

## 6. Config & composition

- No new provider kinds; `VIDEO` and `STORAGE` already wired.
- `BrandProfile` is constants (decision #2) — no new Settings knobs.
- Asset provisioning: production uploads the logo to tenant-scoped `assets/logo.png` (same storage the pipeline reads). For now this is a documented manual step (`vpipe ingest`-style upload, or MinIO/local-FS put); a dedicated `upload-asset` CLI ships with the channels increment. The e2e/conftest seeds `assets/logo.png` per tenant to exercise the branded path, and omits it in a variant to exercise copy-through.

---

## 7. Test strategy

- **Unit:** port/fake — `overlay_logo` fake derives distinct bytes from (logo, src); `BrandProfile` frozen baseline. Domain — `mark_branded` transition + guard-first + `ClipBranded` carries `movie_id`. Worker — branded path (the logo bytes demonstrably reach the port via the fake's content-derived bytes; object at `renders/{clip_id}.branded.mp4`), idempotency (no resolve on BRANDED), missing-logo copy-through (VIDEO NOT resolved; branded bytes == subtitled bytes; warning logged), precondition (unsubtitled clip terminal), `RetryableError` propagation, and — critically — a TRANSIENT storage error on the logo fetch PROPAGATES (does NOT fall through to copy-through).
- **Integration:** migration 0005 + drift-guard; container/registry (branding stage shape, worker registered, 8 subscriptions).
- **Declared red window (wiring task → e2e task):** `test_slice` lifecycle asserts (clips end BRANDED; task counts) — mirror inc 5's T7→T8. Report the exact red set.
- **E2E:** slice — with `assets/logo.png` seeded: clips `BRANDED`, `.branded.mp4` objects present with the fake's content-derived bytes, subtitled + clean renders STILL present, result shape unchanged, task counts include N branding tasks; NEW no-logo variant (omit the asset) — clips still `BRANDED`, `.branded.mp4` bytes == the subtitled bytes (copy-through); crash-injection extended (exactly one `.branded.mp4` per clip — no dup overlay on redelivery); branding-DEAD isolation variant (clip A's overlay raises terminal → clip A stays SUBTITLED, one DEAD branding task, workflow RUNNING); zero-span unaffected.
- **Gated real:** the FFmpeg overlay test (§2), run in this environment, with the committed `tests/fixtures/logo.png`.
- README: pipeline diagram, inc-6 paragraph, worker list (`vpipe run-worker branding`), worker count 6 → 7, test counts, branding failure-semantics + the logo-asset provisioning note.

---

## 8. Definition of done

- `BrandProfile` + `overlay_logo` on the VIDEO port; fake (content-derived bytes) + FFmpeg adapter; gated real overlay test RUN and passing here with a committed logo fixture.
- `BRANDED` status + `mark_branded` + `ClipBranded(movie_id)` + `branded_*` columns + migration 0005 + drift-guard.
- `Branding` worker: idempotent, pure, missing-logo copy-through via `storage.exists()`, transient-storage-error propagation (not swallowed), terminal/retryable semantics.
- Pipeline stage appended config-only — `core/pipeline.py` UNCHANGED (verified by diff); registry + subscriptions updated.
- E2E green incl. branded path, no-logo copy-through variant, crash-injection exactly-once, branding-DEAD isolation; subtitled + clean renders preserved alongside `.branded.mp4`.
- README updated (incl. logo provisioning note); ruff clean; lint-imports 3 kept, zero ignores.

---

## 9. Risks

1. **FFmpeg overlay filter correctness** (scale + rgba opacity + top-right position) — mitigated by the gated ffprobe-verified test run before merge with a real PNG fixture.
2. **Missing-logo detection precision (decision #3)** — the copy-through branch keys on `storage.exists()` (a definitive bool), never a broad `except`, so a transient storage outage raises rather than silently shipping unbranded clips. A dedicated unit test asserts a transient error on the probe PROPAGATES (does not fall through to copy-through). The port already provides `exists()` — no new error type needed (verified against the storage port + local-FS adapter at spec time).
3. **Logo asset provisioning is manual this increment** — documented; not a code risk, but a clearly-stated operational note so "branding does nothing" is understood as "no logo uploaded yet," not a bug.
4. **Shared-join depth (decision #6)** — a dead upstream now starves TWO downstream stages (subtitle + branding). Same structural posture as inc 5, one level deeper; the branding-DEAD isolation e2e pins the branding-level behavior, and the control-plane increment owns the partial-join progress policy. No new mechanism, just a deeper chain.
