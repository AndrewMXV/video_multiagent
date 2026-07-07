# Increment 6 — Branding (logo watermark) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Each task: write failing test → see it fail → minimal implementation → pass → commit; one task per fresh worker, review between tasks.

**Goal:** Every subtitled Short gets the tenant's logo watermarked top-right, semi-transparent. A new `Branding` worker consumes `clip.subtitled`, overlays the logo (or copies through unbranded when no logo is configured), stores `renders/{clip_id}.branded.mp4`, and the workflow completes at the new branding join — same `{"clip_ids": [...]}` result shape.

**Architecture:** Additive `overlay_logo` on `VideoProcessor` (fake + FFmpeg overlay filter); `BRANDED` status + `branded_*` columns (migration 0005); `Branding` worker that branches on `storage.exists("assets/logo.png")`; a THIRD chained `fan_out_from_join` stage — **pure YAML, zero `core/pipeline.py` changes** (inc-5's validator generalization + `_finish_join` chaining already permit it). Native-ad campaigns are OUT (need channel/campaign config that doesn't exist yet).

**Tech Stack:** Python 3.12+, FFmpeg overlay filter (an input file — no lavfi path-escaping concern), SQLAlchemy/Alembic, pytest; established fake/gated pattern.

## Global Constraints

Every task's requirements implicitly include this section.

- Suite green at every boundary except the ONE declared red window (opens T6, closes T7). Baseline: 333 passed, 9 skipped.
- Ports pure (`core/ports/*`: stdlib + pydantic + core only); core imports nothing outer; contexts independent; adapters named only by composition; import-linter 3 kept, ZERO ignores.
- Workers pure `(task, ctx) -> WorkerResult` + **idempotent** (`BRANDED` → empty result BEFORE any resolve); `RetryableError` → retry, terminal → immediate DLQ (one attempt); guard-first mutators; D2 (`movie_id` in every workflow event payload); tenant-scoped storage.
- CI default = fakes; real FFmpeg overlay test gated `VPIPE_FFMPEG=1` and **RUN here** (ffmpeg on PATH). No secret literals; subprocess = arg lists only, no shell.
- ruff clean per task; existing assertions never weakened (red-window updates only where declared).
- Commits: conventional, authored as the configured git user, **NO attribution trailers** (no `Co-Authored-By`, no "Generated with").
- Fixed `BrandProfile` baseline — no new Settings knobs.

**Pinned cross-task facts (use VERBATIM):**
- Fake render bytes (inc 4): `f"FAKE-RENDER-{start:.3f}-{end:.3f}".encode()`. Fake burn bytes (inc 5): `b"FAKE-SUB-" + sha1(ass_bytes).hexdigest()[:8] + b"-" + src_bytes[:16]`.
- **Fake overlay bytes (this increment):** `b"FAKE-BRAND-" + hashlib.sha1(logo_bytes).hexdigest()[:8].encode() + b"-" + src_bytes[:16]`.
- Fake STT segments `[0.0–2.0, 2.0–4.0]`: clip A `[0,16]` gets real captions (subtitled bytes = a burn), clip B `[30,48]` is copy-through (subtitled bytes = its render). Both are then BRANDED atop their `.sub.mp4`.
- Migration chain: latest is `0004` (`migrations/versions/0004_clip_subtitle_ref.py`, `revision = "0004"`) → new migration `revision = "0005"`, `down_revision = "0004"`.
- `ClipStatus` (domain.py:46) ends `SUBTITLED, PUBLISHED, FAILED` → insert `BRANDED` between `SUBTITLED` and `PUBLISHED`.
- `Clip` fields end `subtitled_bucket, subtitled_key` → add `branded_bucket, branded_key` after them.
- VIDEO port methods: `probe, extract_audio, render_clip, burn_subtitles` → add `overlay_logo`. `RenderProfile` dataclass sits at the top of `core/ports/video.py`.
- Storage port has `exists(ref: ObjectRef) -> bool` (local-FS `is_file()`, minio object-stat) — the missing-logo branch uses THIS, never `except`.
- e2e conftest helpers: `put_source_object(bucket, key, data)` seeds tenant-scoped; `get_object(bucket, key)`; `render_object_keys()` walks `<root>/media/t/<tenant>/renders/*.mp4` (includes `.sub.mp4`/`.branded.mp4` siblings — filter by suffix).
- Worker structure to MIRROR: `src/vpipe/workers/subtitle.py` (module `_download` helper, `_MEDIA_BUCKET = "media"`, `tempfile.TemporaryDirectory`, guard order, lazy VIDEO resolve, `ClipId(task.entity_id)`).

---

### Task 1: Inc-5 carry-over nits (test/doc hygiene from the inc-5 final review)

**Files:**
- Test: `tests/unit/test_subtitles.py` (extend — clip_start half-open lower-bound edge)
- Doc: `tests/e2e/conftest.py` (`render_object_keys` docstring)

**Interfaces:**
- Consumes: `build_ass` half-open selection (`seg.start < clip_end and seg.end > clip_start`, `subtitles.py:61`); `render_object_keys` in e2e conftest.
- Produces: the two GENUINELY-NEW nits from the inc-5 whole-branch review — (1) the untested half-open edge at `clip_start` (a segment ending exactly at `clip_start` is EXCLUDED); (2) tighten the `render_object_keys` docstring to note it returns `.mp4`, `.sub.mp4`, AND (as of this increment) `.branded.mp4` siblings and callers must filter by suffix.

**ALREADY-COVERED — do NOT re-add (verified at plan time, else you duplicate coverage):**
- The ass-basename guard is ALREADY tested by `tests/unit/test_video_ffmpeg.py::test_burn_subtitles_rejects_unsafe_ass_basename` (parametrized `['bad:name.ass', "bad'name.ass"]`, asserts `InvariantViolation` offline). Do NOT add another basename-guard test; note the skip in the commit/report.
- The half-open INCLUSION case (segment straddling `clip_start`, included+clamped) is ALREADY covered by `test_subtitles.py::test_selects_clamps_and_shifts_overlapping_segments` (its `_seg(0.0,2.0)` at `clip_start=1.0`). Do NOT add a companion inclusion test.

- [ ] **Step 1: Write the ONE new test** in `test_subtitles.py`: `test_segment_ending_exactly_at_clip_start_is_excluded` — `build_ass([seg(start=-2.0, end=1.0, "x")], clip_start=1.0, clip_end=5.0, style=SubtitleStyle())` yields ZERO `Dialogue:` lines (half-open lower bound: `seg.end (1.0) > clip_start (1.0)` is False → excluded → `build_ass` returns `""`). Assert the returned doc has no `Dialogue:` line (empty string).
- [ ] **Step 2: Run → it should PASS immediately (the predicate is already correct — this only adds the missing coverage). If it FAILS, STOP and report a real bug, do not bend the test.**
- [ ] **Step 3: Update the `render_object_keys` docstring** (doc-only) to name the three suffixes and the filter requirement.
- [ ] **Step 4: Full suite + ruff + lint-imports.** **Step 5: Commit** — `test: close inc-5 hygiene nits (half-open lower-bound edge, render-keys docstring)`

---

### Task 2: `BrandProfile` + `overlay_logo` on the VIDEO port (fake + FFmpeg, gated real overlay RUN, logo fixture)

**Files:**
- Modify: `src/vpipe/core/ports/video.py`, `src/vpipe/plugins/video_fake.py`, `src/vpipe/plugins/video_ffmpeg.py`
- Create: `tests/fixtures/logo.png` (small deterministic PNG, committed)
- Test: `tests/unit/test_media_fakes.py` (extend), `tests/integration/test_media_real.py` (extend, gated)

**Interfaces:**
- Consumes: existing `VideoProcessor`/`_run_subprocess`/`RenderProfile`; `tests/fixtures/sample.mp4`.
- Produces (verbatim for T5):
  - `core/ports/video.py`: `BrandProfile` frozen slots dataclass — `logo_key: str = "assets/logo.png"`, `logo_width_px: int = 130`, `margin_px: int = 48`, `opacity: float = 0.7`.
  - `VideoProcessor.overlay_logo(self, src: Path, dst: Path, *, logo: Path, profile: BrandProfile) -> None` (abstract).
  - Fake bytes: `b"FAKE-BRAND-" + hashlib.sha1(logo_bytes).hexdigest()[:8].encode() + b"-" + src_bytes[:16]`.

**Sequencing:** adding the abstractmethod makes BOTH adapters abstract — implement port + both adapters in this task before running anything that instantiates them.

- [ ] **Step 1: Create the logo fixture.** Generate a tiny valid PNG deterministically and commit it. Prefer a minimal hand-written PNG (a known-good 2×2 or 8×8 solid-color PNG byte string) OR generate via ffmpeg (`ffmpeg -f lavfi -i color=c=red:s=64x64 -frames:v 1 tests/fixtures/logo.png`) — but since ffmpeg is gated, prefer a committed byte literal so the fixture exists WITHOUT the gate. Write a tiny script/inline to emit a valid PNG (e.g. a 1×1 red PNG is ~68 bytes and universally decodable) to `tests/fixtures/logo.png`. Verify it's a valid PNG (`file` or PIL-free header check `\x89PNG`).
- [ ] **Step 2: Failing fake test** (extend `tests/unit/test_media_fakes.py`):

```python
async def test_fake_overlay_logo_derives_from_src_and_logo(tmp_path: Path) -> None:
    import hashlib
    from vpipe.core.ports.video import BrandProfile
    v = FakeVideoProcessor()
    src = tmp_path / "in.mp4"; src.write_bytes(b"SUBTITLED-CLIP-BYTES-0123456789")
    logo = tmp_path / "logo.png"; logo.write_bytes(b"\x89PNG-fake-logo-A")
    out = tmp_path / "out.mp4"
    await v.overlay_logo(src, out, logo=logo, profile=BrandProfile())
    expected = (
        b"FAKE-BRAND-"
        + hashlib.sha1(logo.read_bytes()).hexdigest()[:8].encode()
        + b"-" + src.read_bytes()[:16]
    )
    assert out.read_bytes() == expected
    # a different logo -> different bytes
    logo.write_bytes(b"\x89PNG-fake-logo-B")
    await v.overlay_logo(src, out, logo=logo, profile=BrandProfile())
    assert out.read_bytes() != expected


def test_brand_profile_defaults() -> None:
    from vpipe.core.ports.video import BrandProfile
    p = BrandProfile()
    assert (p.logo_key, p.logo_width_px, p.margin_px, p.opacity) == ("assets/logo.png", 130, 48, 0.7)
    with pytest.raises((AttributeError, TypeError)):
        p.opacity = 0.1  # type: ignore[misc]
```

- [ ] **Step 3: Run → FAIL.** Implement the port (`BrandProfile` beside `RenderProfile`; abstract `overlay_logo` with the spec docstring), the fake (exactly the pinned format, stdlib `hashlib`), and the FFmpeg adapter:

```python
_LOGO_OVERLAY = (
    "[1:v]scale={w}:-1,format=rgba,colorchannelmixer=aa={aa:.2f}[logo];"
    "[0:v][logo]overlay=W-w-{m}:{m}"
)

    async def overlay_logo(
        self, src: Path, dst: Path, *, logo: Path, profile: BrandProfile
    ) -> None:
        argv = [
            "ffmpeg", "-y", "-i", str(src), "-i", str(logo),
            "-filter_complex",
            _LOGO_OVERLAY.format(w=profile.logo_width_px, aa=profile.opacity, m=profile.margin_px),
            "-c:v", "libx264", "-crf", "23", "-preset", "veryfast",
            "-c:a", "copy", "-movflags", "+faststart", str(dst),
        ]
        code, _stdout, stderr = await _run_subprocess(argv, timeout_s=self._render_timeout_s)
        if code != 0:
            raise RuntimeError(
                f"ffmpeg exited {code} overlaying logo onto {src}: "
                f"{stderr.decode(errors='replace')}"
            )
```

(The logo is an INPUT file `-i str(logo)` — a plain argv item, NOT a filter-string path — so there is NO lavfi escaping concern, unlike `burn_subtitles`. `src`/`dst`/`logo` are absolute argv items passed verbatim by `create_subprocess_exec`.)

**Use `-c:a copy` UNCONDITIONALLY — do NOT add `has_audio` conditional logic.** This exact command (incl. `-c:a copy`) was empirically validated at plan time against: an audio-bearing input (exit 0, aac copied), a **video-only `-an` input** (exit 0 — `-c:a copy` is a silent no-op when no audio stream exists; it does NOT fail/DLQ), an odd-height `scale=130:-1` logo (exit 0, canvas stays even 1080×1920), a 1×1 logo, and RGBA/palette/grayscale PNGs (all exit 0 — `format=rgba` normalizes pixel format before `colorchannelmixer`). This mirrors the already-shipped inc-5 `burn_subtitles`, which also uses unconditional `-c:a copy`.

- [ ] **Step 4: Gated real test** (extend `tests/integration/test_media_real.py` under `ffmpeg_only`): render the sample span → overlay `tests/fixtures/logo.png` → ffprobe the output. Assert size > 0, duration ≈ span (within tolerance), and geometry 1080×1920 + h264 (reuse the inc-4/inc-5 ffprobe-streams helper VERBATIM).

```python
@ffmpeg_only
async def test_ffmpeg_overlay_logo_preserves_geometry(tmp_path) -> None:
    from vpipe.core.ports.video import BrandProfile, RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(_FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile())
    out = tmp_path / "b.mp4"
    await v.overlay_logo(rendered, out, logo=_FIX / "logo.png", profile=BrandProfile())
    assert out.stat().st_size > 0
    info = await v.probe(out)
    assert abs(info.duration - 1.5) < 0.35
    ...  # ffprobe-streams: width 1080, height 1920, codec h264
```

- [ ] **Step 5: RUN the gated tests** — `VPIPE_FFMPEG=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q` → the overlay test genuinely PASSES. Default run: skips.
- [ ] **Step 6: Full suite + ruff + lint-imports; report actual counts.** **Step 7: Commit** — `feat(video): overlay_logo on the VIDEO port (fake + ffmpeg overlay, gated) + logo fixture`

---

### Task 3: Clips domain — `BRANDED` + `mark_branded` + `ClipBranded`

**Files:**
- Modify: `src/vpipe/contexts/clips/domain.py`, `src/vpipe/contexts/clips/integration.py`
- Test: `tests/unit/test_clip_domain.py` (extend)

**Interfaces:**
- Consumes: existing `mark_subtitled`/`ClipSubtitled` pattern (mirror LINE-FOR-LINE); `ClipStatus`, `InvalidStateTransition`.
- Produces (verbatim for T4/T5):
  - `ClipStatus.BRANDED` between `SUBTITLED` and `PUBLISHED`.
  - `Clip.branded_bucket / branded_key: str | None = None` (after `subtitled_key`).
  - `Clip.mark_branded(*, bucket, key)` — guard-first (`InvariantViolation` on empty refs BEFORE anything; `InvalidStateTransition` unless `status is ClipStatus.SUBTITLED`); sets status/refs/`updated_at`; `_record(ClipBranded(...))`.
  - `ClipBranded` (event_type `"clip.branded"`, registered; mirror `ClipSubtitled`): `clip_id, movie_id, bucket, key` (movie_id REQUIRED — D2).

- [ ] **Step 1: Failing tests** (extend `tests/unit/test_clip_domain.py`, reusing helpers; build a SUBTITLED clip via `mark_rendered` → `mark_subtitled`):
  - `test_mark_branded_transitions_and_records_event` — from SUBTITLED → BRANDED + refs + exactly one `clip.branded` event with `movie_id`.
  - `test_mark_branded_requires_subtitled` — a RENDERED clip raises `InvalidStateTransition`; an already-BRANDED clip raises too.
  - `test_mark_branded_rejects_empty_ref_without_transitioning` — empty bucket → `InvariantViolation`, status/refs/events untouched.
- [ ] **Step 2: Run → FAIL. Step 3: Implement** (enum member + fields + mutator mirroring `mark_subtitled`; `ClipBranded` mirroring `ClipSubtitled`).
- [ ] **Step 4: Full suite (ORM untouched till T4 — verify mapper tolerance: `_to_domain` constructs `Clip(...)` without the new fields → default None). ruff + lint-imports.** **Step 5: Commit** — `feat(clips): mark_branded mutator + ClipBranded event`

---

### Task 4: ORM columns + migration `0005` + mapper threading

**Files:**
- Modify: `src/vpipe/contexts/clips/infrastructure.py`
- Create: `migrations/versions/0005_clip_branded_ref.py`
- Test: `tests/integration/test_clip_repository.py` (extend)

**Interfaces:**
- Consumes: migration `0004` (`revision = "0004"` — confirmed). Mirror `0004_clip_subtitle_ref.py` structure EXACTLY.
- Produces: `ClipORM.branded_bucket / branded_key: Mapped[str | None]` (String, nullable); mapper threads both ways (`_to_orm`, `_to_domain`, `update`); migration `0005` (`revision="0005"`, `down_revision="0004"`, `batch_alter_table("clips")` add both / drop both in reverse).

- [ ] **Step 1: Failing roundtrip test** (extend `test_clip_repository.py`): persist DISCOVERED → `mark_rendered` → `mark_subtitled` → `mark_branded` → `update` → fresh-session reload → BRANDED + all six ref columns survive.
- [ ] **Step 2: Run → FAIL (mapper drops fields; drift-guard also RED — expected inside this task).**
- [ ] **Step 3: Implement** ORM columns + mapper threading (mirror the subtitled-ref threading) + migration `0005`:

```python
"""increment 6: clip branded ref columns

Revision ID: 0005
Revises: 0004
"""
revision = "0005"
down_revision = "0004"
...
def upgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.add_column(sa.Column("branded_bucket", sa.String(), nullable=True))
        batch.add_column(sa.Column("branded_key", sa.String(), nullable=True))
def downgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.drop_column("branded_key")
        batch.drop_column("branded_bucket")
```

- [ ] **Step 4: Run** — roundtrip PASS, drift-guard GREEN, full suite green, ruff, lint-imports. **Step 5: Commit** — `feat(clips): branded ref columns + migration 0005`

---

### Task 5: `Branding` worker

**Files:**
- Create: `src/vpipe/workers/branding.py`
- Test: `tests/unit/test_branding_worker.py`

**Interfaces:**
- Consumes: T2 `overlay_logo`/`BrandProfile` + fake byte format; T3 `mark_branded`; the `_download`/`_MEDIA_BUCKET`/temp-dir pattern from `subtitle.py` (copy the helper, don't import across workers); `storage.exists(ObjectRef)`; `ClipId(task.entity_id)`.
- Produces: `Branding(Worker)`, `task_type = "branding"`, entity = clip. Flow per spec §4 VERBATIM:
  1. Reload clip; not-found → `InvariantViolation`. **Idempotent:** `status is BRANDED` → empty `WorkerResult()` BEFORE any resolve.
  2. Precondition: `status is SUBTITLED` and `subtitled_key` set, else `InvariantViolation`.
  3. Resolve STORAGE. Download the subtitled clip (`clip.subtitled_bucket or _MEDIA_BUCKET`, `subtitled_key`) to temp.
  4. `logo_ref = ObjectRef(bucket=_MEDIA_BUCKET, key=BrandProfile().logo_key)`; `if await storage.exists(logo_ref):` → `_download` logo to temp, resolve VIDEO, `overlay_logo(subtitled, out, logo=logo_path, profile=BrandProfile())`, `put` out at `renders/{clip.id}.branded.mp4` (content_type video/mp4). `else:` → `put` the subtitled bytes unchanged at the branded key (VIDEO NOT resolved), `ctx.logger.warning("branding.logo_absent", tenant_id=..., clip_id=...)`.
  5. `clip.mark_branded(bucket=_MEDIA_BUCKET, key=f"renders/{clip.id}.branded.mp4")`; `uow.clips.update`; return `WorkerResult(events=clip.pull_events())`.

  **The `exists()` probe is NOT wrapped in try/except** — a transient storage fault must propagate, not fall through to copy-through.

- [ ] **Step 1: Failing tests** — `tests/unit/test_branding_worker.py`, mirroring `test_subtitle_worker.py`'s harness (FakeUoW with clips, FakeResolver, a storage fake seeded with the subtitled object AND optionally the logo, spies). Tests:
  - `test_branding_overlays_and_marks_clip` — SUBTITLED clip; logo present in storage. Assert `.branded.mp4` object == `b"FAKE-BRAND-" + hashlib.sha1(logo_bytes).hexdigest()[:8].encode() + b"-" + subtitled_bytes[:16]` (computed independently with `.hexdigest()[:8].encode()` VERBATIM — proving the exact logo reached the port); clip BRANDED with matching branded_key; one `clip.branded` event with movie_id.
  - `test_branding_copy_through_when_no_logo` — logo ABSENT (`exists()` → False). Assert `.branded.mp4` bytes == the subtitled bytes; VIDEO NEVER resolved (`ProviderKind.VIDEO not in resolver.resolved`); clip BRANDED; warning logged.
  - `test_branding_idempotent_when_already_branded` — BRANDED clip → empty `WorkerResult`; `resolver.resolved == []`.
  - `test_branding_requires_subtitled_clip` — RENDERED clip → `InvariantViolation`.
  - `test_branding_transient_storage_error_propagates` — the fake storage's `exists()` raises `RetryableError` (transient) → the worker PROPAGATES it (pytest.raises RetryableError); NOTHING put at the branded key, clip stays SUBTITLED. **This is the money test for decision #3.**
  - `test_branding_propagates_retryable_from_overlay` — logo present, `overlay_logo` raises `RetryableError` → propagates; nothing put.

  (The fake storage double must implement `exists()`; give it a switch to return True/False and one to raise.)

- [ ] **Step 2: Run → FAIL. Step 3: Implement `workers/branding.py`** per the Produces contract (complete file mirroring `subtitle.py`: STORAGE resolved always, VIDEO only on the overlay path). **Step 4: PASS; full suite green (worker inert until T6); ruff/lint-imports.** **Step 5: Commit** — `feat(workers): Branding — logo watermark overlay onto subtitled clips`

---

### Task 6: Wiring — pipeline stage + registration — **[RED WINDOW OPENS]**

**Files:**
- Modify: `config/pipelines/clip_pipeline.yaml`, `src/vpipe/composition/workers.py`
- Test: `tests/integration/test_container_media.py`, `tests/integration/test_container_local.py`

- [ ] Append the stage (`name: branding, worker: branding, on_event: clip.branded, fan_out: false, fan_out_from_join: true, entity_type: clip`); register `Branding()`; update integration tests: 7-worker stage order `[..., "subtitle", "branding"]`, branding-stage fields (`on_event == "clip.branded"`, `fan_out_from_join is True`, `entity_type == "clip"`), registry has `"branding"`, subscriptions 7 → 8.
- [ ] **VERIFY `core/pipeline.py` is UNCHANGED by this increment** — `git diff <increment-base> -- src/vpipe/core/pipeline.py` must be empty. This is a DoD claim; if the stage fails to validate/route without a pipeline.py edit, STOP and report BLOCKED (the inc-5 chain-ready claim would be falsified).

**DECLARED RED WINDOW (report the exact set; T7 owns fixes):** expected — `tests/e2e/test_slice.py` (clips end BRANDED; task counts), `tests/e2e/test_crash_injection.py` (counts/status). Possibly `test_subtitle_isolation.py` / `test_render_isolation.py` if they assert a terminal status that is now non-terminal — CHECK: those isolation tests deliberately DEAD an upstream task so the downstream join never fires, so the sibling clip's terminal status stays SUBTITLED/RENDERED respectively; branding never runs in those scenarios → they should stay GREEN. Verify and report. NOTHING outside e2e may break. Gate on own tests + ruff + lint-imports.

- [ ] **Commit** — `feat(composition): branding stage in clip_pipeline + Branding registration`

---

### Task 7: E2E — branding proven end-to-end — **[RED WINDOW CLOSES]**

**Files:**
- Modify: `tests/e2e/test_slice.py`, `tests/e2e/test_crash_injection.py`, `tests/e2e/conftest.py` (helpers as needed)
- Create: `tests/e2e/test_branding_isolation.py`, and a no-logo variant (either a new test file `tests/e2e/test_branding_no_logo.py` or a case in `test_slice.py`)

**Interfaces:**
- Consumes: the full wired system; `FakeVideoProcessor.overlay_logo` content-derived bytes; e2e conftest `put_source_object`/`get_object`/`render_object_keys`.
- Produces: suite FULLY GREEN with branding proven both ways.

- [ ] **Step 1: `test_slice` (branded path):** seed a logo via `put_source_object("media", "assets/logo.png", <png bytes>)` BEFORE pump. Update lifecycle assert (SUBTITLED→BRANDED); `result["clip_ids"]` unchanged (×2); NEW asserts — for each clip a `renders/{id}.branded.mp4` object whose bytes == `b"FAKE-BRAND-" + hashlib.sha1(logo_bytes).hexdigest()[:8].encode() + b"-" + <that clip's .sub.mp4 bytes>[:16]` (compute independently — read the clip's ACTUAL `.sub.mp4` bytes via `get_object` and derive with `.hexdigest()[:8].encode()` VERBATIM; note clip A's `.sub.mp4` is a FAKE-SUB burn and clip B's is a FAKE-RENDER copy-through, so derive from each clip's real `.sub.mp4`, not a re-derivation); clean `.mp4` AND `.sub.mp4` objects STILL present; task-SUCCEEDED counts include 2 `branding` tasks. Nothing removed.
- [ ] **Step 2: No-logo variant:** a test that does NOT seed the logo → clips still BRANDED; each `.branded.mp4` bytes == that clip's `.sub.mp4` bytes exactly (copy-through); VIDEO-less branding still completes the workflow. (If `test_slice` seeds the logo, this MUST be a separate test/fixture that omits it.)
- [ ] **Step 3: `test_crash_injection`:** update status assert; extend — exactly one `.branded.mp4` per clip (no dup overlay on redelivery — split `render_object_keys` by suffix); COMPLETED.
- [ ] **Step 4: NEW `test_branding_isolation.py`:** this is a PER-BRANCH isolation case (the DEAD task is one fan-out branch, its sibling proceeds) — mirror **`test_render_isolation.py`**, NOT `test_subtitle_isolation.py`. With the logo seeded, BOTH clips take the overlay path and BOTH invoke `overlay_logo`, so the patched function MUST delegate to the real overlay for clip B (any `raise AssertionError` fallback would wrongly DLQ clip B's legitimate branding). Injection:

```python
original = FakeVideoProcessor.overlay_logo
async def flaky_overlay(self, src, dst, *, logo, profile):
    # Clip A is the only BURN-path clip, so its .sub.mp4 (this worker's src) starts
    # with b"FAKE-SUB-"; clip B's copy-through .sub.mp4 is b"FAKE-RENDER-30.000-48.000".
    # This is the robust discriminator — do NOT key on b"0.000-16.000": the burn fake
    # keeps only src_bytes[:16] == b"FAKE-RENDER-0.00", so that substring never matches.
    if b"FAKE-SUB-" in src.read_bytes():
        raise RuntimeError("injected terminal overlay failure for clip A")
    await original(self, src, dst, logo=logo, profile=profile)  # clip B brands correctly
```

Pump → clip A stays `SUBTITLED` (no `.branded.mp4` for A; its `.sub.mp4` intact); clip B `BRANDED` with its `.branded.mp4` object present; exactly one `branding` task DEAD (`attempt == 0`); workflow RUNNING (A's branding branch never completes the join). (Confirm the actual monkeypatch target/signature against `test_render_isolation.py` — patch the fake class method or the resolved instance as that test does.)
- [ ] **Step 5:** Verify `test_subtitle_isolation.py`, `test_render_isolation.py`, `test_zero_span_dlq.py`, `test_transcription_e2e.py` still green. FULL suite green (report exact counts); ruff; lint-imports.
- [ ] **Commit** — `test(e2e): branding end-to-end — overlay + copy-through, isolation, exactly-once`

---

### Task 8: Docs

**Files:** `README.md`

- [ ] Pipeline diagram gains `→ Branding ×N → clip.branded`; inc-6 paragraph (top-right semi-transparent watermark, fixed BrandProfile baseline, overlay via the same VIDEO port, `.branded.mp4` artifact, missing-logo copy-through via `storage.exists()`, per-channel brand profiles + native-ad campaigns deferred to the channels increment, spec link); worker list + `vpipe run-worker branding`; worker count 6 → 7 (find/update EVERY occurrence — a prior increment shipped a stale count); test counts → T7 actuals; failure-semantics note (DEAD-branding is a per-branch isolation like render, sibling clips still brand; the logo-asset provisioning note — production uploads `assets/logo.png`, a dedicated `upload-asset` CLI ships with channels). Verify every claim against source; README-drift guard (`tests/integration/test_readme_commands.py`) green.
- [ ] **Commit** — `docs: increment 6 — branding pipeline, worker, logo provisioning note`

---

## Definition of done (mirrors spec §8)

- `BrandProfile` + `overlay_logo` (fake + ffmpeg overlay); committed logo fixture; gated ffprobe overlay test RUN and passing here.
- `BRANDED` status + `mark_branded` + `ClipBranded(movie_id)` + `branded_*` columns + migration 0005 + drift-guard green.
- `Branding` worker: idempotent, pure, missing-logo copy-through via `storage.exists()`, transient-storage-error PROPAGATION (money test), terminal/retryable semantics.
- Pipeline stage appended config-only — `core/pipeline.py` byte-unchanged (verified by diff); registry + subscriptions (8) updated.
- E2E: branded path (independently-derived bytes) + no-logo copy-through variant + crash-injection exactly-once + branding-DEAD per-branch isolation; subtitled + clean renders preserved.
- Inc-5 carry-over nits closed (T1). README updated incl. logo provisioning note. ruff clean; lint-imports 3 kept, zero ignores.
