# Increment 5 — Subtitles Burn-in Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Each task: write failing test → see it fail → minimal implementation → pass → commit; one task per fresh worker, review between tasks.

**Goal:** Every rendered Short gets bold phrase-timed captions burned in: a new `Subtitle` worker consumes `clip.rendered`, builds a styled ASS document from the movie transcript, burns it via the VIDEO port, stores `renders/{clip_id}.sub.mp4`, and the workflow completes at the new subtitle join — same `{"clip_ids": [...]}` result shape.

**Architecture:** Pure ASS generation in the clips context (`SubtitleStyle` + `build_ass` — styling is domain text, the port burn is mechanical); additive `burn_subtitles` on `VideoProcessor` (fake + FFmpeg `ass=` filter); `SUBTITLED` status + `subtitled_*` columns (migration 0004); a second chained `fan_out_from_join` stage — config-only except a one-line validator generalization (the reducer logic is already chain-ready, verified in inc 4's review).

**Tech Stack:** Python 3.12+, FFmpeg `ass` filter (DejaVu Sans verified present), SQLAlchemy/Alembic, pytest; established fake/gated pattern.

## Global Constraints

Every task's requirements implicitly include this section.

- Suite green at every boundary except the ONE declared red window (opens T7, closes T8). Baseline: 310 passed, 8 skipped.
- Ports pure; core imports nothing outer; contexts independent (`subtitles.py` consumes `TranscriptSegment` from `core/ports/stt` — core, NOT the movies context); adapters named only by composition; import-linter 3 kept, zero ignores.
- Workers pure + **idempotent** (`SUBTITLED` → empty result BEFORE any resolve); `RetryableError` → retry, terminal → immediate DLQ (one attempt); guard-first mutators; D2 (`movie_id` in every workflow event payload); tenant-scoped storage.
- CI default = fakes; real FFmpeg burn test gated `VPIPE_FFMPEG=1` and **RUN here** (ffmpeg on PATH). No secret literals; subprocess = arg lists only.
- ruff clean per task; existing assertions never weakened (red-window updates only where declared).
- Commits: conventional, authored as the configured git user, **NO attribution trailers**.
- Fixed `SubtitleStyle` baseline (spec §2) — no new Settings knobs.

**Pinned cross-task facts (use VERBATIM):**
- Fake render bytes (inc 4): `f"FAKE-RENDER-{start:.3f}-{end:.3f}".encode()`.
- **Fake burn bytes (this increment):** `b"FAKE-SUB-" + hashlib.sha1(ass_bytes).hexdigest()[:8].encode() + b"-" + src_bytes[:16]`.
- Fake STT transcript segments: `[0.0–2.0, 2.0–4.0]` → **clip A `[0,16]` overlaps (burn path); clip B `[30,48]` does NOT (copy-through path)** — the e2e exercises both.
- Migration chain: `0003` (`migrations/versions/0003_clip_render_ref.py`, `revision = "0003"`).
- Validator to generalize: `PipelineConfig._check_fan_out_from_join_adjacency` (`core/pipeline.py:56-64`).

---

### Task 1: Pure subtitle module — `SubtitleStyle` + `build_ass`

**Files:**
- Create: `src/vpipe/contexts/clips/subtitles.py`
- Test: `tests/unit/test_subtitles.py`

**Interfaces:**
- Consumes: `TranscriptSegment` from `vpipe.core.ports.stt` (fields `start: float, end: float, text: str`).
- Produces (verbatim for T6):
  - `SubtitleStyle` frozen slots dataclass: `font="DejaVu Sans"`, `font_size=64`, `primary_colour="&H00FFFFFF"`, `outline_colour="&H00000000"`, `outline=4.0`, `bold=True`, `alignment=2`, `margin_v=260`.
  - `build_ass(segments: Sequence[TranscriptSegment], *, clip_start: float, clip_end: float, style: SubtitleStyle) -> str` — semantics per spec §2: select segments overlapping `[clip_start, clip_end)` (half-open: `seg.start < clip_end and seg.end > clip_start`), clamp each to the window, shift to clip-relative, ASS `H:MM:SS.cc` timestamps, escape `{`, `}`, `\` and newlines→`\N`, emit `[Script Info]` (`PlayResX: 1080` / `PlayResY: 1920`), one `Shorts` style row built from `style` (Bold `-1`/`0`, `Alignment`, `MarginV`, `Outline`), `[Events]` Dialogue lines in start order. Zero overlapping segments → return `""`.

- [ ] **Step 1: Write the failing tests** — `tests/unit/test_subtitles.py` (complete file):

```python
"""Unit tests for the pure ASS subtitle builder."""
from __future__ import annotations

import pytest

from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
from vpipe.core.ports.stt import TranscriptSegment


def _seg(start: float, end: float, text: str) -> TranscriptSegment:
    return TranscriptSegment(start=start, end=end, text=text)


def test_style_is_frozen_baseline() -> None:
    s = SubtitleStyle()
    assert (s.font, s.font_size, s.bold, s.alignment, s.margin_v) == (
        "DejaVu Sans", 64, True, 2, 260,
    )
    with pytest.raises((AttributeError, TypeError)):
        s.font_size = 12  # type: ignore[misc]


def test_selects_clamps_and_shifts_overlapping_segments() -> None:
    segments = [
        _seg(0.0, 2.0, "before and into"),   # straddles clip start
        _seg(2.0, 4.0, "fully inside"),
        _seg(9.5, 12.0, "straddles the end"),
        _seg(16.0, 18.0, "starts exactly at clip_end -> excluded"),  # half-open
        _seg(20.0, 22.0, "fully after"),
    ]
    doc = build_ass(segments, clip_start=1.0, clip_end=16.0, style=SubtitleStyle())
    lines = [l for l in doc.splitlines() if l.startswith("Dialogue:")]
    assert len(lines) == 3
    # segment 1 clamped to window start, shifted by -1.0 -> 0:00:00.00 .. 0:00:01.00
    assert lines[0].startswith("Dialogue: 0,0:00:00.00,0:00:01.00,Shorts,")
    assert "before and into" in lines[0]
    # segment 2: 2.0..4.0 -> 1.0..3.0
    assert lines[1].startswith("Dialogue: 0,0:00:01.00,0:00:03.00,Shorts,")
    # segment 3 clamped to window end: 9.5..12.0 -> 8.5..11.0
    assert lines[2].startswith("Dialogue: 0,0:00:08.50,0:00:11.00,Shorts,")


def test_escapes_ass_special_text() -> None:
    doc = build_ass(
        [_seg(0.0, 1.0, "curly {tags} and \\ back\nslash")],
        clip_start=0.0, clip_end=5.0, style=SubtitleStyle(),
    )
    dialogue = next(l for l in doc.splitlines() if l.startswith("Dialogue:"))
    assert "{" not in dialogue.split(",", 9)[-1].replace("\\{", "")  # braces escaped
    assert "\\N" in dialogue                                          # newline -> \N


def test_header_carries_canvas_and_style() -> None:
    doc = build_ass([_seg(0.0, 1.0, "hi")], clip_start=0.0, clip_end=5.0, style=SubtitleStyle())
    assert "PlayResX: 1080" in doc and "PlayResY: 1920" in doc
    style_row = next(l for l in doc.splitlines() if l.startswith("Style: Shorts,"))
    assert "DejaVu Sans" in style_row and ",64," in style_row


def test_no_overlap_returns_empty_string() -> None:
    assert build_ass([_seg(0.0, 2.0, "x")], clip_start=30.0, clip_end=48.0, style=SubtitleStyle()) == ""


def test_dialogue_lines_sorted_by_start() -> None:
    doc = build_ass(
        [_seg(3.0, 4.0, "later"), _seg(0.5, 1.5, "earlier")],
        clip_start=0.0, clip_end=10.0, style=SubtitleStyle(),
    )
    lines = [l for l in doc.splitlines() if l.startswith("Dialogue:")]
    assert "earlier" in lines[0] and "later" in lines[1]
```

(If the exact escaping assertion needs adjusting to the implementation's escape scheme, keep the INTENT: `{`/`}` must not appear unescaped in dialogue text, newlines become `\N`, backslash is escaped. Do not weaken.)

- [ ] **Step 2: Run → FAIL** (module missing): `.venv/bin/python -m pytest tests/unit/test_subtitles.py -q`.

- [ ] **Step 3: Implement `src/vpipe/contexts/clips/subtitles.py`** (complete file):

```python
"""Pure ASS subtitle generation for clip captions.

Styling is DOMAIN logic: this module turns transcript segments into a complete,
styled ASS document; the VIDEO port's ``burn_subtitles`` just burns whatever it
is given. Pure — stdlib + core types only, no I/O, no providers, deterministic.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from vpipe.core.ports.stt import TranscriptSegment


@dataclass(frozen=True, slots=True)
class SubtitleStyle:
    """Fixed Shorts caption baseline. Becomes per-channel config in a later increment."""

    font: str = "DejaVu Sans"
    font_size: int = 64
    primary_colour: str = "&H00FFFFFF"
    outline_colour: str = "&H00000000"
    outline: float = 4.0
    bold: bool = True
    alignment: int = 2
    margin_v: int = 260


def _ass_time(seconds: float) -> str:
    """Format seconds as ASS ``H:MM:SS.cc`` (centiseconds)."""
    cs = round(seconds * 100)
    h, rem = divmod(cs, 360_000)
    m, rem = divmod(rem, 6_000)
    s, c = divmod(rem, 100)
    return f"{h}:{m:02d}:{s:02d}.{c:02d}"


def _escape(text: str) -> str:
    """Escape ASS-special characters in dialogue text."""
    return (
        text.replace("\\", "\\\\")
        .replace("{", "\\{")
        .replace("}", "\\}")
        .replace("\n", "\\N")
    )


def build_ass(
    segments: Sequence[TranscriptSegment],
    *,
    clip_start: float,
    clip_end: float,
    style: SubtitleStyle,
) -> str:
    """Return a complete ASS document for the phrases inside ``[clip_start, clip_end)``.

    Returns ``""`` when no segment overlaps the window (the worker's
    copy-through signal for speechless clips).
    """
    selected = sorted(
        (s for s in segments if s.start < clip_end and s.end > clip_start),
        key=lambda s: s.start,
    )
    if not selected:
        return ""
    bold = -1 if style.bold else 0
    header = (
        "[Script Info]\n"
        "ScriptType: v4.00+\n"
        "PlayResX: 1080\n"
        "PlayResY: 1920\n"
        "\n"
        "[V4+ Styles]\n"
        "Format: Name, Fontname, Fontsize, PrimaryColour, OutlineColour, "
        "Bold, Outline, Alignment, MarginV\n"
        f"Style: Shorts,{style.font},{style.font_size},{style.primary_colour},"
        f"{style.outline_colour},{bold},{style.outline},{style.alignment},{style.margin_v}\n"
        "\n"
        "[Events]\n"
        "Format: Layer, Start, End, Style, Text\n"
    )
    events = []
    for seg in selected:
        start = max(seg.start, clip_start) - clip_start
        end = min(seg.end, clip_end) - clip_start
        events.append(
            f"Dialogue: 0,{_ass_time(start)},{_ass_time(end)},Shorts,{_escape(seg.text)}"
        )
    return header + "\n".join(events) + "\n"
```

(Adjust the test's `Dialogue:` prefix expectations to this exact `Format:` line — the tests above already match `Dialogue: 0,<start>,<end>,Shorts,<text>`.)

- [ ] **Step 4: Run → PASS; full suite; ruff; lint-imports** (clips imports only core — contexts stay independent).

- [ ] **Step 5: Commit** — `feat(clips): pure ASS subtitle builder (SubtitleStyle + build_ass)`

---

### Task 2: `burn_subtitles` on the VIDEO port (fake + FFmpeg, gated real burn RUN)

**Files:**
- Modify: `src/vpipe/core/ports/video.py`, `src/vpipe/plugins/video_fake.py`, `src/vpipe/plugins/video_ffmpeg.py`
- Test: `tests/unit/test_media_fakes.py` (extend), `tests/integration/test_media_real.py` (extend, gated)

**Interfaces:**
- Consumes: existing `VideoProcessor`/`_run_subprocess`/`RenderProfile`; `tests/fixtures/sample.mp4`.
- Produces (verbatim for T6): abstract `async def burn_subtitles(self, src: Path, dst: Path, *, subtitles: Path) -> None`; fake bytes = `b"FAKE-SUB-" + hashlib.sha1(ass_bytes).hexdigest()[:8].encode() + b"-" + src_bytes[:16]`.

**Sequencing:** adding the abstractmethod makes BOTH adapters abstract — implement port + both adapters in this task before running anything that instantiates them.

- [ ] **Step 1: Failing fake test** (extend `tests/unit/test_media_fakes.py`):

```python
async def test_fake_burn_subtitles_derives_from_src_and_ass(tmp_path: Path) -> None:
    import hashlib
    v = FakeVideoProcessor()
    src = tmp_path / "in.mp4"; src.write_bytes(b"RENDERED-CLIP-BYTES-0123456789")
    ass = tmp_path / "c.ass";  ass.write_text("[Script Info]\nDialogue: hi")
    out = tmp_path / "out.mp4"
    await v.burn_subtitles(src, out, subtitles=ass)
    expected = (
        b"FAKE-SUB-"
        + hashlib.sha1(ass.read_bytes()).hexdigest()[:8].encode()
        + b"-" + src.read_bytes()[:16]
    )
    assert out.read_bytes() == expected
    # different ASS -> different bytes
    ass.write_text("[Script Info]\nDialogue: other")
    await v.burn_subtitles(src, out, subtitles=ass)
    assert out.read_bytes() != expected
```

- [ ] **Step 2: Run → FAIL.** Implement the abstract method on the port (docstring per spec §3), the fake exactly per the pinned format (stdlib `hashlib`), and the FFmpeg adapter:

```python
    async def burn_subtitles(self, src: Path, dst: Path, *, subtitles: Path) -> None:
        # The ass= filter parses lavfi syntax: quote the path (escape ' as '\'' ).
        ass_arg = "ass=" + _lavfi_quote(str(subtitles))
        argv = [
            "ffmpeg", "-y", "-i", str(src), "-vf", ass_arg,
            "-c:v", "libx264", "-crf", "23", "-preset", "veryfast",
            "-c:a", "copy", "-movflags", "+faststart", str(dst),
        ]
        await _run_subprocess(argv, timeout_s=self._render_timeout_s)
```

with a module-level `_lavfi_quote(path: str) -> str` returning `f"'{path.replace(chr(39), chr(92)+chr(39))}'"` (single-quote the filename for the filter parser; adapt the timeout attribute name to the module's real one — READ the file). No shell anywhere; failures map via the existing `_run_subprocess` (timeout → `RetryableError`, nonzero → terminal).

- [ ] **Step 3: Gated real test** (extend `tests/integration/test_media_real.py` under `ffmpeg_only`):

```python
@ffmpeg_only
async def test_ffmpeg_burn_subtitles_preserves_geometry(tmp_path) -> None:
    from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
    from vpipe.core.ports.stt import TranscriptSegment
    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(_FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile())
    ass = tmp_path / "c.ass"
    ass.write_text(build_ass(
        [TranscriptSegment(start=0.0, end=1.5, text="HELLO SHORTS")],
        clip_start=0.0, clip_end=1.5, style=SubtitleStyle(),
    ), encoding="utf-8")
    out = tmp_path / "s.mp4"
    await v.burn_subtitles(rendered, out, subtitles=ass)
    assert out.stat().st_size > 0
    info = await v.probe(out)
    assert abs(info.duration - 1.5) < 0.35  # duration preserved
    # geometry preserved (raw ffprobe, mirroring the inc-4 render test)
    ...  # same ffprobe-streams check as test_ffmpeg_render_clip_produces_916_h264: width 1080, height 1920, codec h264
```

(Reuse the inc-4 test's ffprobe-streams helper pattern verbatim for the width/height/codec assertions.)

- [ ] **Step 4: RUN the gated tests** — `VPIPE_FFMPEG=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q` → the burn test genuinely PASSES. Default run: skips.

- [ ] **Step 5: Full suite + ruff + lint-imports; report actual counts.**

- [ ] **Step 6: Commit** — `feat(video): burn_subtitles on the VIDEO port (fake + ffmpeg ass filter, gated)`

---

### Task 3: Clips domain — `SUBTITLED` + `mark_subtitled` + `ClipSubtitled`

**Files:**
- Modify: `src/vpipe/contexts/clips/domain.py`, `src/vpipe/contexts/clips/integration.py`
- Test: `tests/unit/test_clip_domain.py` (extend)

**Interfaces:**
- Consumes: existing `Clip`/`mark_rendered` pattern; `ClipStatus` (NOTE: `SUBTITLED` does NOT exist yet — add it between `RENDERED` and `PUBLISHED`).
- Produces (verbatim for T4/T6): `Clip.subtitled_bucket/subtitled_key: str | None = None`; `mark_subtitled(*, bucket, key)` — guard-first (`InvariantViolation` on empty refs BEFORE anything; `InvalidStateTransition` unless `status is ClipStatus.RENDERED`); sets status/refs/`updated_at`; records `ClipSubtitled`. `ClipSubtitled` (event_type `"clip.subtitled"`, `@register`): `clip_id, movie_id, bucket, key`.

- [ ] **Steps (mirror inc-4 T3 exactly):** failing tests — transition+event-with-movie_id (from a RENDERED clip built via the file's helpers + `mark_rendered`), requires-RENDERED (a DISCOVERED clip raises; an already-SUBTITLED clip raises), guard-first empty-bucket rejection leaves status/refs/events untouched → implement enum member + fields + mutator (mirror `mark_rendered` line-for-line) + event (mirror `ClipRendered`) → suite green (ORM untouched till T4 — verify mapper tolerance) → ruff/lint-imports → **Commit** `feat(clips): mark_subtitled mutator + ClipSubtitled event`.

---

### Task 4: ORM columns + migration `0004` + mapper threading

**Files:**
- Modify: `src/vpipe/contexts/clips/infrastructure.py`
- Create: `migrations/versions/0004_clip_subtitle_ref.py`
- Test: `tests/integration/test_clip_repository.py` (extend)

**Interfaces:**
- Consumes: migration `0003` (`revision = "0003"` — verify by reading the file).
- Produces: `ClipORM.subtitled_bucket/subtitled_key: Mapped[str | None]` (String, nullable); mapper threads both ways (`_to_orm`, `_to_domain`, `update`); migration `0004` (`down_revision = "0003"`, `batch_alter_table("clips")` add/drop both columns — mirror `0003_clip_render_ref.py` structure exactly).

- [ ] **Steps (mirror inc-4 T4 exactly):** failing roundtrip test (persist DISCOVERED → `mark_rendered` → `mark_subtitled` → `update` → fresh-session reload: SUBTITLED + all four ref columns survive) → drift-guard red inside the task → ORM + mapper + migration → all green → ruff/lint-imports → **Commit** `feat(clips): subtitle ref columns + migration 0004`.

---

### Task 5: Validator generalization — chained `fan_out_from_join`

**Files:**
- Modify: `src/vpipe/core/pipeline.py` (ONLY `_check_fan_out_from_join_adjacency`)
- Test: `tests/unit/test_pipeline_reducer.py` (extend; existing tests UNTOUCHED)

**Interfaces:**
- Consumes: the validator at `pipeline.py:56-64` (predecessor check is `self.stages[i - 1].join_count_from is None`).
- Produces: a valid predecessor is any id-COLLECTING stage:

```python
            prev = self.stages[i - 1] if i > 0 else None
            collects = prev is not None and (
                prev.join_count_from is not None or prev.fan_out_from_join
            )
            if stage.fan_out_from_join and not collects:
                raise InvariantViolation(...)
```

(Keep the error message's intent; reword to "not immediately preceded by an id-collecting stage (join_count_from or fan_out_from_join)".)

- [ ] **Step 1: Failing tests** — (a) a 4-stage config `analyze → discover(join_count_from) → render(fan_out_from_join) → subtitle(fan_out_from_join)` VALIDATES (currently raises — proves the gap); (b) `subtitle(fan_out_from_join)` directly after a plain linear stage still RAISES; (c) drive the REDUCER through the full chain: discovery join completes → render fan-out (2 tasks) → 2 `clip.rendered` → subtitle fan-out (2 tasks, worker `subtitle`, entity_type `clip`) → 2 `clip.subtitled` → `Complete({"clip_ids": [...]})` — proving `_finish_join` chaining with ZERO reducer-logic change.
- [ ] **Step 2-4:** implement the validator change ONLY → reducer file fully green (existing tests untouched) → full suite/ruff/lint-imports → **Commit** `feat(pipeline): allow chained fan_out_from_join stages (validator only)`.

---

### Task 6: `Subtitle` worker

**Files:**
- Create: `src/vpipe/workers/subtitle.py`
- Test: `tests/unit/test_subtitle_worker.py`

**Interfaces:**
- Consumes: T1 `build_ass`/`SubtitleStyle`; T2 `burn_subtitles` + fake byte format; T3 `mark_subtitled`; `Transcript` model (`core/ports/stt`); `uow.transcripts.get_for_movie`; `ObjectRef`; the `_download`/`_MEDIA_BUCKET` worker pattern (copy from `video_cutter.py`, don't import across workers); `ClipId(task.entity_id)` hex-string ctor.
- Produces: `Subtitle(Worker)`, `task_type = "subtitle"`, entity = clip. Flow per spec §5 (numbered 1–5) VERBATIM, including: idempotency before ANY resolve; RENDERED-with-render_key precondition (`InvariantViolation` otherwise); missing `TranscriptRecord` → `InvariantViolation`; **copy-through** when `build_ass(...) == ""` (put the downloaded rendered bytes unchanged at the `.sub.mp4` key — VIDEO provider NOT resolved/called on this path — resolve VIDEO lazily only when the ASS is non-empty); `content_type="video/mp4"`; `mark_subtitled(bucket="media", key=f"renders/{clip.id}.sub.mp4")`.

- [ ] **Step 1: Failing tests** — `tests/unit/test_subtitle_worker.py`, mirroring `test_video_cutter.py`'s harness (FakeUoW with clips+movies+transcripts, FakeResolver, storage fake seeded with BOTH the rendered object AND the transcript JSON object):

```python
async def test_subtitle_burns_and_marks_clip() -> None:
    # RENDERED clip [0,16]; transcript JSON with segments 0-2/2-4 seeded in storage.
    # Assert: .sub.mp4 object put with the fake burn bytes derived from (rendered bytes, generated ASS);
    # clip SUBTITLED with matching subtitled_key; exactly one clip.subtitled event carrying movie_id.

async def test_subtitle_copy_through_when_no_speech() -> None:
    # RENDERED clip [30,48] (no overlapping segments).
    # Assert: .sub.mp4 object bytes == the rendered object bytes (unchanged);
    # VIDEO provider NEVER resolved; clip SUBTITLED; event emitted.

async def test_subtitle_idempotent_when_already_subtitled() -> None:
    # SUBTITLED clip -> empty WorkerResult; NO provider resolved (resolver.resolved == []).

async def test_subtitle_requires_rendered_clip_and_transcript() -> None:
    # DISCOVERED clip -> InvariantViolation; RENDERED clip with no TranscriptRecord -> InvariantViolation.

async def test_subtitle_propagates_retryable_from_burn() -> None:
    # burn_subtitles raises RetryableError -> propagates; nothing put at the .sub.mp4 key.
```

(Write concretely against the harness; the burn-path test computes the expected fake bytes itself with `hashlib.sha1(ass_bytes)` where `ass_bytes = build_ass(...).encode()` — proving the EXACT ASS the worker generated reached the port.)

- [ ] **Step 2: Run → FAIL.** **Step 3: Implement `workers/subtitle.py`** per the Produces contract (complete file mirroring `video_cutter.py`'s structure; storage resolved always, VIDEO resolved only on the burn path). **Step 4: PASS; full suite green (worker inert until T7); ruff/lint-imports.** **Step 5: Commit** — `feat(workers): Subtitle — styled ASS burn onto rendered clips`

---

### Task 7: Wiring — pipeline stage + registration — **[RED WINDOW OPENS]**

**Files:**
- Modify: `config/pipelines/clip_pipeline.yaml`, `src/vpipe/composition/workers.py`
- Test: `tests/integration/test_container_media.py`, `tests/integration/test_container_local.py`

- [ ] Append the stage (`name: subtitle, worker: subtitle, on_event: clip.subtitled, fan_out: false, fan_out_from_join: true, entity_type: clip`); register `Subtitle()`; update integration tests: 6-worker stage order `[..., "video_cutter", "subtitle"]`, subtitle-stage fields, registry has `"subtitle"`, subscriptions 6 → 7.

**DECLARED RED WINDOW (report the exact set; T8 owns fixes):** expected — `test_slice.py` (clips end SUBTITLED, task counts), `test_render_isolation.py` (clip B now proceeds to SUBTITLED; its "clip B is RENDERED" assert breaks), possibly `test_crash_injection.py` (counts). NOTHING outside e2e. Gate on own tests + ruff + lint-imports.

- [ ] **Commit** — `feat(composition): subtitle stage in clip_pipeline + Subtitle registration`

---

### Task 8: E2E — subtitles proven end-to-end — **[RED WINDOW CLOSES]**

**Files:**
- Modify: `tests/e2e/test_slice.py`, `tests/e2e/test_render_isolation.py`, `tests/e2e/test_crash_injection.py`, `tests/e2e/conftest.py` (helpers as needed)
- Create: `tests/e2e/test_subtitle_isolation.py`

- [ ] **`test_slice`:** clips end `SUBTITLED`; result shape unchanged (`clip_ids` ×2); NEW asserts — clip A's `renders/{id}.sub.mp4` bytes == the fake-burn derivation (compute expected: `build_ass` over the fake transcript segments for `[0,16]`, sha1, + first 16 bytes of the fake render bytes — the burn path); clip B's `.sub.mp4` bytes == its RENDER bytes exactly (copy-through path — no speech in `[30,48]`); clean `renders/{id}.mp4` objects STILL present for both; task-SUCCEEDED counts include 2 `subtitle` tasks. Nothing removed.
- [ ] **`test_render_isolation`:** clip B's terminal state is now `SUBTITLED` (it renders AND subtitles); clip A still `DISCOVERED`, workflow still RUNNING — isolation intent preserved, assertions updated not weakened.
- [ ] **`test_crash_injection`:** extend — exactly one `.sub.mp4` per clip (no duplicate burn on redelivery); clips SUBTITLED; COMPLETED.
- [ ] **NEW `test_subtitle_isolation.py`:** monkeypatch `burn_subtitles` to raise a terminal `RuntimeError` for clip A only (keyed on src content or clip via the seeded bytes); pump → clip B `SUBTITLED` w/ object; clip A stays `RENDERED` (render object intact); exactly one `subtitle` task DEAD (`attempt == 0`); workflow RUNNING.
- [ ] Verify `test_zero_span_dlq.py` + `test_transcription_e2e.py` still green. FULL suite green (report exact counts); ruff; lint-imports.
- [ ] **Commit** — `test(e2e): subtitles end-to-end — burn + copy-through, isolation, exactly-once`

---

### Task 9: Docs

**Files:** `README.md`

- [ ] Pipeline diagram gains `→ Subtitle ×N → clip.subtitled`; inc-5 paragraph (bold phrase captions, ASS domain-generated, separate composable stage, `.sub.mp4` artifact, no-speech copy-through, per-channel styles later); worker list + `vpipe run-worker subtitle`; worker count 5 → 6; test counts to T8 actuals; failure-semantics note (DEAD-subtitle posture, clean render preserved); spec link. Verify every claim against source; README-drift guard green.
- [ ] **Commit** — `docs: increment 5 — subtitle burn-in pipeline, worker, posture`

---

## Definition of done (mirrors spec §8)

- Pure `SubtitleStyle`+`build_ass` exhaustively tested; `burn_subtitles` fake + FFmpeg with the gated burn test RUN and passing here.
- `SUBTITLED` + `mark_subtitled` + `ClipSubtitled(movie_id)` + columns + migration 0004 + drift-guard.
- Validator generalized (one change, chained-reducer test proves zero logic change needed); `Subtitle` worker idempotent/pure with copy-through; stage wired config-only.
- E2E: both burn and copy-through paths proven, clean renders preserved, crash-injection exactly-once, subtitle-DEAD isolation; README; ruff; lint-imports 3 kept zero ignores.
