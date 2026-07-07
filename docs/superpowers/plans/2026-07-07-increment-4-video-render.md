# Increment 4 — Real Video Cutting/Render Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Each task is a sequence of numbered **Step** actions (write failing test → run/see it fail → minimal implementation → run/pass → commit); one task per fresh worker, review between tasks.

**Goal:** A discovered clip becomes a real vertical 9:16 MP4 in tenant-scoped object storage: the pipeline gains a `video_cutter` render stage that fans out one task per clip and completes only after all `clip.rendered` events join.

**Architecture:** Additive `render_clip(profile)` on the existing `VideoProcessor` port (fake canned-bytes adapter for CI; FFmpeg blur-pad adapter gated). Clips gain `render_bucket`/`render_key` + `mark_rendered` + `ClipRendered`. The generic reducer learns **join-advance**: a completed join that is followed by a `fan_out_from_join` stage dispatches one task per collected id and seeds a second join instead of completing — the first real exercise of the DAG machinery. Workflow result shape (`{"clip_ids": [...]}`) is unchanged.

**Tech Stack:** Python 3.12+, FFmpeg via `asyncio.create_subprocess_exec`, SQLAlchemy 2.x async + Alembic (`0003`), pytest + pytest-asyncio, existing fake/gated test pattern.

## Global Constraints

Every task's requirements implicitly include this section.

- **Suite green at every task boundary** except the ONE declared red window (opens T7, closes T8 — see those tasks). Baseline at start: 291 passed, 7 skipped.
- **Ports are pure** (`core/ports/*`: stdlib + pydantic + core only). `core` imports nothing from outer rings; contexts mutually independent; concrete adapters named only by `composition/` (import-linter: 3 contracts kept, ZERO `ignore_imports`).
- **Workers are pure** `(task, ctx) -> WorkerResult` — no commit/ack/dedup (runner owns those, incl. heartbeat); **idempotent** (already-`RENDERED` → empty result BEFORE resolving any provider); `RetryableError` propagates (retry), terminal exceptions propagate (immediate DLQ — one attempt, per the inc-3 nack semantics).
- **Guard-first mutators**: validate input BEFORE `_transition`/state change; rejection leaves the aggregate untouched.
- **D2 routing:** every workflow event payload includes `movie_id`.
- **Multi-tenant:** render objects go through the tenant-scoped storage resolver (`renders/{clip_id}.mp4` under bucket `media`); repos stay tenant-scoped.
- **CI default = fakes** (deterministic, offline, free). Real FFmpeg render test gated `VPIPE_FFMPEG=1` (ffmpeg IS on PATH in this environment — RUN it). OpenAI tests remain key-gated.
- **No secret literals. Subprocess = arg lists, never `shell=True`.**
- **ruff clean** on every touched file; **existing reducer/e2e assertions must NOT be weakened** — only extended (or updated where the red window explicitly says so).
- **Commits:** conventional (`feat:`/`fix:`/`test:`/`docs:`), authored as the configured git user, **NO attribution trailers**.
- Fixed render baseline (spec decision #3): `RenderProfile` constants, no new Settings knobs.

---

### Task 1: Inc-3 carry-over test nits

**Files:**
- Test: `tests/unit/test_runner_heartbeat.py` (extend — fenced-nack test)
- Test: `tests/unit/test_llm_openai.py` (extend — ContentFilter mapping)
- Test: `tests/unit/test_movie_analysis_selection.py` (extend — direct `estimate_tokens`)

**Interfaces:**
- Consumes: `WorkerRunner._fail`'s fenced nack wrapper (catches `InvariantViolation`, logs `task.nack.fenced`, loop survives); `openai.ContentFilterFinishReasonError` → `LlmOutputError` mapping in `plugins/llm_openai.py`; `estimate_tokens(messages) -> int` (chars//4 heuristic) in `contexts/movies/analysis.py`.
- Produces: nothing new — closes the three recorded coverage gaps from the inc-3 final review.

- [ ] **Step 1: Write the three failing/covering tests.** Read each target module first to reuse its existing fakes/fixtures VERBATIM (the heartbeat test file already has a fake queue + worker harness; the openai test file already has the mocked-SDK `_completion` helpers).

In `tests/unit/test_runner_heartbeat.py` add (adapting the file's existing fake-queue fixture names — the fake's `nack` must raise `InvariantViolation` once):

```python
async def test_fenced_nack_is_caught_and_loop_survives() -> None:
    """A stale-token nack after a failure must be logged, not crash the loop."""
    # Arrange the file's standard runner harness with a worker that raises a
    # terminal error, and a queue whose nack raises InvariantViolation("stale").
    # Act: await runner.run_once() — must NOT raise.
    # Assert: queue.nack_calls == 1 and no exception escaped.
```

(Write it concretely against the real fixtures in the file — the assertion contract is: `run_once()` returns normally, the fake recorded exactly one `nack` attempt, and no `InvariantViolation` escapes.)

In `tests/unit/test_llm_openai.py` add, mirroring the existing `LengthFinishReasonError` test one-for-one:

```python
async def test_content_filter_maps_to_llm_output_error(monkeypatch) -> None:
    provider = _provider()
    _patch_parse_raising(monkeypatch, provider, openai.ContentFilterFinishReasonError(completion=_completion()))
    with pytest.raises(LlmOutputError):
        await provider.complete_structured(_MESSAGES, schema=_Schema)
```

(Use the file's actual helper names; `ContentFilterFinishReasonError`'s constructor mirrors `LengthFinishReasonError`'s — check the installed SDK if the signature differs and construct accordingly.)

In `tests/unit/test_movie_analysis_selection.py` add:

```python
def test_estimate_tokens_is_chars_over_four() -> None:
    msgs = [LlmMessage(role="system", content="a" * 8), LlmMessage(role="user", content="b" * 9)]
    assert estimate_tokens(msgs) == (8 + 9) // 4
```

- [ ] **Step 2: Run the three test files, see the new tests FAIL (or error on missing import), fix imports/construction until they PASS** — `.venv/bin/python -m pytest tests/unit/test_runner_heartbeat.py tests/unit/test_llm_openai.py tests/unit/test_movie_analysis_selection.py -q`. These are coverage-only tests over EXISTING behavior: if one fails against the real implementation, STOP and report (that's a real bug, not a test to bend).

- [ ] **Step 3: Full suite + lint** — `.venv/bin/python -m pytest -q` (expect 294 passed, 7 skipped), `.venv/bin/ruff check tests`, `.venv/bin/lint-imports` (3 kept).

- [ ] **Step 4: Commit** — `test: close inc-3 coverage nits (fenced nack, content-filter mapping, estimate_tokens)`

---

### Task 2: `RenderProfile` + `render_clip` on the VIDEO port (fake + FFmpeg adapters, gated real test)

**Files:**
- Modify: `src/vpipe/core/ports/video.py`
- Modify: `src/vpipe/plugins/video_fake.py`
- Modify: `src/vpipe/plugins/video_ffmpeg.py`
- Test: `tests/unit/test_media_fakes.py` (extend), `tests/integration/test_media_real.py` (extend, gated)

**Interfaces:**
- Consumes: existing `VideoProcessor` ABC (`probe`, `extract_audio`), `FakeVideoProcessor`, `FfmpegVideoProcessor` (`_run_subprocess` helper, resilience mapping), `tests/fixtures/sample.mp4` (2s test clip from inc 2), `MediaInfo.has_audio`.
- Produces (later tasks rely on these VERBATIM):
  - `core/ports/video.py`: `RenderProfile` frozen slots dataclass — `width: int = 1080`, `height: int = 1920`, `video_codec: str = "libx264"`, `audio_codec: str = "aac"`, `crf: int = 23`, `preset: str = "veryfast"`, `faststart: bool = True`.
  - `VideoProcessor.render_clip(self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile) -> None` (abstract).

- [ ] **Step 1: Write the failing fake-adapter test** (extend `tests/unit/test_media_fakes.py`):

```python
async def test_fake_render_clip_writes_distinct_bytes(tmp_path: Path) -> None:
    v = FakeVideoProcessor()
    a, b = tmp_path / "a.mp4", tmp_path / "b.mp4"
    await v.render_clip(tmp_path / "src.mp4", a, start=0.0, end=16.0, profile=RenderProfile())
    await v.render_clip(tmp_path / "src.mp4", b, start=30.0, end=48.0, profile=RenderProfile())
    assert a.read_bytes() and b.read_bytes()
    assert a.read_bytes() != b.read_bytes()  # content varies by (start, end)


def test_render_profile_defaults_are_shorts_baseline() -> None:
    p = RenderProfile()
    assert (p.width, p.height, p.video_codec, p.crf) == (1080, 1920, "libx264", 23)
    with pytest.raises((AttributeError, TypeError)):
        p.width = 720  # type: ignore[misc]
```

- [ ] **Step 2: Run, see FAIL** (`RenderProfile` import error).

- [ ] **Step 3: Implement the port** — in `core/ports/video.py` add the `RenderProfile` dataclass (exact fields above, `@dataclass(frozen=True, slots=True)`, docstring "Fixed Shorts baseline; becomes per-channel config in a later increment") and the abstract method:

```python
    @abstractmethod
    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:
        """Cut ``[start, end]`` from ``src`` and render a vertical blur-pad clip to ``dst``."""
```

**IMPORTANT:** adding an abstractmethod makes BOTH concrete adapters abstract until they implement it — implement both in THIS task (Steps 4–5) before running anything that instantiates them.

- [ ] **Step 4: Implement the fake** — in `plugins/video_fake.py`:

```python
    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:  # noqa: ARG002 - deterministic stub
        dst.write_bytes(f"FAKE-RENDER-{start:.3f}-{end:.3f}".encode())
```

- [ ] **Step 5: Implement the FFmpeg adapter** — in `plugins/video_ffmpeg.py`, reusing the module's existing `_run_subprocess` (timeout → `RetryableError`; nonzero exit → terminal `RuntimeError`) and `probe` for audio detection:

```python
_BLURPAD = (
    "[0:v]scale={w}:{h}:force_original_aspect_ratio=increase,"
    "crop={w}:{h},boxblur=20[bg];"
    "[0:v]scale={w}:{h}:force_original_aspect_ratio=decrease[fg];"
    "[bg][fg]overlay=(W-w)/2:(H-h)/2"
)


    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:
        info = await self.probe(src)
        argv = [
            "ffmpeg", "-y", "-ss", f"{start:.3f}", "-to", f"{end:.3f}", "-i", str(src),
            "-filter_complex", _BLURPAD.format(w=profile.width, h=profile.height),
            "-c:v", profile.video_codec, "-crf", str(profile.crf), "-preset", profile.preset,
        ]
        if info.has_audio:
            argv += ["-c:a", profile.audio_codec]
        else:
            argv += ["-an"]
        if profile.faststart:
            argv += ["-movflags", "+faststart"]
        argv.append(str(dst))
        await self._run_subprocess(argv)
```

(Adapt the exact `_run_subprocess` call signature/timeout arg to the module's real helper. `-ss/-to` before `-i` = fast, keyframe-accurate-enough input seeking for Shorts.)

- [ ] **Step 6: Write the gated real test** (extend `tests/integration/test_media_real.py`, under the existing `ffmpeg_only` gate):

```python
@ffmpeg_only
async def test_ffmpeg_render_clip_produces_916_h264(tmp_path) -> None:
    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    out = tmp_path / "short.mp4"
    await v.render_clip(_FIX / "sample.mp4", out, start=0.25, end=1.75, profile=RenderProfile())
    assert out.stat().st_size > 0
    info = await v.probe(out)  # ffprobe the OUTPUT
    assert abs(info.duration - 1.5) < 0.35  # ≈ end - start (container/keyframe tolerance)
    # dimensions via a raw ffprobe stream query:
    import json as _json, asyncio as _a
    proc = await _a.create_subprocess_exec(
        "ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", str(out),
        stdout=_a.subprocess.PIPE)
    raw, _ = await proc.communicate()
    streams = _json.loads(raw)["streams"]
    video = next(s for s in streams if s["codec_type"] == "video")
    assert (video["width"], video["height"]) == (1080, 1920)
    assert video["codec_name"] == "h264"
```

- [ ] **Step 7: RUN the gated test for real** — `VPIPE_FFMPEG=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q` → the render test PASSES (ffmpeg is on PATH here). Then default run: it SKIPS.

- [ ] **Step 8: Full suite + lint** — expect 296 passed, 7 skipped (the render-real test adds a skip only under the default run: 296/8 if counted; report actuals). ruff clean; lint-imports 3 kept.

- [ ] **Step 9: Commit** — `feat(video): RenderProfile + render_clip on the VIDEO port (fake + ffmpeg blur-pad, gated)`

---

### Task 3: Clips domain — `mark_rendered` + `ClipRendered`

**Files:**
- Modify: `src/vpipe/contexts/clips/domain.py`, `src/vpipe/contexts/clips/integration.py`
- Test: `tests/unit/test_clip_domain.py` (extend)

**Interfaces:**
- Consumes: existing `Clip` (pydantic, `_record`/`pull_events` pattern, `make_meta`), `ClipStatus` (ALREADY has `RENDERED` — scaffolded in inc 0), `InvalidStateTransition` from `core.errors`.
- Produces (verbatim for T4/T6):
  - `Clip` gains fields `render_bucket: str | None = None`, `render_key: str | None = None`.
  - `Clip.mark_rendered(self, *, bucket: str, key: str) -> None` — guard-first: raise `InvariantViolation` on empty bucket/key; raise `InvalidStateTransition` unless `status is ClipStatus.DISCOVERED`; then set status `RENDERED`, set the two fields, `updated_at`, and `_record(ClipRendered(...))`.
  - `integration.py`: `@register class ClipRendered(DomainEvent)`, `event_type = "clip.rendered"`, fields `clip_id: UUID`, `movie_id: UUID`, `bucket: str`, `key: str` (movie_id REQUIRED — D2 routing).

- [ ] **Step 1: Failing tests** (extend `tests/unit/test_clip_domain.py`, reusing its existing clip-construction helpers):

```python
def test_mark_rendered_transitions_and_records_event() -> None:
    clip = _discovered_clip()          # file's existing helper -> status DISCOVERED
    clip.pull_events()                 # drain discovery event
    clip.mark_rendered(bucket="media", key=f"renders/{clip.id}.mp4")
    assert clip.status is ClipStatus.RENDERED
    assert clip.render_bucket == "media" and clip.render_key == f"renders/{clip.id}.mp4"
    ((ev, meta),) = clip.pull_events()
    assert ev.event_type == "clip.rendered"
    assert ev.movie_id == clip.movie_id and ev.clip_id == clip.id and ev.key.endswith(".mp4")


def test_mark_rendered_requires_discovered() -> None:
    clip = _discovered_clip()
    clip.mark_rendered(bucket="media", key="renders/x.mp4")
    with pytest.raises(InvalidStateTransition):
        clip.mark_rendered(bucket="media", key="renders/x.mp4")   # already RENDERED


def test_mark_rendered_rejects_empty_ref_without_transitioning() -> None:
    clip = _discovered_clip()
    with pytest.raises(InvariantViolation):
        clip.mark_rendered(bucket="", key="renders/x.mp4")
    assert clip.status is ClipStatus.DISCOVERED and clip.render_key is None
```

- [ ] **Step 2: Run, FAIL** (no `mark_rendered`).

- [ ] **Step 3: Implement** — `ClipRendered` in `integration.py` (mirror `ClipDiscovered`'s style exactly); fields + mutator in `domain.py`:

```python
    def mark_rendered(self, *, bucket: str, key: str) -> None:
        """Transition DISCOVERED → RENDERED, recording ``clip.rendered``."""
        if not bucket or not key:
            raise InvariantViolation("render ref bucket/key must be non-empty")
        if self.status is not ClipStatus.DISCOVERED:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot render from {self.status.value!r}"
            )
        self.status = ClipStatus.RENDERED
        self.render_bucket = bucket
        self.render_key = key
        self.updated_at = datetime.now(UTC)
        self._record(
            ClipRendered(clip_id=self.id, movie_id=self.movie_id, bucket=bucket, key=key)
        )
```

(Import `InvalidStateTransition`; `_record` builds meta via `make_meta` — follow the file's existing `discover` pattern for producer/aggregate_id.)

- [ ] **Step 4: Run clip-domain tests → PASS; full suite** (drift-guard does NOT break — the pydantic model gained fields but `ClipORM` is unchanged until T4; verify the clip repository mapper does not pass the new fields to the ORM — if `_to_domain` constructs `Clip(...)` without them they default to `None`, which is correct pre-T4). ruff + lint-imports clean.

- [ ] **Step 5: Commit** — `feat(clips): mark_rendered mutator + ClipRendered event`

---

### Task 4: ORM columns + migration `0003` + repo mapper threading

**Files:**
- Modify: `src/vpipe/contexts/clips/infrastructure.py` (ClipORM + mapper)
- Create: `migrations/versions/0003_clip_render_ref.py`
- Test: `tests/integration/test_clip_repository.py` (extend), `tests/integration/test_migrations.py` (drift-guard auto-covers `clips`)

**Interfaces:**
- Consumes: `TranscriptRecordORM` migration `0002` (revision id — READ `migrations/versions/0002_transcripts.py` for the exact `revision` string to chain `down_revision`).
- Produces: `ClipORM.render_bucket: Mapped[str | None]`, `render_key: Mapped[str | None]` (both `String`, nullable); the repository `_to_domain`/`add`/`update` thread the two fields both ways.

- [ ] **Step 1: Failing test** (extend `tests/integration/test_clip_repository.py`):

```python
async def test_render_ref_roundtrips(tmp_path) -> None:
    # persist a DISCOVERED clip, mark_rendered, repo.update, reload in a fresh
    # session: status == RENDERED and render_bucket/render_key survive.
```

(Write it concretely with the file's existing session/tenant fixtures; the assertion contract is the round-trip above.)

- [ ] **Step 2: Run → FAIL** (ORM lacks the columns / mapper drops them). Also run `tests/integration/test_migrations.py` → the drift-guard now FAILS (ORM has columns the migration lacks) — expected inside this task.

- [ ] **Step 3: Implement** — add to `ClipORM`: `render_bucket: Mapped[str | None] = mapped_column(String, nullable=True)` and same for `render_key`; thread both fields through the mapper (`_to_domain` kwargs + `add`/`update` ORM assignments). Create `migrations/versions/0003_clip_render_ref.py`:

```python
"""increment 4: clip render ref columns

Revision ID: 0003
Revises: <ACTUAL 0002 revision id — read it>
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "<ACTUAL 0002 revision id>"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.add_column(sa.Column("render_bucket", sa.String(), nullable=True))
        batch.add_column(sa.Column("render_key", sa.String(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("clips") as batch:
        batch.drop_column("render_key")
        batch.drop_column("render_bucket")
```

- [ ] **Step 4: Run** — clip repo tests PASS, migrations tests PASS (drift-guard green again: ORM == migration), full suite green, ruff, lint-imports.

- [ ] **Step 5: Commit** — `feat(clips): render ref columns + migration 0003`

---

### Task 5: Reducer — join-advance + `fan_out_from_join`

**Files:**
- Modify: `src/vpipe/core/pipeline.py`
- Test: `tests/unit/test_pipeline_reducer.py` (extend; existing tests UNTOUCHED)

**Interfaces:**
- Consumes: the current reducer (read it in full — branch 4a at `pipeline.py:120-128` is the join-collection path this task evolves; `_dispatch` seeds joins; the zero-count guard completes early).
- Produces (verbatim for T7):
  - `PipelineStage` gains `fan_out_from_join: bool = False` and `entity_type: str | None = None`.
  - `PipelineConfig` model-validator: a `fan_out_from_join` stage MUST be immediately preceded by a stage with `join_count_from` (raise `InvariantViolation` otherwise at load time).
  - New reducer semantics:
    1. **Join-advance:** when a join stage (4a) reaches its count and the NEXT stage has `fan_out_from_join=True` → do NOT complete; instead dispatch ONE task per collected id (`worker=next.worker`, `entity_type=next.entity_type or state["entity_type"]`, `entity_id=str(id)`, `payload={}`), set `_STAGE_INDEX=next_index`, seed `_JOIN_EXPECTED=len(ids)`, `_JOIN_IDS=[]`.
    2. **Second join:** when the CURRENT stage has `fan_out_from_join=True`, its `on_event` occurrences collect `payload["clip_id"]` into `_JOIN_IDS` exactly like 4a; on reaching the count → `Complete(result={"clip_ids": join_ids})` (or join-advance again if ANOTHER `fan_out_from_join` stage follows — write the completion path as a shared helper so chaining works).
    3. **Zero-count composition unchanged:** an empty upstream join still completes immediately with `{"clip_ids": []}` — no render dispatch.

- [ ] **Step 1: Failing tests** (extend `tests/unit/test_pipeline_reducer.py`; build a 3-stage config helper: `analyze (on movie.analyzed) → discover (on clip.discovered, join_count_from=candidate_spans) → render (on clip.rendered, fan_out_from_join=true, entity_type=clip)`):

```python
def test_join_advances_into_fan_out_from_join_stage() -> None:
    state = _started_state()   # trigger fired, advanced to discover, _join_expected=2
    reduce = build_reducer(_render_config())
    # feed both clip.discovered events:
    assert reduce(state, "clip.discovered", {"clip_id": "c1", "movie_id": "m"}) == []
    cmds = reduce(state, "clip.discovered", {"clip_id": "c2", "movie_id": "m"})
    # join complete -> NOT Complete; one DispatchTask per clip id, entity_type=clip
    assert [c.kind for c in cmds] == ["dispatch", "dispatch"]
    assert sorted(c.spec.entity_id for c in cmds) == ["c1", "c2"]
    assert all(c.spec.entity_type == "clip" and c.spec.worker == "video_cutter" for c in cmds)
    assert state["_join_expected"] == 2 and state["_join_ids"] == []


def test_render_join_completes_with_same_result_shape() -> None:
    state = _state_in_render_stage(expected=2)
    reduce = build_reducer(_render_config())
    assert reduce(state, "clip.rendered", {"clip_id": "c1", "movie_id": "m"}) == []
    (done,) = reduce(state, "clip.rendered", {"clip_id": "c2", "movie_id": "m"})
    assert done.kind == "complete" and sorted(done.result["clip_ids"]) == ["c1", "c2"]


def test_empty_discovery_join_still_completes_without_render_dispatch() -> None:
    # movie.analyzed with candidate_spans=[] -> Complete({"clip_ids": []}), zero dispatches
    ...


def test_fan_out_from_join_requires_preceding_join_stage() -> None:
    with pytest.raises(InvariantViolation):
        PipelineConfig.model_validate(_config_where_render_follows_non_join_stage())
```

(Write the helpers concretely; the empty-join test drives the real reducer from the analyze stage's `on_event` with an empty list and asserts one `Complete` + no `DispatchTask`.)

- [ ] **Step 2: Run → FAIL** (unknown field `fan_out_from_join`).

- [ ] **Step 3: Implement** in `core/pipeline.py`:
  - Add the two `PipelineStage` fields + the `PipelineConfig` `@model_validator(mode="after")` adjacency check.
  - Extract a helper and rework branch 4a:

```python
    def _finish_join(state: dict, index: int, join_ids: list) -> list[Command]:
        """A join reached its count: advance into a fan_out_from_join stage, or complete."""
        next_index = index + 1
        if next_index < len(stages) and stages[next_index].fan_out_from_join:
            nxt = stages[next_index]
            state[_STAGE_INDEX] = next_index
            state[_JOIN_EXPECTED] = len(join_ids)
            state[_JOIN_IDS] = []
            base_entity_type = nxt.entity_type or state["entity_type"]
            return [
                DispatchTask(spec=TaskSpec(
                    tenant_id=UUID(str(state["tenant_id"])),
                    worker=nxt.worker,
                    entity_type=base_entity_type,
                    entity_id=str(item_id),
                    workflow_id=state.get("workflow_id"),
                    payload={},
                ))
                for item_id in join_ids
            ]
        state[_STAGE_INDEX] = len(stages)
        return [Complete(result={"clip_ids": join_ids})]
```

  - Branch 4a (`join_count_from` stages) calls `_finish_join(state, index, join_ids)` when the count is reached (replacing the inline Complete).
  - New branch 4a′ for `current.fan_out_from_join` stages: identical collection (`payload["clip_id"]` → `_JOIN_IDS`), calling `_finish_join` on count — so chained render-style stages compose.
  - The zero-count guard in `_dispatch` is untouched (it completes before any render stage is reached).

- [ ] **Step 4: Run the FULL reducer file** — all existing tests green UNMODIFIED + the new ones pass. Full suite green (yaml not yet changed — no behavior change in the wired pipeline). ruff, lint-imports.

- [ ] **Step 5: Commit** — `feat(pipeline): join-advance into fan_out_from_join stages (first real DAG fan-out)`

---

### Task 6: `VideoCutter` worker

**Files:**
- Create: `src/vpipe/workers/video_cutter.py`
- Test: `tests/unit/test_video_cutter.py`

**Interfaces:**
- Consumes: `Worker`/`WorkerContext`/`WorkerResult`; `ProviderKind.{STORAGE,VIDEO}` via `ctx.resolver`; `ObjectRef`; `Clip.mark_rendered` (T3); `RenderProfile`/`render_clip` (T2); `ClipId`/`MovieId` typed ids (ctor takes the hex string: `ClipId(task.entity_id)`); the `_download` streaming-helper pattern from `workers/transcription.py` (copy the module-level helper, don't import across workers).
- Produces: `VideoCutter(Worker)`, `task_type = "video_cutter"`, entity = clip. Flow: reload clip (`ctx.uow.clips.get(ClipId(task.entity_id))`, not-found → `InvariantViolation`); **idempotent** — `status is RENDERED` → `WorkerResult()` BEFORE any resolve; reload movie for `source_path` (`ctx.uow.movies.get(clip.movie_id)`, not-found → `InvariantViolation`); resolve STORAGE+VIDEO; temp dir: download source → `render_clip(src, out, start=clip.start_time, end=clip.end_time, profile=RenderProfile())` → `storage.put(ObjectRef("media", f"renders/{clip.id}.mp4"), out.read_bytes(), content_type="video/mp4")`; `clip.mark_rendered(bucket="media", key=...)`; `uow.clips.update(clip)`; return `WorkerResult(events=clip.pull_events())`.

- [ ] **Step 1: Failing tests** — `tests/unit/test_video_cutter.py`, mirroring `tests/unit/test_transcription_worker.py`'s fake harness (FakeUoW with clips+movies, FakeResolver, `_FakeStorageWithObject`, spy providers):

```python
async def test_video_cutter_renders_and_marks_clip() -> None:
    # DISCOVERED clip + its movie seeded; FakeVideoProcessor; storage with source object.
    # Assert: render object put at renders/<clip_id>.mp4 (content_type video/mp4);
    # clip RENDERED with matching render_key; exactly one clip.rendered event whose
    # payload carries movie_id (D2).

async def test_video_cutter_idempotent_when_already_rendered() -> None:
    # clip already RENDERED; spy video/storage record calls.
    # Assert: WorkerResult().events == [] and NO provider resolved/called.

async def test_video_cutter_propagates_retryable_from_render() -> None:
    # video.render_clip raises RetryableError -> pytest.raises(RetryableError); nothing put.

async def test_video_cutter_missing_clip_or_movie_is_terminal() -> None:
    # unknown entity_id -> InvariantViolation.
```

(Write concretely against the harness; the idempotency test must assert the resolver was never asked for VIDEO/STORAGE — mirror the movie-analysis `not-resolved` pattern if present, else count `resolve` calls.)

- [ ] **Step 2: Run → FAIL** (module missing).

- [ ] **Step 3: Implement `workers/video_cutter.py`** per the Produces contract (complete file, mirroring `transcription.py`'s structure: module docstring, `_MEDIA_BUCKET = "media"`, `_download` helper, class with `task_type`, ordered guards, temp-dir block, storage put, mutator, events).

- [ ] **Step 4: Run → PASS; full suite green** (worker not yet registered/wired — inert). ruff, lint-imports.

- [ ] **Step 5: Commit** — `feat(workers): VideoCutter — clip span to 9:16 render in tenant storage`

---

### Task 7: Wiring — pipeline stage + worker registration — **[RED WINDOW OPENS]**

**Files:**
- Modify: `config/pipelines/clip_pipeline.yaml`, `src/vpipe/composition/workers.py`
- Test: `tests/integration/test_container_media.py` (stage list), `tests/integration/test_container_local.py` (registry has `video_cutter`)

**Interfaces:**
- Consumes: T5 stage fields, T6 worker.
- Produces: yaml gains the render stage; `build_worker_registry` includes `VideoCutter()`; `subscribe_workflow_engine` picks up `clip.rendered` automatically (trigger + every stage `on_event`) — subscription count 5→6.

**DECLARED RED WINDOW:** changing the yaml makes the live pipeline run through render. Expected NEW reds after this task (fixed in T8): `tests/e2e/test_slice.py` and `tests/e2e/test_crash_injection.py` (clips now end `RENDERED`, not `DISCOVERED`; completion now happens at the render join) and possibly `tests/e2e/test_zero_span_dlq.py` if it asserts stage lists. NOTHING else may break. Gate on your own tests + "no failures beyond the declared set", and report the exact red set.

- [ ] **Step 1: Failing test updates** — extend `test_clip_pipeline_has_transcription_stage`-style assertions in `tests/integration/test_container_media.py`: stage worker order is exactly `["library_scanner", "transcription", "movie_analysis", "clip_discovery", "video_cutter"]`; the render stage has `on_event == "clip.rendered"`, `fan_out_from_join is True`, `entity_type == "clip"`. Extend the local-container test: registry keys include `"video_cutter"`; engine subscriptions == 6.

- [ ] **Step 2: Run → FAIL.** Implement: append to `config/pipelines/clip_pipeline.yaml`:

```yaml
  - name: render
    worker: video_cutter
    on_event: clip.rendered
    fan_out: false
    fan_out_from_join: true
    entity_type: clip
```

and register `VideoCutter()` in `composition/workers.py`.

- [ ] **Step 3: Run** — own tests PASS; full suite: record the EXACT red set (declared e2e only). ruff, lint-imports.

- [ ] **Step 4: Commit** — `feat(composition): render stage in clip_pipeline + VideoCutter registration`

---

### Task 8: E2E — render flow proven; **[RED WINDOW CLOSES]**

**Files:**
- Modify: `tests/e2e/test_slice.py`, `tests/e2e/test_crash_injection.py` (update lifecycle + strengthen)
- Create: `tests/e2e/test_render_isolation.py`
- Modify: `tests/e2e/conftest.py` (helpers as needed: `get_object` exists; add e.g. `clip_rows()`/`dead_tasks()` if missing)
- Verify: `tests/e2e/test_zero_span_dlq.py`, `tests/e2e/test_transcription_e2e.py` still green

**Interfaces:**
- Consumes: the full wired system; `FakeVideoProcessor.render_clip` canned bytes (`FAKE-RENDER-{start}-{end}`).
- Produces: the suite is FULLY GREEN again, with the render flow proven end-to-end.

- [ ] **Step 1: Update + strengthen `test_slice.py`:** clips end `RENDERED` (not DISCOVERED); `result["clip_ids"]` still length 2 (same shape — completion now at the render join); NEW asserts — for each clip a render object exists at `renders/{clip_id}.mp4` in tenant-scoped storage with the fake's distinct canned bytes (`FAKE-RENDER-0.000-16.000` vs `-30.000-48.000`), and `clip.render_key` matches. Do NOT remove any existing assertion (correlation-threading, transcript, task SUCCEEDED counts now include 2 video_cutter tasks).

- [ ] **Step 2: Update `test_crash_injection.py`:** keep the existing injection; extend the final asserts: still exactly 2 clips, exactly 2 render objects (no duplicate render on redelivery — idempotency), workflow COMPLETED.

- [ ] **Step 3: NEW `test_render_isolation.py`** (the DEAD-render posture, spec decision #5): monkeypatch the video provider so `render_clip` raises a TERMINAL error for clip A only (keyed on `start`); pump; assert — clip B is `RENDERED` with its object present; clip A stays `DISCOVERED`; exactly one `video_cutter` task DEAD (one paid attempt); workflow still `RUNNING` (never completed). This proves per-clip isolation.

- [ ] **Step 4: Run the whole e2e dir + full suite** — FULLY GREEN (expect ~300 passed; report exact counts). ruff, lint-imports (3 kept, zero ignores).

- [ ] **Step 5: Commit** — `test(e2e): render flow end-to-end — enrichment to real objects, isolation, exactly-once`

---

### Task 9: Docs

**Files:**
- Modify: `README.md`

**Interfaces:**
- Consumes: everything shipped. The README-drift guard (`tests/integration/test_readme_commands.py`) must stay green.

- [ ] **Step 1: Update README:** pipeline diagram gains `→ VideoCutter ×N → clip.rendered`; increment-4 paragraph (blur-pad 9:16, fan-out per clip, fixed baseline, render objects at `renders/{clip_id}.mp4`); worker list gains `video_cutter` (`vpipe run-worker video_cutter`); test counts updated to the T8 actuals; note the DEAD-render-leaves-RUNNING posture in the failure-semantics section; spec link for inc 4.

- [ ] **Step 2: Run the drift guard + full suite** — green. **Step 3: Commit** — `docs: increment 4 — video render pipeline, worker, posture`

---

## Definition of done (mirrors spec §8)

- `RenderProfile` + `render_clip` (fake + ffmpeg blur-pad); gated ffprobe test RUN and passing in this environment.
- `mark_rendered` + `ClipRendered(movie_id)` + render columns + migration 0003 + drift-guard green.
- Reducer join-advance + `fan_out_from_join` + zero-count composition; existing reducer tests untouched.
- `VideoCutter` idempotent/pure/heartbeat-covered; registered; render stage in yaml (config-only).
- E2E: 2 clips RENDERED with real objects, same result shape, crash-injection exactly-once, zero-span unaffected, DEAD-render isolation proven.
- Inc-3 carry-over nits closed (T1). README updated. ruff clean; lint-imports 3 kept, zero ignores.
