# Increment 4 — Real video cutting/render (9:16 Shorts)

- **Status:** Approved design, pending spec review
- **Builds on:** the merged foundation (inc 0+1), transcription (inc 2), and LLM clip discovery + lease heartbeat (inc 3). 291 tests passing at start.
- **Scope:** a discovered clip becomes an actual vertical 9:16 MP4 in object storage. The pipeline gains its first **real fan-out**: one render task per clip, in parallel, with a second join gating workflow completion. Fake adapter in CI; real FFmpeg render gated (and runnable in this environment — ffmpeg is on PATH).
- **Out of scope:** subtitles burn-in (inc 5), branding/ads (inc 6), per-channel render profiles (channels become real config objects later), smart-crop/face-tracking (later; blur-pad is the universal default), audio loudness normalization (QA increment).

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | 9:16 conversion | **Blur-pad**: full frame scaled to fit, centered over a blurred, zoomed copy of itself filling 1080×1920. Never loses content; the standard Shorts/Reels look. Smart-crop later as per-channel config. |
| 2 | Orchestration | **Fan-out, one `video_cutter` task per clip**; workflow completes only after ALL `clip.rendered` events join. Per-clip retry/DLQ isolation. First real exercise of the reducer's DAG machinery. |
| 3 | Output format | **Fixed baseline**: 1080×1920 MP4, H.264 (libx264) + AAC, CRF 23, `+faststart` — named constants in a `RenderProfile`, not config knobs (per-channel overrides come with real channel config). |
| 4 | Render ref storage | Columns on the clip row (`render_bucket`/`render_key`, nullable until rendered) — strictly 1:1 with the clip, so no separate record table. Object at `renders/{clip_id}.mp4`, tenant-scoped. |
| 5 | Failure posture | A DEAD render task leaves the workflow **RUNNING** (same posture as inc 3's zero-span DLQ): dead-lettering is task-level; workflow-level fail/timeout policy is a later control-plane increment. |
| 6 | Workflow result shape | Unchanged: `Complete(result={"clip_ids": [...]})` — moved from the discovery join to the render join, so existing consumers/asserts keep working. |

---

## 2. Port extension — `VideoProcessor.render_clip` (additive)

`core/ports/video.py` gains:

```python
@dataclass(frozen=True, slots=True)
class RenderProfile:
    """Fixed Shorts baseline. Becomes per-channel config in a later increment."""

    width: int = 1080
    height: int = 1920
    video_codec: str = "libx264"
    audio_codec: str = "aac"
    crf: int = 23
    preset: str = "veryfast"
    faststart: bool = True


class VideoProcessor(ABC):
    # probe(...), extract_audio(...) unchanged (inc 2)

    @abstractmethod
    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:
        """Cut [start, end] from ``src`` and render a vertical blur-pad clip to ``dst``."""
```

Adapters (same files as inc 2, additive):

- **`FakeVideoProcessor.render_clip`** — writes deterministic canned MP4-ish bytes to `dst` (non-empty; content varies by `(start, end)` so tests can distinguish clips). No I/O beyond `dst`.
- **`FfmpegVideoProcessor.render_clip`** — `asyncio.create_subprocess_exec` (arg list, no shell), accurate seek (`-ss {start} -to {end}` as input options), blur-pad filter chain:
  `[0:v]scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,boxblur=20[bg];[0:v]scale=1080:1920:force_original_aspect_ratio=decrease[fg];[bg][fg]overlay=(W-w)/2:(H-h)/2`
  plus `-c:v libx264 -crf 23 -preset veryfast -c:a aac -movflags +faststart`. Sources without audio render video-only (probe already reports `has_audio`; map audio conditionally). Resilience mapping identical to inc 2: subprocess timeout → `RetryableError`; nonzero exit / missing binary → terminal.

---

## 3. Domain — clips context

- **`ClipStatus` gains `RENDERED`**; forward-only transitions become `DISCOVERED → RENDERED`, any → `FAILED` (mirroring the movies pattern; illegal transition raises `InvalidStateTransition`).
- **`Clip` gains `render_bucket: str | None` / `render_key: str | None`** (None until rendered).
- **`Clip.mark_rendered(*, bucket, key)`** — guard-first (non-empty bucket/key validated BEFORE `_transition`; rejection leaves the aggregate untouched), transitions to `RENDERED`, sets the ref columns, records **`ClipRendered`**.
- **`ClipRendered`** (event_type `clip.rendered`, `@register`ed in `clips/integration.py`): payload `clip_id, movie_id, bucket, key` — `movie_id` REQUIRED for workflow routing (D2 rule: the engine routes every workflow event by `payload["movie_id"]`).
- **Migration `0003`**: add `render_bucket`/`render_key` (nullable) to `clips`; drift-guard already column-locks `clips`, so the test updates come for free with the CORE_TABLES comparison.

---

## 4. `VideoCutter` worker (the 5th worker)

`workers/video_cutter.py`, `task_type="video_cutter"`, entity = the **clip** (`entity_type="clip"`, `entity_id=clip_id`). Pure `(task, ctx) -> WorkerResult`; the runner owns commit/ack/dedup/heartbeat as always.

1. Reload clip via `ctx.uow.clips.get`; not-found → `InvariantViolation` (terminal).
2. **Idempotent:** if `clip.status is RENDERED` → return empty `WorkerResult()` before resolving any provider (no re-render, no wasted compute).
3. Reload the movie (`ctx.uow.movies.get(clip.movie_id)`) for `source_path` — the worker ring may import both contexts' published interfaces.
4. Stream source object → temp file; `video.render_clip(src, tmp_out, start=clip.start_time, end=clip.end_time, profile=RenderProfile())`.
5. `storage.put(ObjectRef("media", f"renders/{clip_id}.mp4"), ...)` (tenant-scoped resolver, `content_type="video/mp4"`).
6. `clip.mark_rendered(bucket=..., key=...)`; `uow.clips.update`; return `WorkerResult(events=clip.pull_events())`.

The inc-3 **lease heartbeat covers long renders for free**; `handle_timeout` (default 15 min) bounds a hung FFmpeg. `RetryableError` propagates (runner retries with backoff); terminal errors DLQ after exactly one attempt (inc 3's fixed nack semantics).

---

## 5. Pipeline — join-advance + fan-out (the core novelty)

### Current reducer semantics
A join stage (`join_count_from`) collects its `on_event` occurrences into `state["_join_ids"]`; when the count reaches `_join_expected`, it emits `Complete({"clip_ids": _join_ids})`. The join is terminal by construction.

### New semantics (generic, in `core/pipeline.py`)
**A completed join that is NOT the last stage advances instead of completing:**

- When a join reaches its expected count and a **next stage** exists with `fan_out: true`, the reducer dispatches **one task per collected id** (`entity_type`/`entity_id` from the joined ids — for the slice: one `video_cutter` task per clip_id), and seeds the NEXT join: `_join_expected = N`, `_join_ids = []`.
- The final stage's join (`on_event: clip.rendered`, `join_count_from` fed by the previous join's ids) completes with the SAME result shape: `Complete(result={"clip_ids": [...]})`.
- **Zero-count composition:** an empty discovery join still completes immediately with `{"clip_ids": []}` (the inc-3 guard) — nothing to render, no render stage dispatched.
- All existing reducer behaviors (trigger, linear advance, single-join-as-last-stage, fan_out-from-payload, zero-join guard) remain untouched — existing tests must stay green unmodified.

### `clip_pipeline.yaml` becomes

```yaml
stages:
  - {name: scan,       worker: library_scanner, on_event: movie.scanned}
  - {name: transcribe, worker: transcription,   on_event: transcript.generated}
  - {name: analyze,    worker: movie_analysis,  on_event: movie.analyzed}
  - {name: discover,   worker: clip_discovery,  on_event: clip.discovered, join_count_from: candidate_spans}
  - {name: render,     worker: video_cutter,    on_event: clip.rendered,   fan_out: true}
```

(Exact schema per the plan; the render stage's fan-out source is the discovery join's collected clip ids, and its own join count is N = len(ids).)

### Failure posture
One clip's render dead-lettering does NOT fail the workflow: the render join simply never completes and the workflow stays RUNNING with the DEAD task visible (decision #5, consistent with inc 3's zero-span posture). Task-level retry/DLQ isolation is the win of per-clip fan-out; workflow-level fail/timeout policy is deferred to a control-plane increment.

---

## 6. Config & composition

- No new provider kinds; `VIDEO` already wired (fake default, ffmpeg in docker profile).
- `build_worker_registry` gains `VideoCutter()`. `subscribe_workflow_engine` picks up `clip.rendered` automatically from the pipeline config (trigger + every stage `on_event`).
- `RenderProfile` is constants (decision #3) — no new Settings knobs.

---

## 7. Test strategy

- **Unit:** reducer — join→fan-out→second-join happy path (N tasks dispatched with clip entity ids; N-1 `clip.rendered` → stay; Nth → Complete with the same `clip_ids` shape); empty-discovery-join with a render stage present (completes immediately, zero render tasks); ALL existing reducer tests untouched. Clip domain — `mark_rendered` transitions + guard-first rejection + `ClipRendered` carries `movie_id`. Worker — fakes/spies: happy path (render object put at `renders/{clip_id}.mp4`, clip RENDERED, event emitted), idempotency (already-RENDERED → no provider resolved/called), resilience (RetryableError propagates; terminal propagates).
- **Carry-over nits folded into task 1:** fenced-nack unit test; `ContentFilterFinishReasonError` mapping test; direct `estimate_tokens` test.
- **Integration:** migration 0003 (drift-guard column-locks the new clip columns); no new contract suites needed.
- **E2E (fakes, CI-default):** the full slice now ends with N=2 clips `RENDERED`, render objects present in tenant-scoped storage, workflow `COMPLETED` with `result["clip_ids"]` of length 2 (same shape as before); crash-injection still proves exactly-once per clip (no duplicate render objects); zero-span variant still completes empty with zero render tasks; a DEAD-render-task variant proves the workflow stays RUNNING and the OTHER clip still renders (isolation).
- **Gated real (`VPIPE_FFMPEG=1` — runnable in this environment):** render a real span from the committed sample clip, then `ffprobe` the output and assert 1080×1920, h264 video stream, and duration ≈ (end − start) within tolerance. This is the filter-chain correctness gate.

---

## 8. Definition of done

- `RenderProfile` + `render_clip` on the `VideoProcessor` port; fake + FFmpeg adapters (blur-pad chain, conditional audio, resilience mapping).
- `RENDERED` status + `render_bucket`/`render_key` + `mark_rendered` + `ClipRendered` (with `movie_id`); migration 0003 + drift-guard.
- `VideoCutter` worker: idempotent, pure, heartbeat-covered; registered; renders land tenant-scoped at `renders/{clip_id}.mp4`.
- Generic reducer: join-advance + fan-out-from-join-ids + second join; zero-count composition; existing tests untouched.
- `clip_pipeline.yaml` gains the render stage (config-only); workflow completes on the render join with the unchanged result shape.
- E2E green on fakes incl. crash-injection, zero-span, and DEAD-render-isolation variants; gated ffprobe-verified real render passes locally.
- The three inc-3 carry-over test nits closed. README updated (pipeline diagram, render section, test counts). ruff clean; lint-imports 3 kept, zero ignores.

---

## 9. Risks

1. **FFmpeg filter-chain correctness** (blur-pad + seek + conditional audio) — mitigated by the ffprobe-verified gated test, actually run in this environment before merge.
2. **Reducer evolution regressions** — the join-advance change touches the engine's driving logic; mitigated by keeping every existing reducer/e2e test green unmodified plus dedicated new unit coverage before the pipeline config changes.
3. **Render duration/size** — long clips mean long ffmpeg runs and multi-MB temp files; heartbeat + handle_timeout bound the time, per-task temp dirs bound the space (cleaned on exit), and CRF/preset keep outputs modest. Documented in README.
4. **Partial-render workflows** (decision #5): a stuck-RUNNING workflow with a DEAD task is intentional and observable; the future control-plane increment adds workflow-level policy. Recorded as a known posture, not a bug.
