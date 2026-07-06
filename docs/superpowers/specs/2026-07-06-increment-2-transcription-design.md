# Increment 2 — Transcription (real ingestion → FFmpeg audio → OpenAI STT)

- **Status:** Approved design, pending spec review
- **Builds on:** the merged foundation (increment 0+1) — six seams, multi-tenant persistence, config-driven pipeline, the running vertical slice.
- **Scope:** introduce the first real media + the first external-API worker. A real video enters object storage → FFmpeg extracts its audio → OpenAI transcribes it → a `Transcript` is persisted → the workflow continues. Establishes the `VIDEO` and `STT` plugin ports, each with a dev **fake adapter** (default, deterministic, offline) and a **real adapter** (gated integration).
- **Out of scope:** LLM clip discovery (increment 3 — consumes this transcript), real video cutting/rendering (increment 4), subtitles burn-in, branding, publishing. Full `VideoProcessor` cut/render lands in inc 4 behind the same port.

This increment is the **reusable template** for every future AI-on-API worker (metadata, translation, self-hosted models): a provider *port*, a dev fake adapter as the CI default, a real API/tool adapter behind a gate, secrets via config, and resilience mapping at the boundary.

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | First AI increment | Transcription (STT), STT-first so discovery (inc 3) works for any source. |
| 2 | Media ingestion | Real video enters object storage; **FFmpeg extracts the audio** before STT (brings the `VIDEO` port forward from inc 4). |
| 3 | STT provider | **OpenAI** audio transcription (`whisper-1` / `gpt-4o-transcribe`) — one vendor/key for STT now + LLM in inc 3. |
| 4 | Transcript storage | Payload stored as an **object** (`transcripts/{movie_id}.json`); a lightweight **`TranscriptRecord`** row is the DB source-of-truth that "a transcript exists". |
| 5 | Movie lifecycle | Add **`TRANSCRIBED`** between `SCANNED` and `ANALYZED` (forward-only preserved). |
| 6 | CI default | `fake`/`fake` adapters — deterministic, offline, free; the whole e2e slice stays green in CI. Real `ffmpeg`/`openai` are opt-in gated. |
| 7 | Provider strategy | API adapter now; a self-hosted adapter (local Whisper) slots behind the SAME `STT` port in a later increment — zero worker change. |

---

## 2. New ports (`src/vpipe/core/ports/`)

Pure ABCs, no infra imports, consistent with the existing seams. `ObjectRef` is reused from `storage.py`.

### 2.1 `video.py` — `VideoProcessor` (`VIDEO`)
```python
@dataclass(frozen=True, slots=True)
class MediaInfo:
    duration: float                 # seconds
    has_audio: bool
    container: str | None = None
    video_codec: str | None = None
    audio_codec: str | None = None

class VideoProcessor(ABC):
    @abstractmethod
    async def probe(self, ref: ObjectRef) -> MediaInfo: ...
    @abstractmethod
    async def extract_audio(self, src: ObjectRef, dst: ObjectRef, *, fmt: str = "mp3") -> ObjectRef: ...
    # cut(src, dst, *, start, end, ...) / render(...) added in inc 4 behind THIS port
```
- Shaped for the hard real adapter (streaming/large files); the inc-2 subset is `probe` + `extract_audio`.
- **Adapters:** `FakeVideoProcessor` (canned `MediaInfo`; writes a small canned audio blob to `dst`) · `FfmpegVideoProcessor` (real `ffprobe` for `probe`, `ffmpeg` for `extract_audio`, via `asyncio.create_subprocess_exec` — no shell).

### 2.2 `stt.py` — `SpeechToText` (`STT`)
```python
class TranscriptSegment(BaseModel):
    start: float                    # seconds
    end: float
    text: str

class Transcript(BaseModel):
    language: str
    text: str                       # full concatenated text
    segments: list[TranscriptSegment]

class SpeechToText(ABC):
    @abstractmethod
    async def transcribe(self, audio_ref: ObjectRef, *, language: str | None = None) -> Transcript: ...
```
- **Adapters:** `FakeSttProvider` (deterministic canned transcript, derived from the audio ref so tests are stable) · `OpenAiSttProvider` (OpenAI audio transcription; `verbose_json`/segments; model + key from config).

Both ports register their factories the same way `StorageProvider` does (`PluginFactory`, `kind=VIDEO|STT`, `name=fake|ffmpeg|openai`).

---

## 3. Adapters, config & secrets

- **Registry** (`composition/registry.py`) gains `VIDEO_FACTORIES` and `STT_FACTORIES` (or extends `STORAGE_FACTORIES` into a per-kind map). `_provider_default` resolves `video.provider ∈ {fake, ffmpeg}` and `stt.provider ∈ {fake, openai}` the way storage resolves `local_fs|minio`.
- **`Settings`** gains `video.provider`, `stt.provider`, `stt.openai.model`, and the OpenAI credential. `local.yaml` → `video: fake`, `stt: fake`. `docker.yaml` (or a new `real`/env overlay) → `video: ffmpeg`, `stt: openai`.
- **Secrets:** `OPENAI_API_KEY` only via env / pydantic-settings secret source (never a committed literal). `OpenAiSttProvider`'s factory raises `ProviderNotFound`/`InvariantViolation` if selected without a key. `.env.example` documents the knobs; `.gitignore` already covers secrets.
- **import-linter:** add `vpipe.plugins.video_ffmpeg` and `vpipe.plugins.stt_openai` to the existing "realistic adapters named only by composition" forbidden contract.

---

## 4. Domain + persistence

- **`MovieStatus`** gains `TRANSCRIBED`; transitions become forward-only `REGISTERED → SCANNED → TRANSCRIBED → ANALYZED → FAILED`. New mutator `Movie.mark_transcribed(transcript_ref, language, segment_count)` (guard-first, records the event) mirroring `mark_scanned`/`mark_analyzed`.
- **Event** `TranscriptGenerated` (event_type `transcript.generated`, `@register`ed in `movies/integration.py`): payload `movie_id, transcript_ref (bucket+key), language, segment_count`.
- **`TranscriptRecordORM`** (movies context, `TenantMixin`+`TimestampMixin`, `__tablename__="transcripts"`): `id, tenant_id, movie_id (FK), language, segment_count, bucket, key, created_at`; `UNIQUE(tenant_id, movie_id)` (one current transcript per movie). A `TranscriptRepository` (tenant-scoped, same discipline as movies/clips) with `add`, `get_for_movie(movie_id)`.
- The **transcript payload** (the `Transcript` model, JSON) is written to object storage at `transcripts/{movie_id}.json` via the (tenant-scoped) storage provider — large, belongs in object storage, not a row.
- **Migration `0002`:** create the `transcripts` table; extend the drift-guard `CORE_TABLES` to include it. (`MovieStatus` is a `String` column via `native_enum=False`, so the new `TRANSCRIBED` value needs no column migration.)

---

## 5. Workers + pipeline

- **`LibraryScanner` becomes real-ish:** calls `ctx.resolver.resolve(VIDEO).probe(source_ref)` for the real `duration` (and `has_audio`), replacing the stub duration. Fake in CI, real `ffprobe` gated. Keeps the existing idempotency guard.
- **New `Transcription` worker** (`task_type="transcription"`, `workers/transcription.py`):
  1. reload `Movie` via `task.entity_id`; **idempotency:** if `status` is already `TRANSCRIBED` (or a `TranscriptRecord` exists), return empty `WorkerResult` (do NOT re-pay the API);
  2. `video.extract_audio(source_ref → audio_ref)` (audio_ref = a temp/derived key, tenant-scoped);
  3. `transcript = stt.transcribe(audio_ref, language=movie.language or None)`;
  4. write `transcript.model_dump_json()` to storage at `transcripts/{movie_id}.json` → `transcript_ref`;
  5. `uow.transcripts.add(TranscriptRecord(...))`; `movie.mark_transcribed(transcript_ref, language, segment_count)`; `uow.movies.update(movie)`;
  6. return `WorkerResult(events=movie.pull_events())` (i.e. `TranscriptGenerated`). The runner commits state+object-ref+event atomically then acks.
- **Pipeline** `config/pipelines/clip_pipeline.yaml` gains a `transcription` stage between `library_scanner` and `movie_analysis`:
  `movie.added → library_scanner (on movie.scanned) → transcription (on transcript.generated) → movie_analysis (on movie.analyzed) → clip_discovery (on clip.discovered, join) → COMPLETED`.
  This is the first proof of *"new stage = config only"* on a real stage — add the YAML stage + register the worker, no engine change.
- `MovieAnalysis`/`ClipDiscovery` stay stubs; inc 3 swaps `MovieAnalysis` for the LLM that reads this transcript.

---

## 6. Cross-cutting principles for API workers (the template)

- **Resilience mapping (at the adapter boundary):** transient provider failures (HTTP 429/5xx, timeouts, connection errors) → `RetryableError` (runner retries with backoff); terminal failures (400/401/unsupported-format/too-large) → plain exception (runner → DLQ, no wasteful retry).
- **Long operations:** STT can take many seconds. Give the transcription task a generous lease and implement the deferred `TaskQueue.extend_lease` so a slow transcription can heartbeat its lease instead of being reclaimed mid-call.
- **Idempotency / cost:** the worker skips if a transcript already exists — so a redelivery never re-calls (and re-pays) OpenAI. The runner's dedup marker covers same-task redelivery; the status/record guard covers cross-delivery.
- **Observability:** each provider call logs `provider, model, audio_seconds, latency_ms, segment_count` (structured). Token/cost accounting into the Knowledge Base is a later increment.
- **Secrets:** keys only via env/secret sources; real adapter refuses to construct without one; fakes used wherever no key is set.

---

## 7. Test strategy

- **Unit (offline, the bulk):** `Transcription` worker on `FakeVideoProcessor`+`FakeSttProvider` — asserts audio extracted, transcript object written to (fake/local-FS) storage, `TranscriptRecord` persisted, movie `TRANSCRIBED`, `TranscriptGenerated` emitted with the ref, and **idempotent on redelivery** (already-`TRANSCRIBED` → no events, no provider calls — assert the fakes were not invoked). `Movie.mark_transcribed` transition guards. Resilience: a fake that raises a transient error → `RetryableError` surfaces (runner would retry); a terminal error → DLQ path.
- **Integration (local, fakes):** the transcription stage wired into the pipeline via config; **e2e slice extended** — `POST /movies → … → transcription → … → COMPLETED`, with the transcript object present in local-FS storage and the `TranscriptRecord` row present. Cross-tenant: transcript object + record scoped to the tenant.
- **Gated integration (opt-in, real):**
  - `FfmpegVideoProcessor`: real `ffprobe` + audio extraction on a tiny committed sample clip — runs only when `ffmpeg` is on PATH (`VPIPE_FFMPEG=1`).
  - `OpenAiSttProvider`: real transcription of a tiny committed sample audio — runs only with `OPENAI_API_KEY` set (`VPIPE_OPENAI=1`); asserts a non-empty transcript with plausible segments.
- **Migration:** `alembic upgrade head` builds `transcripts`; drift-guard column-locks it.
- The default `pytest` run (no ffmpeg, no key) stays fully green; the real adapters skip exactly like the docker tests.

---

## 8. Definition of done

- `VIDEO` + `STT` ports in `core/ports/`, each with a `fake` and a real (`ffmpeg`/`openai`) adapter; registry + config knobs; `OPENAI_API_KEY` via secrets.
- `TRANSCRIBED` status + `mark_transcribed` + `TranscriptGenerated`; `TranscriptRecordORM`/repo; transcript payload stored as a tenant-scoped object; migration `0002` + drift-guard update.
- `LibraryScanner` uses real `probe` (fake in CI); new `Transcription` worker (idempotent, resilient).
- `clip_pipeline.yaml` gains the `transcription` stage (config-only); e2e slice reaches `COMPLETED` with a transcript, on fakes, in CI.
- Gated real tests for ffmpeg + OpenAI; import-linter contract extended; README + `.env.example` document the OpenAI key and the real profile.
- Multi-tenant scoping holds for transcript objects + records (a cross-tenant test).

---

## 9. Risks

1. **Real media absent / ffmpeg unavailable** → `fake` is the CI default; real gated on ffmpeg presence. A tiny sample clip is committed for the gated test only.
2. **OpenAI cost / latency / rate-limits / nondeterminism** → fakes for all default tests; resilience mapping (retry transient, DLQ terminal); worker idempotency prevents re-paying on redelivery; real tests opt-in.
3. **Large transcripts** → stored as objects, not inline rows; the DB row holds only metadata + ref.
4. **Secret leakage** → keys only via env/secret sources; adapter refuses to construct without one; nothing committed; `.env.example` shows placeholders.
5. **Lease expiry during slow STT** → generous lease + implement `extend_lease` heartbeat so the task isn't reclaimed mid-transcription.

---

## 10. What increment 3 inherits from this

Inc 3 (LLM clip discovery, OpenAI) reuses this template wholesale: a new `LLM` port + `fake`/`openai` adapters, the same secret/gating/resilience/idempotency machinery, and it reads the `TranscriptRecord` → transcript object produced here to replace the stub `MovieAnalysis` with real viral-span selection. The self-hosted models the roadmap defers are then just additional adapters (`stt=local_whisper`, `llm=vllm`) behind these same ports.
