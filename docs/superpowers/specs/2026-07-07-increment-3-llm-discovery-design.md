# Increment 3 — LLM clip discovery + lease heartbeat

- **Status:** Approved design, pending spec review
- **Builds on:** foundation (inc 0+1) + transcription (inc 2), both merged and green (242 tests).
- **Scope:** the first paid LLM worker. `MovieAnalysis` becomes real: it reads the transcript that inc 2 produced, asks an LLM (OpenAI, `gpt-4o-mini` default) to select viral clip candidates, validates/clamps the result deterministically, and emits enriched candidate spans that `ClipDiscovery` persists as `Clip`s with `viral_score`/`emotion`/`transcript` populated. Ships the **lease heartbeat** (the never-re-pay-the-API guard) and the **repository-Protocol relocation** (deletes the import-linter whitelist). Fixes two pre-existing bugs found during design: the fenced-ack crash that kills `run_forever`, and the zero-item join deadlock.
- **Out of scope:** real video cutting (inc 4), metadata/titles (later), self-hosted model *adapters* (later — but the port is shaped so they are config-only), per-tenant provider overrides, transcript chunking (>6h media), segment-boundary snapping (deferred hardening with a named home).

This increment reuses the inc-2 AI-worker-on-API template wholesale: port → fake adapter (CI default) → real gated adapter → secrets via env → resilience mapping at the adapter boundary → worker idempotency.

---

## 1. Locked decisions

| # | Decision | Choice |
|---|---|---|
| 1 | Lease heartbeat | **Included.** `extend_lease` on SQLite (Postgres's existing one gets its first coverage) + a runner heartbeat, so a lease can never be reclaimed mid-paid-call. |
| 2 | LLM provider/model | OpenAI, default `openai_model="gpt-4o-mini"`, key = `OPENAI_API_KEY` (same env as STT). All config knobs. |
| 3 | Clip rules | Config-enforced: `min_clip_s=15`, `max_clip_s=60`, `max_clips=8`. LLM instructed AND worker post-validates deterministically. |
| 4 | Span payload | `start, end, viral_score (0..1), emotion, excerpt`. A one-line `reason` per candidate goes to `movie.meta["analysis"]` only — never on `Clip` or the event. No titles (metadata worker's job, later). |
| 5 | Zero valid spans | **DLQ** (worker raises; movie stays `TRANSCRIBED`; operator sees it). The reducer zero-join guard ships anyway, so flipping to complete-with-zero-clips later is a one-line worker change. The domain deliberately does NOT forbid empty spans. |
| 6 | Excerpts | Derived by the worker from overlapping transcript segments — the LLM never writes excerpts (kills hallucination, cuts output tokens). |
| 7 | Span addressing | LLM returns **raw seconds** (visible in the prompt as `[start-end]` per segment). Segment-index citation rejected: index arithmetic errors produce well-formed-but-wrong clips undetectably; bad seconds get clamped/dropped visibly on our side. |
| 8 | Payload migration | No dual-shape shim. A legacy tuple-shaped payload fails `CandidateSpan.model_validate` loudly → DLQ. Deploy with drained queues. |

### Design verdict
Three architect proposals (port-generality-first / correctness-cost-first / pragmatic-YAGNI) were scored; **correctness-cost-first won (34/40)** as the only design with every failure path closed, grafted with: the seconds-based LLM schema and `SpanView` Protocol (YAGNI proposal), the `LlmOutputError` naming and drop-don't-pad duration policy (generality proposal), and the dual zero-span guard. Research verified against the installed OpenAI SDK 2.44: `client.chat.completions.parse(...)` is first-class (not beta) and is the adapter's call shape.

---

## 2. The `LLM` port (`src/vpipe/core/ports/llm.py`, pure)

```python
TModel = TypeVar("TModel", bound=BaseModel)

class LlmMessage(BaseModel):        # extra="forbid"
    role: Literal["system", "user", "assistant"]
    content: str

class LlmUsage(BaseModel):          # extra="forbid"
    input_tokens: int = 0
    output_tokens: int = 0

class StructuredCompletion(BaseModel, Generic[TModel]):   # extra="forbid"
    output: TModel
    usage: LlmUsage
    model: str                      # the model that actually served the call ("fake" for the fake)

class LlmProvider(ABC):
    @abstractmethod
    async def complete_structured(
        self, messages: Sequence[LlmMessage], *, schema: type[TModel],
        max_output_tokens: int | None = None, temperature: float | None = None,
    ) -> StructuredCompletion[TModel]:
        """RetryableError on transient provider failure; LlmOutputError on terminal
        output failure (refusal, content filter, truncation, schema-invalid)."""
```

- **One method.** A future plain-text task passes a one-field model; adding a second method later is non-breaking. Free-text `complete()` deliberately omitted (YAGNI).
- **`type[BaseModel]` as the schema parameter is the load-bearing choice:** OpenAI-compatible adapters hand it to `chat.completions.parse(response_format=schema)`; a genuinely incompatible backend self-implements (inject `schema.model_json_schema()` into the prompt, `model_validate_json`, one bounded self-retry).
- **`usage` + `model` on the return** — per-movie spend observability is a first-class port concern; the worker logs them on every call.
- New in `core/errors.py`: `class LlmOutputError(VpipeError)` — terminal, NOT retryable (retrying a refusal or an undersized output budget re-pays for the same failure → DLQ).

### Adapters
- **`FakeLlmProvider`** (`plugins/llm_fake.py`, CI default): `FakeLlmConfig.canned: dict[str, dict]` keyed by `schema.__name__`, with a built-in default for `"ClipSelection"` (two spans: `[0,16] joy 0.9`, `[30,48] surprise 0.7` — verified coherent with FakeVideo's 90.0s duration and FakeStt's segments). Canned payloads are validated **through the caller's schema type**, so schema drift fails loudly in CI. Unknown schema name → `LlmOutputError`.
- **`OpenAiLlmProvider`** (`plugins/llm_openai.py`, gated): structural clone of `stt_openai.py`. `OpenAiLlmConfig{api_key, model="gpt-4o-mini", base_url=None, temperature=0.0, max_output_tokens=1500, timeout_s=120.0, sdk_max_retries=2}`. Calls `chat.completions.parse`. Mapping: `RateLimitError/APITimeoutError/InternalServerError/APIConnectionError → RetryableError`; `LengthFinishReasonError/ContentFilterFinishReasonError → LlmOutputError` (OpenAIError subclasses, NOT APIError — must be caught explicitly); `msg.refusal` set or `msg.parsed is None` → `LlmOutputError` (the refusal channel does not raise in SDK 2.x); everything else (BadRequest/auth) falls through terminal → DLQ. Factory raises on empty `api_key`.
- **Self-hosted future:** vLLM/Ollama serve OpenAI-compatible structured output → `OpenAiLlmProvider` with `base_url` set + dummy key, registered as `(LLM, "vllm")`. Config-only; zero port changes.

---

## 3. Discovery logic (`src/vpipe/contexts/movies/analysis.py`, new pure module)

Owns the LLM output schema, prompt builder, token guard, and validation. The worker is thin orchestration. Imports: stdlib + pydantic + `vpipe.core` + own-context `integration` only.

### LLM output schema (the `schema=` argument)
```python
Emotion = Literal["joy", "surprise", "anger", "sadness", "fear", "tension", "humor", "awe"]

class ClipCandidate(BaseModel):     # extra="forbid"
    start: float                    # raw seconds — bounds instructed in prompt, ENFORCED by validation
    end: float
    viral_score: float
    emotion: Emotion                # Literal→enum IS strict-mode enforced by OpenAI
    reason: str                     # one line; goes to movie.meta only

class ClipSelection(BaseModel):     # extra="forbid"
    dominant_emotion: Emotion
    candidates: list[ClipCandidate]
```
(Numeric `ge/le` and `maxItems` are NOT strict-mode enforced by OpenAI — that's exactly why the deterministic post-validation exists.)

### Prompt + token guard (pure functions)
- `build_discovery_prompt(*, title, language, duration, segments, rules) -> list[LlmMessage]` — system message states the task + rules (span length bounds, max count, non-overlap, score range, within `[0, duration]`); user message renders every segment as `[{start:.1f}-{end:.1f}] {text}`.
- `estimate_tokens(messages) = sum(len(content)) // 4` (chars/4; no tiktoken dependency).
- `guard_prompt_size(messages, *, max_input_tokens)` → `InvariantViolation` if over (terminal → DLQ, **before** any paid call). No truncation (biases against the third act), no chunking (2h dense film ≈ 20–45k tokens vs a 100k budget).

### Deterministic validation (`validate_candidates(selection, *, segments, movie_duration, rules) -> list[CandidateSpan]`)
Pure function, no RNG/clock; table-driven-testable. In order:
1. Drop non-finite values; clamp `start=max(0,start)`, `end=min(duration,end)`; drop if `end <= start` after clamping.
2. Too long → trim to `start + max_clip_s` (keep the hook). Too short → **drop** (no synthetic padding — padding manufactures content the LLM never selected).
3. Clamp `viral_score` into `[0,1]`.
4. Round start/end to 3 decimals; rank by `(-viral_score, start, end)` (total deterministic order).
5. Greedy de-overlap on half-open `[start, end)`: higher score wins; duplicates collapse.
6. Cap at `rules.max_clips`.
7. Derive excerpt per span: `" ".join(s.text for s in segments if s.start < end and s.end > start)` (may be `""`).
8. Return sorted by `start` ascending.

### The rewritten `MovieAnalysis` worker
`MovieAnalysis(rules: ClipRules, max_input_tokens: int)`, `task_type="movie_analysis"`:
1. Load movie; `status != TRANSCRIBED` → idempotent skip (log + empty result) — **precedes any LLM resolution, so a post-commit redelivery never re-pays.**
2. `TranscriptRecord` missing or `movie.duration` invalid → `InvariantViolation` (pipeline-ordering bug → DLQ).
3. Read + validate the transcript object from tenant-scoped storage.
4. Build prompt; guard size.
5. `resolve(ProviderKind.LLM)`; `complete_structured(messages, schema=ClipSelection)`. `RetryableError` propagates (runner retries; **heartbeat keeps the lease alive**); `LlmOutputError` propagates (DLQ).
6. Log `movie_analysis.llm_usage` (model, input_tokens, output_tokens).
7. `validate_candidates(...)`; log dropped count; **empty → `InvariantViolation("no valid candidate spans")`** (decision #5).
8. `movie.meta["analysis"] = {model, input_tokens, output_tokens, reasons: [...]}`.
9. `mark_analyzed({scene_count, dominant_emotion, candidate_spans: spans, language})` → `MovieAnalyzed` with enriched spans.

---

## 4. Event/payload evolution

- **`CandidateSpan`** (in `contexts/movies/integration.py` — it is published event vocabulary): `{start, end, viral_score (ge=0 le=1), emotion: str, excerpt: str}`, `extra="forbid"`. (Plain `str` emotion on the wire; the `Emotion` Literal lives at the LLM boundary only.)
- **`MovieAnalyzed`**: `candidate_spans: list[CandidateSpan]` (was `list[tuple[float,float]]`), `schema_version: int = 2`. Breaking change; no external consumers; documented in the commit.
- **`Movie.mark_analyzed`**: replace the current `[tuple(span) for span in ...]` (which would silently coerce a dict into a tuple of its **keys** — a real latent bug) with guard-first `CandidateSpan.model_validate(s)` per span inside the existing try/except → `InvariantViolation` before any transition. Accepts both instances and dicts. **No non-empty guard in the domain** (keeps the zero-clip-completion policy open).
- **Reducer (`core/pipeline.py`)**: the join seeding (`len(payload.get(join_count_from) or [])`) is shape-agnostic — no happy-path change. **One addition** in `_dispatch`: if the join source list is empty → `Complete(result={"clip_ids": []})` instead of dispatching a stage that can never join (closes a real deadlock: today an empty `candidate_spans` leaves the workflow RUNNING forever). Defense-in-depth only, since the worker DLQs empty results.
- **`ClipDiscovery`**: parse `task.payload["candidate_spans"]` via `CandidateSpan.model_validate` (stale tuple shape fails loudly → DLQ); pass spans to the use-case.
- **`DiscoverClips`** (`clips/application.py`): `execute(uow, movie: MovieView, spans: Sequence[SpanView])` where `SpanView` is a Protocol (`start/end/viral_score/emotion/excerpt`) following the existing `MovieView` precedent — no duplicate pydantic model. Dedup key stays `(start, end)`; the `end > movie.duration` defense stays (upstream clamps, so a hit means forged/legacy payload → loud DLQ). Clips built with `viral_score=s.viral_score, emotion=s.emotion, transcript=s.excerpt or None`.
- **`Clip.discover`** gains kwarg `transcript: str | None = None`, passed at construction **before** the `ClipDiscovered` event is built (post-hoc assignment would emit a stale event). `ClipDiscovered` itself unchanged.

---

## 5. Lease heartbeat

### `SqliteTaskQueue.extend_lease` (mirrors the fenced ack/nack exactly)
Row lookup; `status != LEASED or lease_token mismatch → InvariantViolation`; else `lease_expires_at = now + by` (**absolute** renewal, matching Postgres; idempotent under duplicate beats). Expired-but-unreclaimed leases extend successfully — deliberate: reclamation is lazy inside `dequeue`; SQLite's single writer serializes extend-vs-reclaim. `PostgresTaskQueue.extend_lease` already exists and is correct — it gets its **first** test coverage via the shared contract.

### Runner heartbeat (`core/runner.py`)
- Ctor gains `heartbeat_every: timedelta | None = None` (effective: `max(lease/3, 1s)`) and `handle_timeout: timedelta = 15min`.
- Plain `asyncio.create_task` + `try/finally` — **never TaskGroup** (an ExceptionGroup would break the runner's `except RetryableError` dispatch, and a heartbeat bug must never cancel a paid in-flight call).
- Heartbeat loop: sleep-first (lease is fresh at claim); `extend_lease(...)` each tick; on `InvariantViolation` (lease reclaimed elsewhere) → log `task.lease.lost`, stop beating, **do NOT cancel handle**; on any other exception → log and beat again next tick.
- Coverage: heartbeat starts **after** the dedup fast-path and runs through handle **and** stage+commit (commit can stall on the SQLite write lock). `finally: hb.cancel(); await hb` — no orphan tasks.
- `async with asyncio.timeout(handle_timeout)` around `handle()`: a hung call whose faithful heartbeat would pin a zombie lease forever instead surfaces as a retryable nack. 15min > worst-case SDK in-flight (120s × 3 attempts + backoff ≈ 7min) — no spurious timeouts.
- **Lost-lease semantics: log-and-continue.** The API money is already spent; cancelling refunds nothing and guarantees the other delivery re-pays. Commit-precedes-ack + the processed-tasks marker + fenced ack make whichever delivery commits first win; the loser dedup-skips.
- **Fenced-ack fix (pre-existing bug):** `_safe_ack`/`_safe_nack` wrappers catch `InvariantViolation` → `task.ack.fenced` warning instead of crashing `run_forever`. Applied to the dedup fast-path ack too.

### Contract tests (both queues, via the existing shared driver)
1. extend prolongs (past original expiry → not reclaimed; past extended → reclaimed, attempt+1, fresh token); 2. wrong token rejected (expiry unchanged); 3. extend after reclaim rejected; 4. extend on terminal task rejected; 5. expired-but-unreclaimed extend succeeds (pins lazy-reclaim semantics).

### Sizing
`lease=60s`, beat every `lease/3=20s` (two missed beats of slack); crash recovery stays ≤60s while a live worker holds the lease through a minutes-long paid call. One global knob set (`Settings.workers`); per-worker overrides are YAGNI at 4 workers.

---

## 6. Repository-Protocol relocation (deletes the whitelist)

Grep-verified: nothing outside `core/ports/repository.py` imports the entity Protocols (consumers use `UnitOfWork`; concrete repos never name them — structural typing composes).

1. **New `contexts/movies/repository.py`** (pure): `MovieRepository`, `TranscriptRepository` (moved verbatim; plain runtime imports of own-context domain types), plus `MoviesUnitOfWork(UnitOfWork, Protocol)` with `movies`/`transcripts`.
2. **New `contexts/clips/repository.py`** (pure): `ClipRepository`, plus `ClipsUnitOfWork(UnitOfWork, Protocol)` with `clips` — `DiscoverClips.execute` types its `uow` with this (ISP: clips declares exactly the persistence surface it consumes).
3. **`core/ports/repository.py` keeps** `Repository[T]`, `ProcessedTaskRepository`, and a **narrowed** `UnitOfWork` (`tenant, processed_tasks, session, __aenter__/__aexit__, commit, rollback, add_event`) — the `movies`/`clips`/`transcripts` attributes and both TYPE_CHECKING context imports are **deleted** (removing them is the only way the whitelist actually dies). The `AsyncSession` TYPE_CHECKING import stays.
4. **New `workers/uow.py`**: `PipelineUnitOfWork(MoviesUnitOfWork, ClipsUnitOfWork, Protocol)` — annotation target for cross-context workers. `WorkerContext.uow` stays typed as core `UnitOfWork` (no mypy gate exists; concrete `SqlAlchemyUnitOfWork` satisfies everything structurally).
5. **pyproject:** delete BOTH `ignore_imports` blocks + the explanatory NOTE; add `vpipe.plugins.llm_openai` to the adapters-only-in-composition contract. `lint-imports` green with **zero whitelist** is part of the DoD.

---

## 7. Config & composition

```python
class LlmSettings(BaseModel):
    provider: Literal["fake", "openai"] = "fake"
    openai_model: str = "gpt-4o-mini"
    openai_api_key: str | None = Field(default_factory=lambda: os.environ.get("OPENAI_API_KEY"))
    temperature: float = 0.0
    max_output_tokens: int = 1500
    max_input_tokens: int = 100_000
    timeout_s: float = 120.0
    sdk_max_retries: int = 2

class ClipRulesSettings(BaseModel):
    min_clip_s: float = 15.0
    max_clip_s: float = 60.0
    max_clips: int = 8

class WorkerRuntimeSettings(BaseModel):
    lease_s: float = 60.0
    heartbeat_every_s: float | None = None    # None -> lease/3
    handle_timeout_s: float = 900.0
```
- Registry: `LLM_FACTORIES = [FakeLlmFactory(), OpenAiLlmFactory()]`; container `_llm_default(settings)` mirrors `_stt_default` (lazy import; empty-key guard). `build_worker_registry` constructs `MovieAnalysis(rules=..., max_input_tokens=...)` from settings. CLI passes `lease/heartbeat/handle_timeout` from `Settings.workers` into `WorkerRunner`.
- YAML: `base.yaml` adds `llm: {provider: fake}` + explicit `clip_rules`; `docker.yaml` adds `llm: {provider: openai, openai_model: gpt-4o-mini}`. Key env-only, never in YAML.
- Known nit (unchanged, re-noted): `ConfiguredResolver` caches the default config and ignores name overrides — becomes load-bearing only when two LLM providers must coexist per-tenant; that is the trigger to fix it.

---

## 8. Test strategy

1. **Unit — pure selection** (table-driven over `validate_candidates`): clamps, drops (incl. spans that become too short only *after* clamping — pins clamp-before-drop ordering), score clamps, dedup/overlap with deterministic tie-break, cap-by-score-not-input-order, excerpt derivation (incl. `""`), output ordering, empty → `[]`, shuffled-input determinism. Plus token guard + prompt rendering.
2. **Unit — adapters:** FakeLlm (validated completion, unknown-schema error, config override); OpenAiLlm with mocked SDK (4 retryables → `RetryableError`; BadRequest/auth terminal; Length/ContentFilter → `LlmOutputError`; refusal/parsed-None → `LlmOutputError`; usage populated; knob pass-through; empty-key factory rejection).
3. **Unit — domain/reducer/use-case:** `mark_analyzed` accepts dicts AND instances, malformed span → guard-first failure (status unchanged); `schema_version=2` registry round-trip; reducer zero-join → immediate `Complete` with no dispatch; `DiscoverClips` persists score/emotion/transcript, `excerpt="" → transcript=None`, `(start,end)` dedup; `Clip.discover(transcript=...)` reaches both clip AND event (regression against the stale-event trap).
4. **Unit — worker:** happy path (enriched spans, worker-derived excerpts, `meta["analysis"]`); idempotent skip **without resolving the LLM provider** (call-counting stub — the never-re-pay guarantee); missing record/duration → terminal; retryable/terminal propagation; over-budget prompt fails **before** any LLM call; all-invalid → "no valid candidate spans".
5. **Unit — heartbeat** (real small intervals; assert ≥N beats, never exact): repeated extends with correct token; no orphan/no beats after completion on all paths; lost lease → beating stops, handle completes, commit lands, fenced-ack warning, `run_once` returns normally; transient extend error → loop continues; fenced nack doesn't crash; `handle_timeout` → retryable nack.
6. **Contract:** the 5 `extend_lease` scenarios × both queues (SQLite CI; Postgres docker-gated) — closes the untested `PostgresTaskQueue.extend_lease` gap.
7. **E2E (fakes, CI):** slice → COMPLETED with exactly 2 clips — clip 1 `[0,16] 0.9 joy` with transcript == the full fake STT text; clip 2 `[30,48] 0.7 surprise` with `transcript=None` (asserted honestly); `meta["analysis"]["reasons"]` present; tenant-scoped; one correlation id. Variant: FakeLlm canned `candidates: []` → worker DLQs, movie stays `TRANSCRIBED` (pins decision #5).
8. **Gated real** (`VPIPE_OPENAI=1` + key): one cheap call on a ~10-segment synthetic transcript; assert schema/bounds only, never exact content.

**DoD additionally:** full suite green; ruff clean; `lint-imports` green with **zero** `ignore_imports`.

---

## 9. Risks

1. **Payload flag-day:** in-flight tuple-shaped `movie.analyzed`/`clip_discovery` state at deploy fails loudly → DLQ. Deploy with drained queues (cheap on a single-node monolith). Dual-shape tolerance deliberately rejected (legacy tuples carry no score/emotion/excerpt — inventing them would silently corrupt clips).
2. **Zero-valid-spans is a product outcome treated as an operational failure** (decision #5, deliberate): expect DLQ entries that are content judgments during this phase; the reducer guard makes the policy flip a one-liner later.
3. **Heartbeat liveness inversion + test flake:** a wedged non-API await now holds its lease indefinitely → bounded by `handle_timeout` (retryable nack); SQLite writer-contention beat failures → two-missed-beats slack + absolute renewal + fenced wrappers; heartbeat tests ride real sleep → generous ratios, ≥N assertions.

## 10. What later increments inherit
- Inc 4 (FFmpeg cut/render) extends the existing `VideoProcessor` port; clips now carry scores to rank what gets rendered first.
- Metadata/translation workers reuse `LlmProvider.complete_structured` with their own schemas — no port change.
- Self-hosted models: `base_url` + factory registration — config only.
- Per-movie spend: `LlmUsage` is already on every call's return + log line; a metrics sink can aggregate later without port changes.
