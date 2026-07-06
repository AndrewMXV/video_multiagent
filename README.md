# vpipe — AI Media Processing Platform (Foundation)

A multi-tenant, event-driven media-processing platform, built as a single
installable Python package with clean seams for the workers, providers, and
pipelines that will be added in later increments. This repository is the
**foundation increment (0 + 1)**: the full architectural skeleton — six
plugin-style ports (event bus, task queue, workflow engine, repository/unit-of-
work, plugin registry, storage), the transactional-outbox + `WorkerRunner`
control plane, a multi-tenant schema, and a config-driven `PipelineConfig` —
plus **one thin vertical slice** wired end-to-end through it:

```
MovieAdded → LibraryScanner → Transcription → MovieAnalysis (stub) → ClipDiscovery (stub) → ClipDiscovered
```

Only 4 of the eventual ~18 workers exist — every external capability sits
behind a port (`core/ports/`), so the remaining workers and providers drop in
against stable seams without touching this code. The same builder
(`build_container`) wires the FastAPI app, every CLI process, and the tests —
no business code branches on environment, and the **entire stack swaps between
a local, Docker-free run and a realistic Postgres/Redis/MinIO run via one
environment variable**, `APP_PROFILE`.

**Increment 2** adds the `Transcription` worker: `LibraryScanner` now probes
real media and `Transcription` extracts its audio and transcribes it, behind
two new ports, `VideoProcessor` and `SpeechToText`. Both ship an offline fake
(used everywhere in CI) plus a realistic adapter — FFmpeg (`ffmpeg`/`ffprobe`
subprocesses) and OpenAI's audio-transcription API — selected the same way as
every other seam; see [Video/STT providers](#videostt-providers-video--speech-to-text)
below.

> Full architecture, seam definitions, and rationale:
> [`docs/superpowers/specs/2026-07-05-media-platform-foundation-design.md`](docs/superpowers/specs/2026-07-05-media-platform-foundation-design.md)
> (increment 2 — transcription — adds
> [`docs/superpowers/specs/2026-07-06-increment-2-transcription-design.md`](docs/superpowers/specs/2026-07-06-increment-2-transcription-design.md))

---

## Requirements

- Python **3.12+**
- (Docker path only) Docker + Docker Compose
- (Real `ffmpeg` VIDEO provider / its gated test only) `ffmpeg` + `ffprobe` on `PATH`
- (Real `openai` STT provider / its gated test only) an `OPENAI_API_KEY`

None of these are needed for the default local run or `pytest -q`: both the
VIDEO and STT ports default to a deterministic offline fake everywhere except
the `docker` profile (see [Video/STT providers](#videostt-providers-video--speech-to-text)).

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"      # installs the `vpipe` package + dev/test deps
```

This installs the `vpipe` console script (a Typer app, see `pyproject.toml`
`[project.scripts]`). Run `vpipe --help` to see it; every command below is
equivalent to `python -m vpipe.interfaces.cli <cmd>`.

---

## Quickstart — local profile (no Docker)

The local profile uses **SQLite + an in-memory event bus + local-filesystem
storage**; it runs anywhere with no external services. `APP_PROFILE` selects
which `config/{profile}.yaml` is layered over `config/base.yaml`.

```bash
export APP_PROFILE=local

vpipe migrate      # apply Alembic migrations to ./local.db (creates all tables)
vpipe seed         # create the default tenant (idempotent; slug="default")
```

Then, in **separate terminals** (each with `APP_PROFILE=local` exported), start
the control-plane loops and the four slice workers — each runs forever until
you stop it:

```bash
vpipe run-relay                      # OutboxRelay: publishes staged outbox rows to the bus
vpipe run-engine                     # subscribes the workflow engine to the bus, advances state
vpipe run-worker library_scanner     # probes the source via the VIDEO port, emits movie.scanned
vpipe run-worker transcription       # extracts audio + transcribes (VIDEO+STT), emits transcript.generated
vpipe run-worker movie_analysis      # stub analysis, emits movie.analyzed
vpipe run-worker clip_discovery      # discovers clips per candidate span, emits clip.discovered
```

Finally, serve the API in another terminal:

```bash
uvicorn vpipe.interfaces.main:app --reload
```

Register a movie. `X-Tenant-ID` is optional locally — the API auto-seeds and
falls back to the same default tenant `vpipe seed` creates, so you can omit it
for a quick local check (pass it explicitly to address a specific tenant):

```bash
curl -sS -X POST http://127.0.0.1:8000/movies \
  -H 'Content-Type: application/json' \
  -d '{"title":"Demo","source_path":"library/demo.mp4","source":"library","language":"en"}'
# -> {"movie_id": "<uuid>"}
```

> Note: `POST /movies` only registers the row. The pipeline's first worker
> (`library_scanner`) reads the media object at `source_path` from object
> storage, so the workflow completes only if that object already exists there.
> For a self-contained local run, prefer `vpipe ingest` below — it uploads the
> file **and** registers the movie in one step.

Ingest a local media file directly — `vpipe ingest` streams the file into
object storage under the media bucket and registers it as a movie in one step
(defaults to the seeded tenant; pass `--tenant <uuid>` to target another):

```bash
vpipe ingest ./sample.mp4 --title "Demo" --source local_fs --language en
# -> ingested movie <uuid> (source_path=<uuid>/sample.mp4)
```

Poll the workflow until it completes (`workflow_id` is always `movie:<movie_id>`):

```bash
curl -sS http://127.0.0.1:8000/workflows/movie:<movie_id>
# -> {"workflow_id":"movie:<uuid>","tenant_id":"<uuid>","status":"completed",
#     "current_step":"clip_discovery","state":{...},"result":{"clip_ids":["<uuid>","<uuid>"]},"error":null}
```

When `status` is `"completed"`, the movie has advanced
`REGISTERED → SCANNED → TRANSCRIBED → ANALYZED`, two clips are `DISCOVERED` (from the two
stub candidate spans), and every dispatched task is `SUCCEEDED` — the whole
run is reconstructable from the one `correlation_id` threaded through
structlog and the `movies`/`clips`/`tasks`/`workflow_instances` tables. See
design spec §8 for the exact step-by-step trace.

---

## Quickstart — docker profile (Postgres + Redis + MinIO)

The docker profile swaps in the **realistic adapters** behind the same ports —
no business code changes, only the `APP_PROFILE` value and `docker-compose.yml`
being up.

```bash
docker compose up -d                 # postgres + redis + minio (see docker-compose.yml)
export APP_PROFILE=docker

vpipe migrate
vpipe seed
```

Then, exactly as in the local profile, in separate terminals:

```bash
vpipe run-relay
vpipe run-engine
vpipe run-worker library_scanner
vpipe run-worker transcription
vpipe run-worker movie_analysis
vpipe run-worker clip_discovery
uvicorn vpipe.interfaces.main:app
```

The `curl` calls and workflow polling above are identical under either
profile.

### Local ↔ docker swap, in one table

| Seam        | `APP_PROFILE=local` (`config/local.yaml`) | `APP_PROFILE=docker` (`config/docker.yaml`) |
|-------------|--------------------------------------------|----------------------------------------------|
| Database    | `sqlite+aiosqlite:///./local.db`            | `postgresql+asyncpg://vpipe:vpipe@localhost:5432/vpipe` |
| Event bus   | in-memory (`memory`)                        | Redis Streams (`redis`)                       |
| Task queue  | SQLite (`BEGIN IMMEDIATE`)                  | Postgres (`FOR UPDATE SKIP LOCKED`)           |
| Workflow    | state machine                               | state machine (Temporal is a future one-knob flip) |
| Storage     | local-FS (`./storage/local`)                | MinIO                                          |
| Video (probe/extract-audio) | fake (`fake`, deterministic stub) | FFmpeg (`ffmpeg`, real `ffprobe`/`ffmpeg` subprocesses) |
| STT (transcribe)            | fake (`fake`, deterministic stub) | OpenAI (`openai`, real Whisper API call)      |

The swap is driven entirely by string knobs in `config/{profile}.yaml` (layered
over `config/base.yaml`), read once by `load_settings()` / `build_container(settings)`.
See design spec §9.

### Video/STT providers (`VIDEO` / `SpeechToText`)

`config/{profile}.yaml` selects a provider per port, exactly like storage/event
bus/task queue:

```yaml
video:
  provider: ffmpeg        # fake | ffmpeg
stt:
  provider: openai         # fake | openai
  openai_model: whisper-1
```

- **`fake`** (`config/local.yaml`, `config/base.yaml`): deterministic, offline,
  no external binary or network call — what CI and the local profile use.
- **`ffmpeg`** (`config/docker.yaml`): `FfmpegVideoProcessor` (`src/vpipe/plugins/video_ffmpeg.py`)
  shells out to `ffprobe`/`ffmpeg` via `asyncio.create_subprocess_exec` (never
  `shell=True`) to probe duration/streams and extract the audio track.
  Requires `ffmpeg`/`ffprobe` on `PATH`.
- **`openai`** (`config/docker.yaml`): `OpenAiSttProvider` (`src/vpipe/plugins/stt_openai.py`)
  calls `AsyncOpenAI().audio.transcriptions.create(..., response_format="verbose_json")`.
  Requires `OPENAI_API_KEY` — set it in `.env` (see `.env.example`) or export it
  directly; the container raises `InvariantViolation` at first use if it's empty.

Both real adapters map transient failures (timeouts, rate limits, 5xx,
connection drops) to `RetryableError` so the `WorkerRunner` backs off and
retries instead of dead-lettering; a bad request/auth failure is terminal.

---

## Tests

```bash
# whole suite (242 passed, 6 skipped as of this increment — see below)
.venv/bin/python -m pytest -q

# by tier
.venv/bin/python -m pytest tests/unit -q          # domain invariants, reducer fan-out, retry math
.venv/bin/python -m pytest tests/integration -q   # queue/repo/outbox/workflow/storage/migration contracts
.venv/bin/python -m pytest tests/e2e -q           # full slice + crash-injection + cross-tenant isolation

# architecture boundary gate (import-linter contracts in pyproject.toml)
lint-imports

# realistic-adapter integration tests (Postgres/Redis/MinIO) — opt-in, docker-gated
docker compose up -d
VPIPE_DOCKER=1 .venv/bin/python -m pytest tests/integration/test_docker_adapters.py -q

# real ffmpeg VIDEO adapter — opt-in, requires ffmpeg/ffprobe on PATH
VPIPE_FFMPEG=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q

# real OpenAI STT adapter — opt-in, requires a live API key (costs money/quota)
OPENAI_API_KEY=sk-... VPIPE_OPENAI=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q
```

Running just `pytest -q` (no Docker, no `VPIPE_FFMPEG`/`VPIPE_OPENAI`) reports
`242 passed, 6 skipped` — 4 skips are the Postgres/Redis/MinIO cases in
`tests/integration/test_docker_adapters.py` (`VPIPE_DOCKER=1` + compose stack
up), and 2 are the ffmpeg/OpenAI cases in `tests/integration/test_media_real.py`
above. "Passes only locally" is treated as **not done**: the SQLite and
Postgres `TaskQueue` contract suites, and the local-FS and MinIO
`StorageProvider` contract suites, are both first-class CI targets sharing one
contract test module each (`tests/integration/_taskqueue_contract.py`,
`tests/integration/_storage_contract.py`).

---

## Layout

```
src/vpipe/
  core/          domain-agnostic platform: ports/ (the six seams), pipeline
                 reducer, WorkerRunner, config, ids, events, tenancy, errors
  contexts/      DDD bounded contexts: movies, clips, tenants (wired into the
                 slice) + channels/publishing/compliance/analytics (schema-only
                 stubs for later increments)
  persistence/   shared SQLAlchemy infra: base, engine, unit-of-work, outbox,
                 task_store (sqlite + postgres), workflow_store
  eventbus/      in_memory.py, redis_streams.py adapters
  plugins/       plugin registry + storage adapters (local_fs, minio) +
                 VIDEO/STT adapters: offline fakes (video_fake, stt_fake) +
                 real ffmpeg/openai adapters (video_ffmpeg, stt_openai)
  workers/       the slice workers: library_scanner, transcription,
                 movie_analysis, clip_discovery (+ _template.py for the next ~15)
  composition/   the ONLY ring naming concrete adapters: container.py
                 (build_container), registry.py, workers.py
  interfaces/    api.py (FastAPI), cli.py (Typer), main.py (process entrypoint)
tests/           unit/  integration/  e2e/
config/          base.yaml, local.yaml, docker.yaml, pipelines/clip_pipeline.yaml
migrations/      Alembic history (applies to both Postgres and SQLite)
```

- **Clean Architecture:** `domain ← application ← infrastructure ← composition`.
  `core/` imports nothing from `contexts/`, `workers/`, `plugins/`,
  `composition/`, `interfaces/`, `persistence/`, or `eventbus/` — enforced in
  CI by `lint-imports` (import-linter), not convention.
- **DDD bounded contexts** never import each other except via a published
  `integration.py` — also an `lint-imports` contract.
- **Event-driven:** workers talk only through events + leased tasks, never
  worker-to-worker calls or shared mutable state.
- **Transactional outbox + Unit of Work:** state changes, outbox rows, the
  dedup marker, and follow-up tasks land in one atomic transaction. The
  `WorkerRunner` — not the worker — owns `claim → dedup → handle → stage →
  commit → ack`, and commit always precedes ack (crash-safe redelivery).
- **Multi-tenant from day one:** `tenant_id` on every table; repositories
  auto-scope by tenant and raise `CrossTenantAccess` on mismatch; storage keys
  are tenant-prefixed.
- **Config over code:** `clip_pipeline` is an ordered `PipelineConfig` loaded
  from `config/pipelines/clip_pipeline.yaml` and driven by a generic reducer —
  a new pipeline is pure config, not new engine code.

---

## Definition of done (design spec §13)

- [x] `vpipe` installable package with the module tree in spec §3;
      `pyproject.toml` carries pinned deps + `[tool.importlinter]` contracts.
- [x] All six ports live in `core/ports/` (`event_bus`, `task_queue`,
      `workflow`, `repository`, `plugins`, `storage`), each with a local and a
      realistic adapter (in-memory/Redis bus, SQLite/Postgres queue, local-FS/
      MinIO storage).
- [x] Multi-tenant schema + one Alembic migration (`migrations/versions/0001_initial.py`)
      applying to both Postgres and SQLite; `vpipe seed` creates the default
      tenant idempotently.
- [x] The vertical slice (spec §8) runs end-to-end under `APP_PROFILE=local`
      with no Docker (verified: `tests/e2e/test_slice.py`), and the same code
      path is wired for `APP_PROFILE=docker` (verified:
      `tests/integration/test_docker_adapters.py`, docker-gated).
- [x] Test tiers (spec §10) green — including cross-tenant isolation
      (`tests/e2e/test_cross_tenant.py`), crash-injection
      (`tests/e2e/test_crash_injection.py`), and the `lint-imports` boundary
      gate.
- [x] This README, with run instructions (`vpipe migrate`, `vpipe seed`,
      `vpipe run-relay`, `vpipe run-engine`, `vpipe run-worker <type>`, the
      `uvicorn` app) and the local↔docker swap.

To verify the DoD locally in one shot:

```bash
export APP_PROFILE=local
vpipe migrate && vpipe seed
.venv/bin/python -m pytest -q && lint-imports
```

Current state at the close of this increment: **218 passed, 4 skipped**
(the 4 skips are the docker-gated adapter tests, opt in with `VPIPE_DOCKER=1`
against a running `docker compose up -d` stack).

---

## Definition of done — increment 2, transcription (design spec §8)

- [x] `VIDEO` + `STT` ports (`core/ports/video.py`, `core/ports/stt.py`) with a
      `fake` adapter (used everywhere in CI) and a realistic adapter each
      (`ffmpeg`, `openai`); registry + `video`/`stt` config knobs;
      `OPENAI_API_KEY` read as a secret (env var / `.env`, see `.env.example`).
- [x] `TRANSCRIBED` movie status + `Movie.mark_transcribed` + `TranscriptGenerated`
      event; tenant-scoped `TranscriptRecord`/`SqlAlchemyTranscriptRepository`;
      the transcript payload itself is stored as a tenant-scoped object
      (`transcripts/<movie_id>.json`); migration `0002_transcripts.py` +
      drift-guard test updated.
- [x] `LibraryScanner` probes real media via the `VIDEO` port (fake in CI); the
      new `Transcription` worker is idempotent (no-ops on an already-TRANSCRIBED
      movie or an existing `TranscriptRecord`) and resilient (`RetryableError`
      from either provider propagates for the `WorkerRunner` to back off and
      retry, never caught by the worker itself).
- [x] `clip_pipeline.yaml` gains the `transcription` stage (config-only, no
      reducer changes); the e2e slice reaches `COMPLETED` with a transcript, on
      the fakes, in CI (`tests/e2e/test_slice.py`).
- [x] Gated real tests for ffmpeg + OpenAI (`tests/integration/test_media_real.py`,
      opt-in via `VPIPE_FFMPEG=1` / `OPENAI_API_KEY=... VPIPE_OPENAI=1`); the
      "realistic adapters named only by the composition root" import-linter
      contract now also forbids `vpipe.plugins.video_ffmpeg`/`stt_openai`
      outside `composition/`; this README + `.env.example` document the key and
      the real (`docker`) profile.
- [x] Multi-tenant scoping holds for transcript objects (tenant-prefixed key,
      same `TenantScopedStorage` as every other object) and records (tenant-scoped
      repository), exercised by the cross-tenant e2e test.

Current state at the close of increment 2: **242 passed, 6 skipped** (4 are the
docker-gated adapter tests, `VPIPE_DOCKER=1`; 2 are the ffmpeg/OpenAI gated
tests above — none run in the default `pytest -q`).

---

## Convenience: Makefile

A thin `Makefile` wraps the commands above (`make install|migrate|seed|
run-relay|run-engine|serve|test|lint-imports|up|down`, plus
`make run-worker TYPE=library_scanner`). It carries no logic beyond the
`vpipe`/`pytest`/`docker compose` invocations already documented here.
