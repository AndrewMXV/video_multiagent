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
MovieAdded → LibraryScanner → Transcription → MovieAnalysis (LLM) → ClipDiscovery → clip.discovered ×N → VideoCutter ×N → clip.rendered ×N → Subtitle ×N → clip.subtitled ×N → Branding ×N → clip.branded ×N → Metadata ×N → clip.ready ×N → QA ×N → clip.checked
```

Only 10 of the eventual ~18 workers exist — every external capability sits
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

**Increment 3** replaces the stub `MovieAnalysis` with a real LLM-driven clip
discovery worker, behind a new `LlmProvider` port: it prompts an LLM with the
movie's transcript, gets back candidate viral clip spans (scored + emotion-
tagged), deterministically clamps/de-overlaps/caps them on our side (an LLM
can never violate `ClipRules`), and clips now carry `viral_score`/`emotion`/
`transcript`. Ships the same fake-vs-real pattern as VIDEO/STT — an offline
`fake` adapter (CI default, canned deterministic spans) plus a real OpenAI
adapter (`gpt-4o-mini` by default) — see [LLM provider](#llm-provider-llmprovider)
below. Also ships the `WorkerRunner` lease **heartbeat** (`extend_lease` while
`handle` is in flight, plus `handle_timeout`), so a long-running, already-paid
LLM call can never be double-paid by a lease-expiry redelivery.

> Full architecture, seam definitions, and rationale:
> [`docs/superpowers/specs/2026-07-05-media-platform-foundation-design.md`](docs/superpowers/specs/2026-07-05-media-platform-foundation-design.md)
> (increment 2 — transcription — adds
> [`docs/superpowers/specs/2026-07-06-increment-2-transcription-design.md`](docs/superpowers/specs/2026-07-06-increment-2-transcription-design.md);
> increment 3 — LLM clip discovery + lease heartbeat — adds
> [`docs/superpowers/specs/2026-07-07-increment-3-llm-discovery-design.md`](docs/superpowers/specs/2026-07-07-increment-3-llm-discovery-design.md);
> increment 4 — video render pipeline — adds
> [`docs/superpowers/specs/2026-07-07-increment-4-video-render-design.md`](docs/superpowers/specs/2026-07-07-increment-4-video-render-design.md);
> increment 5 — subtitles — adds
> [`docs/superpowers/specs/2026-07-07-increment-5-subtitles-design.md`](docs/superpowers/specs/2026-07-07-increment-5-subtitles-design.md);
> increment 6 — branding — adds
> [`docs/superpowers/specs/2026-07-07-increment-6-branding-design.md`](docs/superpowers/specs/2026-07-07-increment-6-branding-design.md))

**Increment 4** completes the vertical slice with the `VideoCutter` worker: when
the discovery join completes, each collected clip fans out its own render task
to `VideoCutter`, which downloads the source movie, cuts the clip's
`[start_time, end_time)` span, and renders it as a vertical 9:16 blur-pad
H.264 video (fixed 1080×1920 `RenderProfile`) behind the same `VideoProcessor`
port, uploading the rendered clip to `renders/{movie-folder}/{clip_id}.mp4` in tenant
storage (grouped per movie: `{title-slug}-{movie_id[:8]}/`).
The `VideoProcessor` port ships both a fake adapter (CI default, deterministic canned bytes)
and a realistic FFmpeg adapter (real `ffmpeg`/`ffprobe` subprocesses), selected
the same way as every other seam. The first real fan-out: workflow now
dispatches one task per clip (reducer + `fan_out_from_join` in the
`clip_pipeline`), with crash-injection proving idempotency and exact-once
semantics per clip, and a terminal render failure (DEAD posture) dead-lettering
that clip's task while leaving the workflow RUNNING — workflow-level failure
policy (coordinated cleanup/retry) is a later increment.

**Increment 5** burns **bold, phrase-timed captions** onto each rendered clip: the
`Subtitle` worker consumes `clip.rendered`, generates a styled ASS document
(via the pure `SubtitleStyle` + `build_ass` domain module) from the movie's
transcript segments, burns it onto the rendered clip via the same `VideoProcessor`
port, and uploads the subtitled video next to the render (`.../{clip_id}.sub.mp4`,
key DERIVED from the render key so the movie folder is decided exactly once).
Presentation v2 (post-real-run polish): phrases alternate **white / yellow
accent** and every phrase **pops in** (scale 60%→100% + fade over 120ms) via
standard ASS override tags — all still generated by the pure domain module. This is
the second chained fan-out-join stage — config-only in the pipeline, the
reducer is untouched. Per-channel subtitle styles join the config layer later.
For clips with no speech overlapping their window, the clean render is
copy-through unchanged (no FFmpeg call). Terminal subtitle failures (DEAD
posture) dead-letter that clip's subtitle task while leaving the workflow
RUNNING and other clips' subtitles proceeding — the clean renders are
preserved. See [Failure semantics: DEAD-subtitle](#failure-semantics-dead-subtitle-increment-5)
below.

**Increment 6** overlays a **tenant's logo as a semi-transparent watermark** in
the top-right corner of every subtitled short (200px wide ≈ 18.5% of the frame
since presentation v2): the `Branding` worker consumes
`clip.subtitled`, checks if a logo exists via the `storage.exists()` port method,
and either overlays it (via a new `overlay_logo` port method on `VideoProcessor`,
behind the same FFmpeg + fake pattern) or copies the subtitled clip through
unchanged. The logo is provisioned per-tenant at the fixed path `assets/logo.png`
(no per-channel branding profiles yet — those join in a later increment alongside
native-ad campaign features). Provisioning that asset is currently a documented
manual step (a `vpipe ingest`-style upload, or a direct MinIO/local-FS put to
`assets/logo.png`); a dedicated `upload-asset` CLI ships with the channels
increment. This is the third chained fan-out-join stage — again
pure config-only wiring. Terminal branding failures (DEAD posture) dead-letter
that clip's branding task while leaving the workflow RUNNING and sibling clips
branding normally. See [Failure semantics: DEAD-branding](#failure-semantics-dead-branding-increment-6)
below.

**Increment 7** makes every branded clip **publish-READY**: the `Metadata`
worker asks the LLM for **SEO metadata in the movie's language** (title,
description, hashtags — structured output, then deterministically normalized so
a model can never violate the caps) and renders a **cover thumbnail**: ffmpeg
picks a representative frame of the branded clip and burns the emoji-stripped,
word-wrapped title in the TOP third (captions live in the bottom third, so they
never collide). The thumbnail key derives from `branded_key`
(`renders/{movie-folder}/{clip_id}.thumb.jpg`); metadata lands as clip columns
(`seo_title`/`seo_description`/`hashtags`) for publishing to read. This is the
FOURTH chained fan-out-join stage — pure YAML, the reducer is untouched.
Terminal metadata failures follow the per-branch DEAD posture (sibling clips
proceed; the LLM call is paid exactly once per attempt).

**Increment 8** adds the **publish gate**: the `Qa` worker measures the FINAL
bundle deterministically (geometry/codecs via probe, duration floor, loudness
via `measure_audio`/volumedetect — a silent clip is a reject, file/thumb
emptiness floors, metadata completeness) and — only when every technical check
passes — asks the LLM to **moderate the metadata text** (reasons-first category
schema: the model must fill per-category violation fields BEFORE the verdict;
empirically required — a bare approved-flag schema rubber-stamped everything).
The verdict is a first-class OUTCOME: `APPROVED` (publishing consumes these) or
`REJECTED` with reasons on the clip AND a compliance event
(`qa.approved`/`qa.rejected` with the full check list) in the audit trail — the
foundation's `compliance_events` stub is now ALIVE. One `clip.checked` event
fires either way, so the QA join never starves: the workflow COMPLETES with the
honest funnel (N discovered → M approved). FIFTH chained fan-out-join stage —
pure YAML, the reducer untouched.

**Increment 9** ships **publishing**: `vpipe publish --limit N` picks the
top-N `APPROVED` clips by viral_score and enqueues one `publishing` task each
(idempotency key `publish:{clip_id}` — re-running never re-uploads or
double-spends quota). The `Publishing` worker uploads the branded video with
the clip's SEO metadata + custom thumbnail through the new `Publisher` port
(offline fake for CI; real YouTube Data API v3 adapter behind the optional
`[youtube]` extra + `vpipe youtube-auth` OAuth flow, credentials under
gitignored `.secrets/`). Publishing is OPERATOR-triggered, not a pipeline
stage — the daily quota (~6 uploads) stays under human control until the
channels increment brings scheduling. `quotaExceeded` is terminal-for-the-day
(clear DLQ message); a thumbnail refusal on unverified accounts is a benign
warning. The foundation's `publications` stub table is ALIVE (one history row
per upload) — its ORM drift from migration 0001 was caught and fixed at DESIGN
time (the increment-8 compliance lesson, applied preemptively).

---

## Requirements

- Python **3.12+**
- (Docker path only) Docker + Docker Compose
- (Real `ffmpeg` VIDEO provider / its gated test only) `ffmpeg` + `ffprobe` on `PATH`
- (Real `openai` STT/LLM providers / their gated tests only) an `OPENAI_API_KEY`
  — the same key serves both the STT and LLM ports

None of these are needed for the default local run or `pytest -q`: the VIDEO,
STT, and LLM ports all default to a deterministic offline fake everywhere
except the `docker` profile (see
[Video/STT providers](#videostt-providers-video--speech-to-text) and
[LLM provider](#llm-provider-llmprovider)).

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
the control-plane loops and the seven slice workers — each runs forever until
you stop it:

```bash
vpipe run-relay                      # OutboxRelay: publishes staged outbox rows to the bus
vpipe run-engine                     # subscribes the workflow engine to the bus, advances state
vpipe run-worker library_scanner     # probes the source via the VIDEO port, emits movie.scanned
vpipe run-worker transcription       # extracts audio + transcribes (VIDEO+STT), emits transcript.generated
vpipe run-worker movie_analysis      # LLM clip discovery over the transcript, emits movie.analyzed
vpipe run-worker clip_discovery      # discovers clips per candidate span, emits clip.discovered
vpipe run-worker video_cutter        # renders clip spans as vertical 9:16 videos, emits clip.rendered
vpipe run-worker subtitle            # burns phrase-timed captions onto rendered clips, emits clip.subtitled
vpipe run-worker branding            # overlays tenant logo watermark, emits clip.branded
vpipe run-worker metadata            # SEO metadata (LLM) + cover thumbnail, emits clip.ready
vpipe run-worker qa                  # publish gate: tech checks + moderation, emits clip.checked
vpipe run-worker publishing          # uploads APPROVED clips to YouTube (enqueued by `vpipe publish`)
vpipe run-scheduler                  # autonomous publish scheduler: paces uploads under the daily quota
vpipe run-bot                        # Telegram monitoring bot: pushes events + answers /stats, /summary
```

> **Monitoring bot (increment 12).** `vpipe run-bot` (folded into `run-all` when
> `VPIPE_TELEGRAM__ENABLED=true`, with `__TOKEN` + `__CHAT_ID`) pushes monitoring
> events to Telegram and answers stat queries. Push is stateless: each tick it
> scans the persisted trail — new publications (published), dead-lettered tasks
> (DLQ), quota-deferred publish tasks (quota exhausted), and `publish.rejected`
> compliance events (strike / rejected upload) — and sends each exactly once via
> a `notifications` dedupe ledger. `/summary` reports today's counts; `/stats`
> shows live YouTube metrics (views/likes/comments) via `videos.list` — which
> needs the `youtube.readonly` scope, so re-run `vpipe youtube-auth` once (the
> scope set expanded in increment 12) to enable it. OFF by default; with no
> token it runs a no-op fake notifier. httpx honors the env proxy directly (no
> pysocks, unlike the youtube client).

> **Multi-platform (increment 13).** `Settings.platforms` (YAML) is a list of
> publish targets — each a `{name, provider, enabled, privacy_status, daily_cap,
> window_*, timezone, interval_min}`. Unset → one `youtube` platform is
> synthesized from the legacy `publisher`/`scheduler` sections (inc 11/12
> behavior byte-identical). Every APPROVED clip fans out to every enabled
> platform (one 9:16 render for all), each paced by its OWN scheduler on its
> OWN schedule. Per-platform state lives in `publications(clip, platform)`
> (not `clip.status`), the task key is `publish:{platform}:{clip_id}`, and
> `vpipe publish [--platform NAME]` enqueues to one or all. Providers: `youtube`
> (real), `fake` (CI), `dryrun` (offline stub — the ready seam a real TikTok /
> Reels adapter drops into: implement the `Publisher` port, add a `platforms`
> entry). Example config:
>
> ```yaml
> platforms:
>   - {name: youtube, provider: youtube, daily_cap: 6, timezone: America/Los_Angeles}
>   - {name: preview, provider: dryrun,  daily_cap: 20, window_start_hour: 0, window_end_hour: 24}
> ```

> **Autonomous scheduler (increment 11).** `vpipe run-scheduler` (also folded
> into `run-all` when `VPIPE_SCHEDULER__ENABLED=true`) continuously enqueues
> `publishing` tasks on a schedule instead of the manual `vpipe publish`. It is
> stateless — every tick it reads the world and applies gates in order: only
> inside the local active window (`VPIPE_SCHEDULER__WINDOW_START_HOUR`..`_END_HOUR`
> in `_TIMEZONE`), pause while a task is quota-deferred, stop once
> `_DAILY_CAP` (default 6) uploads have succeeded since the local midnight
> reset, space one enqueue per interval (even spread across the window, or
> `_INTERVAL_MIN`), then pick the oldest APPROVED clip with no publishing task
> yet (FIFO). On a real `quotaExceeded` the publishing worker DEFERS its task
> to the next YouTube reset (midnight US Pacific) — the same task, no attempt
> spent, no duplicate upload. OFF by default (it drives real uploads).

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
vpipe run-worker video_cutter
vpipe run-worker subtitle
vpipe run-worker branding
vpipe run-worker metadata
vpipe run-worker qa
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
| LLM (clip discovery)        | fake (`fake`, canned deterministic spans) | OpenAI (`openai`, real `gpt-4o-mini` structured-output call) |

The swap is driven entirely by string knobs in `config/{profile}.yaml` (layered
over `config/base.yaml`), read once by `load_settings()` / `build_container(settings)`.
See design spec §9.

## Real run — an actual video through the whole pipeline (no Docker)

The local profile + real providers turn a source movie into branded,
subtitled 9:16 Shorts end-to-end. Everything is env config over the same code
CI runs (nested keys use `VPIPE_<SECTION>__<KEY>`):

```bash
pip install -e ".[dev,whisper]"        # whisper extra = local faster-whisper STT

export APP_PROFILE=local
export VPIPE_VIDEO__PROVIDER=ffmpeg                # real cut/render/burn/overlay
export VPIPE_STT__PROVIDER=whisper_local           # self-host STT, precise timestamps
export VPIPE_STT__WHISPER_MODEL=base               # tiny|base|small|... (CPU int8 default)
export VPIPE_LLM__PROVIDER=openai                  # the OpenAI-COMPATIBLE adapter...
export VPIPE_LLM__OPENAI_BASE_URL=https://integrate.api.nvidia.com/v1   # ...pointed at NVIDIA NIM
export VPIPE_LLM__OPENAI_MODEL=nvidia/nemotron-3-nano-omni-30b-a3b-reasoning
export VPIPE_LLM__OPENAI_API_KEY=nvapi-...         # your NVIDIA key (never commit it)
export VPIPE_LLM__MAX_OUTPUT_TOKENS=4096
# CRITICAL for *-reasoning models: CAP the thinking budget. Unbounded reasoning
# length is NONDETERMINISTIC and blows any output budget (LengthFinishReason ->
# DEAD task); thinking fully OFF degrades rule-following (5-9s spans, all
# dropped by validate_candidates). Verified sweet spot on the real video:
export VPIPE_LLM__OPENAI_EXTRA_BODY='{"chat_template_kwargs": {"max_thinking_tokens": 2048}}'

vpipe migrate && vpipe seed   # RE-RUN migrate after every code update:
                              # a live local.db does not migrate itself

# one-time per tenant: provision the branding logo (PNG) into tenant storage
# (a dedicated upload-asset CLI ships with the channels increment; for now the
#  documented manual step is a direct put into the local-FS storage root)
# GOTCHA (real-run incident): a FRESH database seeds a NEW tenant id — the
# logo lives under the OLD tenant's path, so branding silently copy-throughs
# (one 'branding.logo_absent' warning per clip is the only signal) and every
# published clip ships WITHOUT the watermark. Re-provision after any reseed.
ffmpeg -i your_logo.jpg storage/local/media/t/<tenant_id>/assets/logo.png

# background music (increment 10): drop any number of NO-COPYRIGHT files
# (mp3/m4a/wav/ogg) under assets/music/ — a track is picked per clip
# DETERMINISTICALLY from the clip id and mixed under the speech with
# sidechain ducking (~-12 dB while someone talks, swells in pauses).
# No files -> clips ship without music ('branding.music_absent' warning).
# Same fresh-DB gotcha as the logo: re-provision after any reseed.
cp your_tracks/*.mp3 storage/local/media/t/<tenant_id>/assets/music/

# render post-processing knobs (increment 10, all default ON):
#   VPIPE_RENDER__MIRROR=false      # horizontal flip (anti-Content-ID)
#   VPIPE_RENDER__SHARPEN=false     # light unsharp+contrast "HQ" look
#   VPIPE_RENDER__MUSIC=false       # background-music mix
#   VPIPE_RENDER__MUSIC_GAIN_DB=-12 # music bed level

scripts/run-local.sh start             # ONE process: vpipe run-all (relay + engine + all 7 workers)
vpipe ingest ./your_video.mp4 --title "My Video"
# ... watch .local-run/logs/run-all.log; when the workflow completes:
ls storage/local/media/t/<tenant_id>/renders/
#   <title-slug>-<id8>/            one folder per source movie
#     <clip>.mp4        clean 9:16 render      (increment 4)
#     <clip>.sub.mp4    + burned captions      (increment 5)
#     <clip>.branded.mp4  + logo watermark     (increment 6) <- the video to publish
#     <clip>.thumb.jpg    cover: frame + title (increment 7)
vpipe youtube-auth                     # one-time OAuth consent (client secret in .secrets/)
vpipe publish --limit 3                # enqueue top-3 APPROVED clips for upload (quota-aware)
scripts/run-local.sh stop
```

> **Why one process (`vpipe run-all`)?** The local profile's event bus is
> in-memory: relay, engine, and workers must share a process for events to
> flow (found the hard way — separate `run-relay`/`run-engine` processes each
> get their own bus and the trigger event dies inside the relay). The SQLite
> task queue IS cross-process, but the bus is the constraint; the docker
> profile (Redis Streams) is the multi-process path. The separate
> `run-relay`/`run-engine`/`run-worker` commands remain for that profile.

> **Publishing real-run notes (learned 2026-07-08/09).**
> *OAuth behind a corporate proxy:* `vpipe youtube-auth` runs the Desktop-app
> loopback flow (`run_local_server`); httplib2 SILENTLY ignores env proxies
> unless `pysocks` is installed — it ships in the `[youtube]` extra for that
> reason. If you open the consent URL on ANOTHER device, the final
> `http://localhost:<port>/?code=...` redirect can't reach the listener —
> copy that redirect URL and `curl` it on THIS machine while `youtube-auth`
> is still waiting; the token lands in `.secrets/youtube_token.json`.
> A Testing-status OAuth app expires refresh tokens after ~7 days — add
> yourself under *Test users*, or Publish the app for long-lived tokens.
> *Post-upload invariant:* a successful upload spends ~1600 quota units
> (~6 uploads/day at the default 10k) and the video EXISTS on the platform,
> so the worker treats ANY `thumbnails.set` failure after it as a warning
> (`publishing.thumbnail_failed`), never a task failure — a retry/DLQ there
> would re-upload a duplicate. Custom thumbnails also require a
> phone-verified account: the 403 refusal is expected until then.

> **Why local whisper and not the NVIDIA omni model for STT?** Tested
> empirically (2026-07-08) against `nvidia/nemotron-3-nano-omni-30b-a3b-reasoning`
> on `integrate.api.nvidia.com`: TEXT chat + structured output are solid (that
> path is our LLM provider), but the AUDIO input path proved non-deterministic —
> the same small WAV payload was heard correctly once, then answered with
> "I'm unable to listen to audio"/hallucinated content on identical retries,
> and real speech chunks (any size 3s–60s, wav/mp3) returned NOSPEECH. An
> STT stage can't be built on that today. `whisper_local` (faster-whisper) is
> the planned self-host adapter arriving early: free, offline, and its segment
> timestamps are exactly what subtitle burn-in needs. Revisit the omni audio
> path when the endpoint stabilizes — it's a one-knob swap back.

### Video/STT providers (`VIDEO` / `SpeechToText`)

`config/{profile}.yaml` selects a provider per port, exactly like storage/event
bus/task queue:

```yaml
video:
  provider: ffmpeg        # fake | ffmpeg
stt:
  provider: openai         # fake | openai | whisper_local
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
- **`whisper_local`**: `WhisperLocalSttProvider` (`src/vpipe/plugins/stt_whisper_local.py`)
  — the first SELF-HOST model adapter: faster-whisper running locally (CPU by
  default, `int8`), no API key and no network at inference time (weights
  download once from the HF Hub into `~/.cache/huggingface`). Precise segment
  timestamps straight from whisper — exactly what the subtitle stage wants.
  Requires the optional extra: `pip install -e ".[whisper]"`. Knobs:
  `stt.whisper_model` (`tiny`/`base`/`small`/…), `stt.whisper_device`,
  `stt.whisper_compute_type`. Selecting it without the package installed is a
  terminal config error at first use (`InvariantViolation`), not import-time.

Both real adapters map transient failures (timeouts, rate limits, 5xx,
connection drops) to `RetryableError` so the `WorkerRunner` backs off and
retries instead of dead-lettering; a bad request/auth failure is terminal.

### LLM provider (`LlmProvider`)

`config/{profile}.yaml` selects the LLM provider the same way, plus its
tuning knobs (all live under `llm:`; `clip_rules:`/`workers:` are separate
top-level sections — see below):

```yaml
llm:
  provider: openai        # fake | openai
  openai_model: gpt-4o-mini
  openai_base_url:        # null -> api.openai.com; ANY OpenAI-compatible endpoint
                          # (NVIDIA NIM, vLLM, Ollama) is pure config, e.g.
                          # https://integrate.api.nvidia.com/v1
  temperature: 0.0
  max_output_tokens: 1500 # reasoning models spend tokens thinking: raise to ~4096
  max_input_tokens: 100_000   # prompt-size guard; over budget fails BEFORE any call
  timeout_s: 120.0
  sdk_max_retries: 2
clip_rules:
  min_clip_s: 15.0
  max_clip_s: 60.0
  max_clips: 8
workers:
  lease_s: 60.0
  heartbeat_every_s:        # null -> lease_s / 3
  handle_timeout_s: 900.0
```

- **`fake`** (`config/local.yaml`, `config/base.yaml`): `FakeLlmProvider`
  (`src/vpipe/plugins/llm_fake.py`) returns a canned, schema-validated
  `ClipSelection` — no network, no cost — what CI and the local profile use.
- **`openai`** (`config/docker.yaml`): `OpenAiLlmProvider`
  (`src/vpipe/plugins/llm_openai.py`) calls
  `AsyncOpenAI().chat.completions.parse(..., response_format=ClipSelection)`.
  Requires `OPENAI_API_KEY` (the same key that serves the STT port above) —
  set it in `.env` (see `.env.example`) or export it directly; the container
  raises `InvariantViolation` at first use if it's empty. `openai_base_url`
  points the SAME adapter at any OpenAI-compatible endpoint — NVIDIA NIM
  (`https://integrate.api.nvidia.com/v1` + an `nvapi-…` key), vLLM, Ollama —
  a config change, not a code change. Verified against NVIDIA NIM
  (`nvidia/nemotron-3-nano-omni-30b-a3b-reasoning`): structured output via
  `response_format: json_schema` works with our full `ClipSelection` schema;
  for `*-reasoning` models pass `openai_extra_body` =
  `{"chat_template_kwargs": {"max_thinking_tokens": 2048}}` — unbounded
  reasoning length is nondeterministic (same prompt: 3.3k thinking tokens on
  one run, >16k on the next → `LengthFinishReasonError` at any budget), while
  thinking fully off (`{"thinking": false}`) degrades rule-following (5-9s
  spans, all dropped by the 15s minimum). A capped budget keeps both: quality
  reasoning AND a deterministic token ceiling (verified: ~2.5k total).
- Every candidate span the LLM returns is deterministically clamped, trimmed,
  ranked, de-overlapped, and capped on our side
  (`vpipe.contexts.movies.analysis.validate_candidates`) against `clip_rules`
  before it can become a `Clip` — an LLM response can never violate the rules.
  If EVERY candidate is dropped, `MovieAnalysis` raises (a zero-valid-spans
  result is treated as an operational failure, deliberately — design spec §9);
  the `movie_analysis` task dead-letters and the movie stays `TRANSCRIBED`
  (never deadlocks the workflow — see `tests/e2e/test_zero_span_dlq.py`).
- Resilience taxonomy matches VIDEO/STT: rate limits/timeouts/5xx/connection
  drops → `RetryableError` (backed off and retried up to `max_retries` times);
  refusal, content-filter, truncated output, or an invalid/unparseable
  completion → `LlmOutputError` (terminal); bad request/auth → terminal. Note:
  a terminal failure dead-letters IMMEDIATELY — on the very first attempt,
  never redelivered — the same shared DLQ contract every worker uses (see
  `tests/integration/_taskqueue_contract.py`) — so a persistently-refusing
  prompt costs exactly one LLM call, not `max_retries + 1` (see
  `tests/e2e/test_zero_span_dlq.py`, which asserts exactly one paid call
  before DLQ).
- `WorkerRunner` heartbeats the lease (`extend_lease` every `lease_s / 3` by
  default) while a worker's `handle()` is in flight, and enforces
  `handle_timeout_s` — so a slow-but-legitimate (already-paid) LLM call is
  never mistaken for a dead worker and double-processed by a redelivery.

### Failure semantics: DEAD-render (increment 4)

A **terminal render failure** (e.g., ffmpeg subprocess error, invalid
`RenderProfile`, corrupted source media) in the `VideoCutter` worker triggers
the **DEAD-render** posture: the task is immediately dead-lettered on the first
attempt (no retries), the affected **clip's task becomes `DEAD`** and is
recorded in the task store, **but the workflow instance remains `RUNNING`** —
other clips render normally and the workflow is not blocked. Note one
structural consequence: because the subtitle fan-out is gated on the render
JOIN completing, a dead render means NO clip proceeds to subtitling (the
sibling clips stay `RENDERED` with their clean renders intact). This is
intentional: a single corrupted clip should not halt the entire video's
processing, and the partial-join progress policy belongs to the workflow-level
failure handling below. Workflow-level failure policy (how to handle N clips rendered,
M clips dead-lettered, and when to move from RUNNING to FAILED/COMPLETED) is a
later increment's responsibility; for now, RUNNING means "at least one clip
advanced" and tasks record all terminal failures for audit and replay.

### Failure semantics: DEAD-subtitle (increment 5)

A **terminal subtitle failure** (e.g., ffmpeg burn error, corrupted render
stream) in the `Subtitle` worker triggers the **DEAD-subtitle** posture: the
task is immediately dead-lettered on the first attempt (no retries), the
affected **clip's task becomes `DEAD`** and is recorded in the task store,
**but the workflow instance remains `RUNNING`** — other clips' subtitles proceed
normally and the workflow is not blocked. The clean render (at `render_key`) is
preserved alongside the failure; a later increment's failure policy will decide
replay strategy. This mirrors the DEAD-render posture (increment 4).

### Failure semantics: DEAD-branding (increment 6)

A **terminal branding failure** (e.g., ffmpeg overlay error, corrupted subtitled
stream) in the `Branding` worker triggers the **DEAD-branding** posture: the
task is immediately dead-lettered on the first attempt (no retries), the affected
**clip's task becomes `DEAD`** and is recorded in the task store, **but the
workflow instance remains `RUNNING`** — other clips' branding proceeds normally
and the workflow is not blocked. The subtitled clip (at `subtitled_key`) is
preserved alongside the failure; a later increment's failure policy will decide
replay strategy. This is structurally identical to DEAD-subtitle (increment 5) —
a single failed clip's branding does not halt the workflow or block its sibling
clips' branding tasks.

---

## Tests

```bash
# whole suite (422 passed, 13 skipped as of this increment — see below)
.venv/bin/python -m pytest -q

# by tier
.venv/bin/python -m pytest tests/unit -q          # domain invariants, reducer fan-out, retry math
.venv/bin/python -m pytest tests/integration -q   # queue/repo/outbox/workflow/storage/migration contracts
.venv/bin/python -m pytest tests/e2e -q           # full slice + crash-injection + cross-tenant isolation + zero-span DLQ

# architecture boundary gate (import-linter contracts in pyproject.toml)
lint-imports

# realistic-adapter integration tests (Postgres/Redis/MinIO) — opt-in, docker-gated
docker compose up -d
VPIPE_DOCKER=1 .venv/bin/python -m pytest tests/integration/test_docker_adapters.py -q

# real ffmpeg VIDEO adapter — opt-in, requires ffmpeg/ffprobe on PATH
VPIPE_FFMPEG=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q

# real OpenAI STT adapter — opt-in, requires a live API key (costs money/quota)
OPENAI_API_KEY=sk-... VPIPE_OPENAI=1 .venv/bin/python -m pytest tests/integration/test_media_real.py -q

# real OpenAI LLM adapter (clip discovery) — opt-in, requires a live API key (costs money/quota)
OPENAI_API_KEY=sk-... VPIPE_OPENAI=1 .venv/bin/python -m pytest tests/integration/test_llm_real.py -q
```

Running just `pytest -q` (no Docker, no `VPIPE_FFMPEG`/`VPIPE_OPENAI`) reports
`422 passed, 13 skipped` — 4 skips are the Postgres/Redis/MinIO cases in
`tests/integration/test_docker_adapters.py` (`VPIPE_DOCKER=1` + compose stack
up), and 6 are the ffmpeg/OpenAI-STT/OpenAI-LLM cases in
`tests/integration/test_media_real.py` and `tests/integration/test_llm_real.py`
above (`VPIPE_OPENAI=1` gates BOTH the STT and LLM real-adapter tests, off the
same `OPENAI_API_KEY`). "Passes only locally" is treated as **not done**: the
SQLite and Postgres `TaskQueue` contract suites, and the local-FS and MinIO
`StorageProvider` contract suites, are both first-class CI targets sharing one
contract test module each (`tests/integration/_taskqueue_contract.py`,
`tests/integration/_storage_contract.py`).

---

## Layout

```
src/vpipe/
  core/          domain-agnostic platform: ports/ (event bus, task queue,
                 workflow, repository, plugins, storage, video, stt, llm),
                 pipeline reducer, WorkerRunner, config, ids, events, tenancy,
                 errors
  contexts/      DDD bounded contexts: movies (analysis.py: pure LLM prompt/
                 validation), clips, tenants (wired into the slice) +
                 channels/publishing/compliance/analytics (schema-only stubs
                 for later increments)
  persistence/   shared SQLAlchemy infra: base, engine, unit-of-work, outbox,
                 task_store (sqlite + postgres), workflow_store
  eventbus/      in_memory.py, redis_streams.py adapters
  plugins/       plugin registry + storage adapters (local_fs, minio) +
                 VIDEO/STT/LLM adapters: offline fakes (video_fake, stt_fake,
                 llm_fake) + real ffmpeg/openai adapters (video_ffmpeg,
                 stt_openai, llm_openai)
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
vpipe migrate && vpipe seed   # RE-RUN migrate after every code update:
                              # a live local.db does not migrate itself
.venv/bin/python -m pytest -q && lint-imports
```

Current state at the close of the foundation increment (0+1): **218 passed, 4 skipped**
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

## Definition of done — increment 3, LLM clip discovery + lease heartbeat (design spec §8/§10)

- [x] `LlmProvider` port (`core/ports/llm.py`) + `LlmOutputError`; `fake`
      adapter (CI default, canned deterministic spans) + real `openai` adapter
      (`gpt-4o-mini`, gated); `base_url` self-host knob (vLLM/Ollama story is a
      config change, not a code change); usage (`input_tokens`/`output_tokens`)
      and model logged on every call.
- [x] `SqliteTaskQueue.extend_lease` (fenced, mirrors ack/nack) + the same 5
      contract scenarios run against BOTH the SQLite and Postgres queues
      (closes the previously-untested `PostgresTaskQueue.extend_lease` gap);
      `WorkerRunner` heartbeats the lease while `handle()` is in flight and
      enforces `handle_timeout`, with fenced ack/nack on a lost lease — a
      pre-existing crash-on-lost-lease bug, fixed.
- [x] Pipeline reducer zero-join guard: a join stage with zero items to join on
      completes immediately instead of dispatching a stage that can never
      report back — a pre-existing deadlock, fixed.
- [x] `CandidateSpan` + `MovieAnalyzed` schema_version 2; `Movie.mark_analyzed`
      validates before transitioning (guard-first; a dict-coercion bug fixed);
      clips persist `viral_score`/`emotion`/`transcript` end to end.
- [x] Pure `contexts/movies/analysis.py`: discovery prompt, token-size guard,
      and deterministic `validate_candidates` (clamp/trim/drop/rank/de-overlap/
      cap) — table-driven-tested, no LLM misbehavior can violate `ClipRules`.
- [x] Real `MovieAnalysis` worker: idempotent (status guard precedes any LLM
      provider resolution — a redelivery never re-pays for the same movie);
      `RetryableError`/`LlmOutputError` propagate untouched (retry vs. DLQ stays
      the `WorkerRunner`'s call); zero valid candidate spans is a terminal,
      deliberate failure (`tests/e2e/test_zero_span_dlq.py` proves the
      `movie_analysis` task dead-letters, the movie stays `TRANSCRIBED`, and the
      workflow never deadlocks — decision #5).
- [x] Entity-specific repository Protocols relocated out of `core/`; the
      import-linter `ignore_imports` whitelist is gone — `lint-imports` is green
      with **zero** `ignore_imports`.
- [x] `llm`/`clip_rules`/`workers` config knobs (see
      [LLM provider](#llm-provider-llmprovider) above); e2e green on the fakes
      with enriched clip assertions (`tests/e2e/test_slice.py`,
      `tests/e2e/test_crash_injection.py`) plus the zero-span DLQ variant
      (`tests/e2e/test_zero_span_dlq.py`); gated real-LLM test
      (`tests/integration/test_llm_real.py`, opt-in via
      `OPENAI_API_KEY=... VPIPE_OPENAI=1`); this README + `.env.example`
      updated; full suite green.

Current state at the close of increment 3: **291 passed, 7 skipped** (4 are
the docker-gated adapter tests, `VPIPE_DOCKER=1`; 3 are the ffmpeg/OpenAI-STT/
OpenAI-LLM gated tests above — none run in the default `pytest -q`).

---

## Definition of done — increment 4, video render pipeline (design spec §8)

- [x] `VideoProcessor.render_clip` (behind the same port as probe + extract_audio);
      `RenderProfile` with fixed 1080×1920 H.264 baseline (`libx264`, `aac`,
      `crf=23`, `preset=veryfast`, `faststart=true`); fake adapter (CI default,
      deterministic canned bytes) + real FFmpeg adapter (real `ffmpeg`
      subprocesses); gated real ffprobe test RUN (`VPIPE_FFMPEG=1`).
- [x] `Clip.mark_rendered` + `ClipRendered(clip_id, movie_id, bucket, key)` event;
      render columns (`render_bucket`, `render_key`) + migration
      `0003_clip_render_ref.py` + `ClipStatus.RENDERED`; drift-guard green.
- [x] Pipeline reducer join-advance + `fan_out_from_join` in reducer logic +
      zero-count composition guard (pre-existing deadlock closed by inc-3 fix);
      first real fan-out (one task per clip), gated by entity_type in
      clip_pipeline.yaml.
- [x] `VideoCutter` worker: idempotent (status guard on clip.RENDERED), pure,
      heartbeat-covered; registered; render stage in clip_pipeline.yaml
      (config-only); download/cut/render/upload atomic wrt failure (tempdir).
- [x] E2E: 2 clips rendered with real objects at `renders/{clip_id}.mp4`, same
      result shape (pipeline → 2×clip.rendered → COMPLETED), crash-injection
      exactly-once per clip, zero-span unaffected, DEAD-render isolation
      proven (one clip's terminal render failure DLQs that clip's task; other
      clips render; workflow stays RUNNING).
- [x] `lint-imports` passes with zero `ignore_imports` (entity-specific repos
      now live in contexts, not core); tests green; inc-3 nits closed. README
      updated (pipeline diagram, increment 4 section, worker list, test counts,
      failure-semantics); this increment closes the full vertical slice.

Current state at the close of increment 4: **310 passed, 8 skipped** (4 are
the docker-gated adapter tests, `VPIPE_DOCKER=1`; 4 are the ffmpeg/OpenAI-STT/
OpenAI-LLM gated tests — none run in the default `pytest -q`).

---

## Definition of done — increment 5, subtitles (design spec §8)

- [x] Pure `SubtitleStyle` + `build_ass` exhaustively tested; `burn_subtitles`
      fake + FFmpeg with the gated burn test RUN and passing here.
- [x] `SUBTITLED` + `mark_subtitled` + `ClipSubtitled(movie_id)` + columns +
      migration 0004 + drift-guard.
- [x] Validator generalized (one change, chained-reducer test proves zero logic
      change needed); `Subtitle` worker idempotent/pure with copy-through; stage
      wired config-only.
- [x] E2E: both burn and copy-through paths proven, clean renders preserved,
      crash-injection exactly-once, subtitle-DEAD isolation; README; ruff;
      lint-imports 3 kept zero ignores.

Current state at the close of increment 5: **333 passed, 9 skipped** (4 are
the docker-gated adapter tests, `VPIPE_DOCKER=1`; 5 are the ffmpeg/OpenAI-STT/
OpenAI-LLM gated tests — none run in the default `pytest -q`).

---

## Definition of done — increment 6, branding (design spec §8)

- [x] `BrandProfile` dataclass + `overlay_logo` on the VIDEO port (fake + FFmpeg
      overlay filter, gated test RUN); committed logo fixture (`tests/fixtures/logo.png`).
- [x] `BRANDED` status + `mark_branded` + `ClipBranded(movie_id)` event +
      `branded_*` columns + migration 0005 + drift-guard green.
- [x] `Branding` worker: idempotent (status guard precedes any storage/video
      resolution), pure, missing-logo copy-through via `storage.exists()`,
      transient-storage-error PROPAGATION (retry vs. DLQ stays the `WorkerRunner`'s
      call), zero VIDEO provider access if logo absent.
- [x] Pipeline stage appended config-only (`core/pipeline.py` byte-unchanged —
      verified); registry + subscriptions (8) updated; third chained fan-out-join
      stage.
- [x] E2E: branded path with independently-derived bytes + no-logo copy-through
      variant + crash-injection exactly-once per clip + branding-DEAD per-branch
      isolation (sibling clips proceed); subtitled + clean renders preserved.
- [x] Inc-5 carry-over nits closed (T1). README updated (pipeline diagram,
      increment 6 section, worker list, test counts, failure-semantics); logo
      provisioning note (assets/logo.png, production upload step, future channels
      increment for per-channel branding/native-ad campaigns). ruff clean;
      lint-imports 3 kept, zero ignores.

Current state at the close of increment 6: **349 passed, 10 skipped** (4 are
the docker-gated adapter tests, `VPIPE_DOCKER=1`; 6 are the ffmpeg/OpenAI-STT/
OpenAI-LLM gated tests — none run in the default `pytest -q`).

## Definition of done — increment 7, metadata + thumbnails (design spec §8)

- [x] `VideoProcessor.make_thumbnail` (representative frame + drawtext title via
      the proven `textfile=` cwd-relative mechanism); `ThumbStyle` beside
      `RenderProfile`/`BrandProfile`; fake (content-derived `FAKE-THUMB` bytes) +
      real FFmpeg adapter; gated multiline-unicode thumbnail test RUN
      (`VPIPE_FFMPEG=1`).
- [x] Pure `contexts/clips/metadata.py`: language-pinned HARD-RULES prompt,
      deterministic `normalize_metadata` (title/description caps at word
      boundaries, hashtag normalize/dedupe/cap, `#shorts` fallback), emoji-stripping
      `wrap_title`.
- [x] `ClipStatus.READY` + guard-first `mark_ready` + `ClipReady(movie_id)`;
      `seo_title`/`seo_description`/`hashtags`/`thumb_*` columns; migration 0006;
      drift-guard green.
- [x] `Metadata` worker: idempotent BEFORE any resolve (LLM never re-paid),
      thumb key derived from `branded_key` (grouped folder), terminal/retryable
      semantics; metadata stage config-only (`core/pipeline.py` byte-unchanged).
- [x] E2E: READY terminal, persisted normalized metadata, thumbnails
      exactly-once under crash injection, per-branch metadata-DEAD isolation.

Current state at the close of increment 7: **397 passed, 12 skipped** (4 are
the docker-gated adapter tests; 8 are the ffmpeg/whisper/OpenAI gated tests —
none run in the default `pytest -q`).

---

## Convenience: Makefile

A thin `Makefile` wraps the commands above (`make install|migrate|seed|
run-relay|run-engine|serve|test|lint-imports|up|down`, plus
`make run-worker TYPE=library_scanner`). It carries no logic beyond the
`vpipe`/`pytest`/`docker compose` invocations already documented here.
