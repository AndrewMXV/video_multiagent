# Increment 2 — Transcription Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Each task is a sequence of numbered **Step** actions (write failing test → run/see it fail → minimal implementation → run/pass → commit); implement one task per fresh worker and review between tasks.

**Goal:** Add the first external-API worker — a real video enters object storage, FFmpeg extracts its audio, OpenAI transcribes it, and a `Transcript` is persisted — proving the reusable AI-worker-on-API pattern (dev fake adapter as CI default, real API/tool adapter behind a gate).

**Architecture:** Two new plugin ports (`VideoProcessor`, `SpeechToText`) that operate on **local temp `Path`s**; the `Transcription` worker owns the storage round-trip via the tenant-scoped storage resolver (stream source → temp → extract audio → temp audio → transcribe → put transcript object). The transcript payload lives in object storage; a `TranscriptRecord` row is the DB source-of-truth. A new `TRANSCRIBED` Movie status and a `transcription` pipeline stage (config-only) slot between scan and analysis.

**Tech Stack:** Python 3.12+, SQLAlchemy 2.x async, Pydantic v2, `openai` SDK (new dep), `ffmpeg`/`ffprobe` via `asyncio` subprocess, pytest + pytest-asyncio.

> **Design note (refinement of the approved spec):** the spec §2 wrote the ports against `ObjectRef`; this plan implements them against local `Path`s with the worker bridging storage. Same capability, cleaner adapter isolation, trivial fakes. Everything else follows the spec verbatim.

## Global Constraints

Every task's requirements implicitly include this section.

- **Python** ≥ 3.12; async throughout; `pytest` with `asyncio_mode=auto`.
- **New dependency:** `openai>=1.40` (added to `pyproject.toml` in Task 10; do not import it before then).
- **Ports are pure:** `core/ports/*` import only stdlib/pydantic/other `core` — no SQLAlchemy, no `openai`, no subprocess.
- **`core` imports nothing from outer rings;** bounded contexts stay mutually independent; **concrete adapters named only by `composition/`** (import-linter, extended in Task 10).
- **Multi-tenant:** transcript objects and `TranscriptRecord` rows are tenant-scoped exactly like movies/clips; a cross-tenant test guards it.
- **Workers are pure** `(task, ctx) -> WorkerResult` — no commit/ack/dedup; **idempotent** (skip if already `TRANSCRIBED`, so a redelivery never re-calls the API).
- **CI default = fakes:** the full `pytest` run uses `video=fake`, `stt=fake` — deterministic, offline, free, green. Real adapters are **opt-in gated**: ffmpeg tests skip unless `ffmpeg` is on PATH (`VPIPE_FFMPEG=1`); OpenAI tests skip unless `OPENAI_API_KEY` set (`VPIPE_OPENAI=1`).
- **Secrets:** `OPENAI_API_KEY` only via env / pydantic-settings secret source; never a committed literal; the real adapter refuses to construct without a key.
- **Resilience mapping (adapter boundary):** transient failures (HTTP 429/5xx, timeouts, connection errors) → `RetryableError`; terminal (400/401/unsupported/too-large) → plain exception (runner → DLQ).
- **ruff clean** (`datetime.UTC` alias, PK `mapped_column(Uuid(), primary_key=True)`), **lint-imports green**, on every task.
- **TDD:** each Step is one action; real test + real implementation code in every code step; no placeholders. **Commits:** conventional (`feat:`/`test:`/`chore:`/`docs:`).

---

### Task 1: VIDEO + STT ports

**Files:**
- Create: `src/vpipe/core/ports/video.py`
- Create: `src/vpipe/core/ports/stt.py`
- Test: `tests/unit/test_ports_media.py`

**Interfaces:**
- Consumes: nothing new (stdlib + pydantic).
- Produces (later tasks rely on these VERBATIM):
  - `video.py`: `MediaInfo` (frozen slots dataclass: `duration: float`, `has_audio: bool`, `container: str | None = None`, `video_codec: str | None = None`, `audio_codec: str | None = None`); `VideoProcessor(ABC)` with `async def probe(self, path: Path) -> MediaInfo` and `async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None`.
  - `stt.py`: `TranscriptSegment(BaseModel)` (`start: float`, `end: float`, `text: str`); `Transcript(BaseModel)` (`language: str`, `text: str`, `segments: list[TranscriptSegment]`); `SpeechToText(ABC)` with `async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript`.

- [ ] **Step 1: Write the failing test** — `tests/unit/test_ports_media.py`

```python
"""Ports for video processing and speech-to-text (pure ABCs + models)."""
from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.ports.stt import SpeechToText, Transcript, TranscriptSegment
from vpipe.core.ports.video import MediaInfo, VideoProcessor


def test_media_info_is_frozen() -> None:
    info = MediaInfo(duration=12.5, has_audio=True)
    assert info.duration == 12.5 and info.has_audio is True
    with pytest.raises((AttributeError, TypeError)):
        info.duration = 1.0  # type: ignore[misc]


def test_transcript_models_validate() -> None:
    t = Transcript(
        language="en",
        text="hello world",
        segments=[TranscriptSegment(start=0.0, end=1.0, text="hello world")],
    )
    assert t.segments[0].end == 1.0
    # extra fields are rejected
    with pytest.raises(ValueError):
        Transcript(language="en", text="x", segments=[], bogus=1)  # type: ignore[call-arg]


def test_ports_are_abstract() -> None:
    with pytest.raises(TypeError):
        VideoProcessor()  # type: ignore[abstract]
    with pytest.raises(TypeError):
        SpeechToText()  # type: ignore[abstract]


def test_port_method_signatures_present() -> None:
    assert VideoProcessor.probe.__isabstractmethod__
    assert VideoProcessor.extract_audio.__isabstractmethod__
    assert SpeechToText.transcribe.__isabstractmethod__
    # signatures accept a Path (compile-time contract; runtime smoke here)
    assert Path  # imported and used by consumers
```

- [ ] **Step 2: Run it, see it FAIL**

Run: `.venv/bin/python -m pytest tests/unit/test_ports_media.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'vpipe.core.ports.video'`.

- [ ] **Step 3: Implement `src/vpipe/core/ports/video.py`**

```python
"""Video-processing port. Inc 2 subset: probe + audio extraction on local files.

Cut/render methods are added behind THIS same port in increment 4. Adapters
operate on local temp Paths; the Transcription worker owns the storage I/O.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class MediaInfo:
    """Result of probing a media file."""

    duration: float
    has_audio: bool
    container: str | None = None
    video_codec: str | None = None
    audio_codec: str | None = None


class VideoProcessor(ABC):
    """Extracts information and audio from a media file on the local filesystem."""

    @abstractmethod
    async def probe(self, path: Path) -> MediaInfo:
        """Return container/stream info for the media file at ``path``."""

    @abstractmethod
    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:
        """Extract the audio track of ``src`` into ``dst`` in ``fmt``."""
```

- [ ] **Step 4: Implement `src/vpipe/core/ports/stt.py`**

```python
"""Speech-to-text port. Adapters transcribe a local audio file into a Transcript."""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from pydantic import BaseModel, ConfigDict


class TranscriptSegment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start: float
    end: float
    text: str


class Transcript(BaseModel):
    model_config = ConfigDict(extra="forbid")

    language: str
    text: str
    segments: list[TranscriptSegment]


class SpeechToText(ABC):
    @abstractmethod
    async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript:
        """Transcribe the audio file at ``audio`` into a :class:`Transcript`."""
```

- [ ] **Step 5: Run tests + lint, see PASS**

Run: `.venv/bin/python -m pytest tests/unit/test_ports_media.py -q && .venv/bin/ruff check src/vpipe/core/ports tests/unit/test_ports_media.py && .venv/bin/lint-imports`
Expected: tests pass; ruff clean; `Contracts: 3 kept, 0 broken`.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/core/ports/video.py src/vpipe/core/ports/stt.py tests/unit/test_ports_media.py
git commit -m "feat(ports): add VideoProcessor and SpeechToText ports"
```

---

### Task 2: Fake VIDEO + STT adapters

**Files:**
- Create: `src/vpipe/plugins/video_fake.py`
- Create: `src/vpipe/plugins/stt_fake.py`
- Test: `tests/unit/test_media_fakes.py`

**Interfaces:**
- Consumes: `VideoProcessor`, `MediaInfo` (T1); `SpeechToText`, `Transcript`, `TranscriptSegment` (T1); `PluginFactory`, `ProviderKind` (existing `core/ports/plugins.py`).
- Produces:
  - `FakeVideoProcessor(VideoProcessor)`: `probe` returns `MediaInfo(duration=_STUB_DURATION, has_audio=True, container="mp4")`; `extract_audio` writes `b"FAKE-AUDIO"` to `dst`. `_STUB_DURATION = 90.0`.
  - `FakeVideoFactory(PluginFactory)`: `kind=ProviderKind.VIDEO`, `name="fake"`, `config_model=_FakeVideoConfig` (empty BaseModel), `create(config) -> FakeVideoProcessor()`.
  - `FakeSttProvider(SpeechToText)`: `transcribe` returns a deterministic `Transcript` (`language="en"`, two segments) regardless of input.
  - `FakeSttFactory(PluginFactory)`: `kind=ProviderKind.STT`, `name="fake"`, `config_model=_FakeSttConfig`, `create(config) -> FakeSttProvider()`.

- [ ] **Step 1: Write the failing test** — `tests/unit/test_media_fakes.py`

```python
from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.ports.plugins import ProviderKind
from vpipe.plugins.stt_fake import FakeSttFactory, FakeSttProvider
from vpipe.plugins.video_fake import FakeVideoFactory, FakeVideoProcessor

pytestmark = pytest.mark.asyncio


async def test_fake_video_probe_and_extract(tmp_path: Path) -> None:
    v = FakeVideoProcessor()
    info = await v.probe(tmp_path / "in.mp4")
    assert info.has_audio is True and info.duration > 0
    dst = tmp_path / "out.mp3"
    await v.extract_audio(tmp_path / "in.mp4", dst)
    assert dst.exists() and dst.read_bytes()  # non-empty


async def test_fake_stt_is_deterministic(tmp_path: Path) -> None:
    s = FakeSttProvider()
    a = await s.transcribe(tmp_path / "a.mp3")
    b = await s.transcribe(tmp_path / "a.mp3")
    assert a == b
    assert a.language == "en" and len(a.segments) >= 1 and a.text


def test_factories_declare_kind_and_name() -> None:
    assert FakeVideoFactory.kind is ProviderKind.VIDEO and FakeVideoFactory.name == "fake"
    assert FakeSttFactory.kind is ProviderKind.STT and FakeSttFactory.name == "fake"
    assert isinstance(FakeVideoFactory().create(FakeVideoFactory.config_model()), FakeVideoProcessor)
    assert isinstance(FakeSttFactory().create(FakeSttFactory.config_model()), FakeSttProvider)
```

- [ ] **Step 2: Run it, see it FAIL** — `.venv/bin/python -m pytest tests/unit/test_media_fakes.py -q` → `ModuleNotFoundError`.

- [ ] **Step 3: Implement `src/vpipe/plugins/video_fake.py`**

```python
"""Deterministic offline VideoProcessor for local/CI (no ffmpeg)."""
from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.video import MediaInfo, VideoProcessor

_STUB_DURATION = 90.0
_FAKE_AUDIO = b"FAKE-AUDIO-BYTES"


class _FakeVideoConfig(BaseModel):
    pass


class FakeVideoProcessor(VideoProcessor):
    async def probe(self, path: Path) -> MediaInfo:  # noqa: ARG002 - deterministic stub
        return MediaInfo(duration=_STUB_DURATION, has_audio=True, container="mp4")

    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:  # noqa: ARG002
        dst.write_bytes(_FAKE_AUDIO)


class FakeVideoFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.VIDEO
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = _FakeVideoConfig

    def create(self, config: BaseModel) -> object:  # noqa: ARG002
        return FakeVideoProcessor()
```

- [ ] **Step 4: Implement `src/vpipe/plugins/stt_fake.py`**

```python
"""Deterministic offline SpeechToText for local/CI (no network)."""
from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.stt import SpeechToText, Transcript, TranscriptSegment


class _FakeSttConfig(BaseModel):
    pass


class FakeSttProvider(SpeechToText):
    async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript:  # noqa: ARG002
        segments = [
            TranscriptSegment(start=0.0, end=2.0, text="This is a fake transcript."),
            TranscriptSegment(start=2.0, end=4.0, text="It is deterministic for tests."),
        ]
        return Transcript(
            language=language or "en",
            text=" ".join(s.text for s in segments),
            segments=segments,
        )


class FakeSttFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.STT
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = _FakeSttConfig

    def create(self, config: BaseModel) -> object:  # noqa: ARG002
        return FakeSttProvider()
```

- [ ] **Step 5: Run tests + lint** — `.venv/bin/python -m pytest tests/unit/test_media_fakes.py -q && .venv/bin/ruff check src/vpipe/plugins/video_fake.py src/vpipe/plugins/stt_fake.py tests/unit/test_media_fakes.py && .venv/bin/lint-imports` → pass / clean / 3 kept.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/plugins/video_fake.py src/vpipe/plugins/stt_fake.py tests/unit/test_media_fakes.py
git commit -m "feat(plugins): add fake VideoProcessor and SpeechToText adapters"
```

---

### Task 3: Movie `TRANSCRIBED` status + `TranscriptGenerated` event

**Files:**
- Modify: `src/vpipe/contexts/movies/domain.py`
- Modify: `src/vpipe/contexts/movies/integration.py`
- Test: `tests/unit/test_movie_domain.py` (extend)

**Interfaces:**
- Consumes: existing `Movie`, `MovieStatus`, `make_meta`, `_record` pattern; `register` (T3-of-inc-0-1).
- Produces:
  - `MovieStatus.TRANSCRIBED` (value `"transcribed"`); allowed transitions become `REGISTERED→{SCANNED,FAILED}`, `SCANNED→{TRANSCRIBED,FAILED}`, `TRANSCRIBED→{ANALYZED,FAILED}`, `ANALYZED→{FAILED}`, `FAILED→{}`.
  - `Movie.mark_transcribed(self, *, bucket: str, key: str, language: str, segment_count: int) -> None` — guard-first (validate `segment_count >= 0` and non-empty `bucket`/`key`/`language` BEFORE `_transition`), transitions `SCANNED→TRANSCRIBED`, records `TranscriptGenerated`.
  - `integration.py`: `TranscriptGenerated` (event_type `"transcript.generated"`, `@register`) with fields `movie_id: UUID`, `bucket: str`, `key: str`, `language: str`, `segment_count: int`.

- [ ] **Step 1: Write the failing test** — append to `tests/unit/test_movie_domain.py`

```python
def test_mark_transcribed_transitions_and_records_event() -> None:
    m = Movie.register(
        tenant_id=new_tenant_id(), title="t", source="local_fs",
        language="en", source_path="movies/x.mp4",
    )
    m.mark_scanned(90.0)
    m.pull_events()  # drain add/scan
    m.mark_transcribed(bucket="media", key="transcripts/x.json", language="en", segment_count=2)
    assert m.status is MovieStatus.TRANSCRIBED
    events = m.pull_events()
    assert len(events) == 1
    ev, _meta = events[0]
    assert ev.event_type == "transcript.generated"
    assert ev.movie_id == m.id and ev.segment_count == 2 and ev.key == "transcripts/x.json"


def test_mark_transcribed_requires_scanned_first() -> None:
    m = Movie.register(
        tenant_id=new_tenant_id(), title="t", source="local_fs",
        language="en", source_path="movies/y.mp4",
    )
    # still REGISTERED -> illegal
    with pytest.raises(InvalidStateTransition):
        m.mark_transcribed(bucket="media", key="k", language="en", segment_count=1)


def test_mark_transcribed_rejects_bad_input_without_transitioning() -> None:
    m = Movie.register(
        tenant_id=new_tenant_id(), title="t", source="local_fs",
        language="en", source_path="movies/z.mp4",
    )
    m.mark_scanned(90.0)
    with pytest.raises(InvariantViolation):
        m.mark_transcribed(bucket="", key="k", language="en", segment_count=1)
    assert m.status is MovieStatus.SCANNED  # unchanged
```

(Ensure the test file already imports `MovieStatus`, `InvalidStateTransition`, `InvariantViolation`, `new_tenant_id` — add any missing import.)

- [ ] **Step 2: Run it, see it FAIL** — `.venv/bin/python -m pytest tests/unit/test_movie_domain.py -q` → FAIL (`TRANSCRIBED` / `mark_transcribed` missing).

- [ ] **Step 3: Implement in `domain.py`** — add `TRANSCRIBED = "transcribed"` to `MovieStatus`; update the `_ALLOWED` transition map to insert `TRANSCRIBED` between `SCANNED` and `ANALYZED`:

```python
_ALLOWED: dict[MovieStatus, set[MovieStatus]] = {
    MovieStatus.REGISTERED: {MovieStatus.SCANNED, MovieStatus.FAILED},
    MovieStatus.SCANNED: {MovieStatus.TRANSCRIBED, MovieStatus.FAILED},
    MovieStatus.TRANSCRIBED: {MovieStatus.ANALYZED, MovieStatus.FAILED},
    MovieStatus.ANALYZED: {MovieStatus.FAILED},
    MovieStatus.FAILED: set(),
}
```

and add the mutator (mirroring `mark_analyzed`'s guard-first pattern):

```python
def mark_transcribed(self, *, bucket: str, key: str, language: str, segment_count: int) -> None:
    """Record that a transcript exists for this movie (SCANNED -> TRANSCRIBED)."""
    if not bucket or not key or not language:
        raise InvariantViolation("transcript ref/language must be non-empty")
    if segment_count < 0:
        raise InvariantViolation("segment_count must be >= 0")
    self._transition(MovieStatus.TRANSCRIBED)
    from vpipe.contexts.movies.integration import TranscriptGenerated

    self._record(
        TranscriptGenerated(
            movie_id=self.id,
            bucket=bucket,
            key=key,
            language=language,
            segment_count=segment_count,
        )
    )
```

> Note: `MovieAnalysis` (inc 3) will require `TRANSCRIBED` before `ANALYZED`; for inc 2 the stub `MovieAnalysis` runs after transcription, so update its status guard in Task 7 accordingly if needed (the stub currently guards `status != SCANNED`).

- [ ] **Step 4: Implement `TranscriptGenerated` in `integration.py`**

```python
@register
class TranscriptGenerated(DomainEvent):
    event_type: ClassVar[str] = "transcript.generated"
    movie_id: UUID
    bucket: str
    key: str
    language: str
    segment_count: int
```

- [ ] **Step 5: Run tests + lint** — `.venv/bin/python -m pytest tests/unit/test_movie_domain.py -q && .venv/bin/ruff check src/vpipe/contexts/movies && .venv/bin/lint-imports` → pass / clean / 3 kept.

- [ ] **Step 6: Commit**

```bash
git add src/vpipe/contexts/movies/domain.py src/vpipe/contexts/movies/integration.py tests/unit/test_movie_domain.py
git commit -m "feat(movies): add TRANSCRIBED status + TranscriptGenerated event"
```

---

### Task 4: `TranscriptRecord` — model, ORM, repository, UoW wiring

**Files:**
- Modify: `src/vpipe/contexts/movies/domain.py` (add `TranscriptRecord` value model)
- Modify: `src/vpipe/contexts/movies/infrastructure.py` (`TranscriptRecordORM` + `SqlAlchemyTranscriptRepository`)
- Modify: `src/vpipe/core/ports/repository.py` (`TranscriptRepository` Protocol + `UnitOfWork.transcripts`)
- Modify: `src/vpipe/persistence/unit_of_work.py` (build `self.transcripts` in `__aenter__`)
- Test: `tests/integration/test_transcript_repository.py`

**Interfaces:**
- Consumes: `Base`, `TenantMixin`, `TimestampMixin`, `Uuid` (persistence base); tenant-scoping pattern from `SqlAlchemyMovieRepository`; `TenantContext`, `MovieId`, ids.
- Produces:
  - `domain.TranscriptRecord(BaseModel)`: `id: UUID`, `tenant_id: TenantId`, `movie_id: MovieId`, `language: str`, `segment_count: int`, `bucket: str`, `key: str`, `created_at: datetime`.
  - `TranscriptRecordORM(Base, TenantMixin, TimestampMixin)`: `__tablename__="transcripts"`, cols `id, tenant_id, movie_id, language, segment_count, bucket, key`, `UniqueConstraint(tenant_id, movie_id, name="uq_transcripts_tenant_movie")`.
  - `TranscriptRepository(Protocol)`: `async def add(self, rec: TranscriptRecord) -> TranscriptRecord`, `async def get_for_movie(self, movie_id: UUID) -> TranscriptRecord | None`.
  - `UnitOfWork.transcripts: TranscriptRepository`; concrete `SqlAlchemyUnitOfWork.transcripts` built in `__aenter__`, tenant-scoped, raising `CrossTenantAccess` on mismatch.

- [ ] **Step 1: Write the failing test** — `tests/integration/test_transcript_repository.py`

```python
from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy.exc import IntegrityError

from vpipe.contexts.movies.domain import TranscriptRecord
from vpipe.contexts.movies.infrastructure import SqlAlchemyTranscriptRepository, TranscriptRecordORM
from vpipe.core.errors import CrossTenantAccess
from vpipe.core.ids import new_movie_id, new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory

pytestmark = pytest.mark.asyncio


def _rec(tenant, movie_id) -> TranscriptRecord:
    return TranscriptRecord(
        id=uuid4(), tenant_id=tenant.tenant_id, movie_id=movie_id,
        language="en", segment_count=2, bucket="media",
        key=f"transcripts/{movie_id}.json", created_at=datetime.now(UTC),
    )


async def _sf(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / f'{uuid4().hex}.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return create_session_factory(engine)


async def test_add_and_get_for_movie_is_tenant_scoped(tmp_path) -> None:
    sf = await _sf(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    movie_id = new_movie_id()
    async with sf() as session:
        repo = SqlAlchemyTranscriptRepository(session, tenant)
        await repo.add(_rec(tenant, movie_id))
        await session.commit()
    async with sf() as session:
        got = await SqlAlchemyTranscriptRepository(session, tenant).get_for_movie(movie_id)
        assert got is not None and got.segment_count == 2
        other = TenantContext(tenant_id=new_tenant_id())
        assert await SqlAlchemyTranscriptRepository(session, other).get_for_movie(movie_id) is None


async def test_unique_per_tenant_movie(tmp_path) -> None:
    sf = await _sf(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    movie_id = new_movie_id()
    async with sf() as session:
        repo = SqlAlchemyTranscriptRepository(session, tenant)
        await repo.add(_rec(tenant, movie_id))
        await repo.add(_rec(tenant, movie_id))
        with pytest.raises(IntegrityError):
            await session.commit()


async def test_add_cross_tenant_raises(tmp_path) -> None:
    sf = await _sf(tmp_path)
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    async with sf() as session:
        repo_b = SqlAlchemyTranscriptRepository(session, tenant_b)
        with pytest.raises(CrossTenantAccess):
            await repo_b.add(_rec(tenant_a, new_movie_id()))
```

- [ ] **Step 2: Run it, see it FAIL** — import errors (`TranscriptRecord`, ORM, repo missing).

- [ ] **Step 3: Add `TranscriptRecord` to `movies/domain.py`**

```python
class TranscriptRecord(BaseModel):
    """DB source-of-truth that a transcript object exists for a movie."""

    model_config = ConfigDict(extra="forbid")

    id: UUID
    tenant_id: TenantId
    movie_id: MovieId
    language: str
    segment_count: int
    bucket: str
    key: str
    created_at: datetime
```

- [ ] **Step 4: Add ORM + repository to `movies/infrastructure.py`** (follow `SqlAlchemyMovieRepository`'s tenant-scoping + `_guard_tenant` pattern exactly)

```python
class TranscriptRecordORM(Base, TenantMixin, TimestampMixin):
    __tablename__ = "transcripts"
    __table_args__ = (
        UniqueConstraint("tenant_id", "movie_id", name="uq_transcripts_tenant_movie"),
    )
    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    movie_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    language: Mapped[str] = mapped_column(String)
    segment_count: Mapped[int] = mapped_column(Integer)
    bucket: Mapped[str] = mapped_column(String)
    key: Mapped[str] = mapped_column(String)


class SqlAlchemyTranscriptRepository:
    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant

    def _to_domain(self, row: TranscriptRecordORM) -> TranscriptRecord:
        if row.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(f"transcript {row.id} belongs to another tenant")
        return TranscriptRecord(
            id=row.id, tenant_id=row.tenant_id, movie_id=row.movie_id,
            language=row.language, segment_count=row.segment_count,
            bucket=row.bucket, key=row.key, created_at=row.created_at,
        )

    async def add(self, rec: TranscriptRecord) -> TranscriptRecord:
        if rec.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess("cannot add a transcript for another tenant")
        self._session.add(
            TranscriptRecordORM(
                id=rec.id, tenant_id=self._tenant.tenant_id, movie_id=rec.movie_id,
                language=rec.language, segment_count=rec.segment_count,
                bucket=rec.bucket, key=rec.key,
            )
        )
        await self._session.flush()
        return rec

    async def get_for_movie(self, movie_id: UUID) -> TranscriptRecord | None:
        stmt = select(TranscriptRecordORM).where(
            TranscriptRecordORM.tenant_id == self._tenant.tenant_id,
            TranscriptRecordORM.movie_id == movie_id,
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return self._to_domain(row) if row is not None else None
```

(Add any missing imports: `Integer`, `UniqueConstraint`, `Mapped`, `mapped_column`, `Uuid`, `CrossTenantAccess`, `TranscriptRecord`, `datetime`.)

- [ ] **Step 5: Declare in the port** — add to `core/ports/repository.py`:

```python
class TranscriptRepository(Protocol):
    async def add(self, rec: "TranscriptRecord") -> "TranscriptRecord": ...
    async def get_for_movie(self, movie_id: UUID) -> "TranscriptRecord | None": ...
```

and add `transcripts: TranscriptRepository` to the `UnitOfWork` Protocol. Under `TYPE_CHECKING`, import `TranscriptRecord` from `vpipe.contexts.movies.domain` for the annotation.

- [ ] **Step 6: Wire the concrete UoW** — in `persistence/unit_of_work.py::__aenter__`, after building `self.clips`:

```python
from vpipe.contexts.movies.infrastructure import SqlAlchemyTranscriptRepository
self.transcripts = SqlAlchemyTranscriptRepository(self._session, self.tenant)
```

and declare `self.transcripts: SqlAlchemyTranscriptRepository | None = None` in `__init__`.

- [ ] **Step 7: Run tests + lint** — `.venv/bin/python -m pytest tests/integration/test_transcript_repository.py -q && .venv/bin/python -m pytest -q && .venv/bin/ruff check src/vpipe && .venv/bin/lint-imports` → all pass / clean / 3 kept.

- [ ] **Step 8: Commit**

```bash
git add src/vpipe/contexts/movies/domain.py src/vpipe/contexts/movies/infrastructure.py \
        src/vpipe/core/ports/repository.py src/vpipe/persistence/unit_of_work.py \
        tests/integration/test_transcript_repository.py
git commit -m "feat(movies): TranscriptRecord ORM + tenant-scoped repository + UoW wiring"
```

---

### Task 5: Alembic migration `0002` — `transcripts` table

**Files:**
- Create: `migrations/versions/0002_transcripts.py`
- Modify: `migrations/env.py` (already imports `vpipe.contexts.movies.infrastructure` — the new ORM is picked up automatically; verify)
- Modify: `tests/integration/test_migrations.py` (add `"transcripts"` to `CORE_TABLES`)

**Interfaces:**
- Consumes: the `TranscriptRecordORM` shape (T4). `down_revision = "0001"`.
- Produces: `transcripts` table matching `TranscriptRecordORM` column-for-column (drift-guard column-locks it).

- [ ] **Step 1: Write the failing test** — extend `tests/integration/test_migrations.py`: add `"transcripts"` to the `CORE_TABLES` set. The existing `test_migration_columns_match_orm_metadata` and `test_upgrade_head_creates_core_tables` now assert the table exists and matches the ORM.

- [ ] **Step 2: Run it, see it FAIL** — `.venv/bin/python -m pytest tests/integration/test_migrations.py -q` → FAIL (`transcripts` missing from the migration).

- [ ] **Step 3: Create `migrations/versions/0002_transcripts.py`**

```python
"""increment 2: transcripts table

Revision ID: 0002
Revises: 0001
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def _timestamps() -> tuple[sa.Column, sa.Column]:
    return (
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )


def upgrade() -> None:
    op.create_table(
        "transcripts",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("movie_id", sa.Uuid(), nullable=False),
        sa.Column("language", sa.String(), nullable=False),
        sa.Column("segment_count", sa.Integer(), nullable=False),
        sa.Column("bucket", sa.String(), nullable=False),
        sa.Column("key", sa.String(), nullable=False),
        *_timestamps(),
        sa.UniqueConstraint("tenant_id", "movie_id", name="uq_transcripts_tenant_movie"),
    )
    op.create_index("ix_transcripts_tenant_id", "transcripts", ["tenant_id"])
    op.create_index("ix_transcripts_movie_id", "transcripts", ["movie_id"])


def downgrade() -> None:
    op.drop_table("transcripts")
```

- [ ] **Step 4: Run tests + lint** — `.venv/bin/python -m pytest tests/integration/test_migrations.py -q && .venv/bin/ruff check migrations && .venv/bin/lint-imports` → pass / clean / 3 kept. (If the drift guard flags a column mismatch, align the migration to the ORM — the ORM wins.)

- [ ] **Step 5: Commit**

```bash
git add migrations/versions/0002_transcripts.py tests/integration/test_migrations.py
git commit -m "feat(migrations): add transcripts table (0002)"
```

---

### Task 6: `LibraryScanner` uses real `probe` for duration

**Files:**
- Modify: `src/vpipe/workers/library_scanner.py`
- Test: `tests/unit/test_workers.py` (extend the library-scanner tests)

**Interfaces:**
- Consumes: `VideoProcessor` (T1) via `ctx.resolver.resolve(ProviderKind.VIDEO)`; `StorageProvider` via `ctx.resolver.resolve(ProviderKind.STORAGE)`; existing `Movie.mark_scanned`.
- Produces: `LibraryScanner.handle` streams the source object to a temp file, `probe`s it for `duration`, and calls `movie.mark_scanned(info.duration)`. Behavior on a movie not `REGISTERED` is unchanged (idempotent no-op).

- [ ] **Step 1: Write the failing test** — extend `tests/unit/test_workers.py`. Update the fake `WorkerContext`/resolver used by the library-scanner tests so `resolver.resolve(VIDEO)` returns a `FakeVideoProcessor` and `resolve(STORAGE)` returns a fake storage that yields bytes for the source key. Assert the scanned duration equals `FakeVideoProcessor`'s stub duration (90.0), not the old hardcoded stub.

```python
async def test_library_scanner_sets_duration_from_probe() -> None:
    movie = _registered_movie()  # existing helper -> status REGISTERED
    ctx = _fake_ctx(movie, video=FakeVideoProcessor(), storage=_FakeStorageWithObject(movie.source_path))
    result = await LibraryScanner().handle(_task_for(movie), ctx)
    assert ctx.uow.movies.saved.duration == 90.0  # FakeVideoProcessor stub duration
    assert any(e.event_type == "movie.scanned" for e, _ in result.events)
```

(Reuse/extend the existing fakes in the test module. `_FakeStorageWithObject` implements `get(ref)` yielding a small byte chunk for the source key.)

- [ ] **Step 2: Run it, see it FAIL** — the scanner still writes the old `_STUB_DURATION_S`.

- [ ] **Step 3: Implement** — rewrite `LibraryScanner.handle` to probe the real source:

```python
async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
    movie = await ctx.uow.movies.get(MovieId(UUID(task.entity_id)))
    if movie is None:
        raise InvariantViolation(f"movie {task.entity_id} not found")
    if movie.status is not MovieStatus.REGISTERED:
        return WorkerResult()  # idempotent: already scanned/failed

    storage = ctx.resolver.resolve(ProviderKind.STORAGE)
    video = ctx.resolver.resolve(ProviderKind.VIDEO)
    src_ref = ObjectRef(bucket=_MEDIA_BUCKET, key=movie.source_path)
    with tempfile.TemporaryDirectory() as td:
        src_path = Path(td) / "source"
        await _download(storage, src_ref, src_path)   # stream get() -> file
        info = await video.probe(src_path)
    movie.mark_scanned(info.duration)
    await ctx.uow.movies.update(movie)
    return WorkerResult(events=movie.pull_events())
```

Add a small module-level `_download(storage, ref, path)` helper that iterates `storage.get(ref)` (an `AsyncIterator[bytes]`) writing to `path`, and `_MEDIA_BUCKET = "media"`. Import `tempfile`, `Path`, `ObjectRef`, `ProviderKind`, `UUID`, `MovieId`, `MovieStatus`, `InvariantViolation`.

- [ ] **Step 4: Run tests + lint** — `.venv/bin/python -m pytest tests/unit/test_workers.py -q && .venv/bin/ruff check src/vpipe/workers/library_scanner.py && .venv/bin/lint-imports` → pass / clean / 3 kept.

- [ ] **Step 5: Commit**

```bash
git add src/vpipe/workers/library_scanner.py tests/unit/test_workers.py
git commit -m "feat(workers): LibraryScanner probes source duration via VideoProcessor"
```

---

### Task 7: `Transcription` worker

**Files:**
- Create: `src/vpipe/workers/transcription.py`
- Test: `tests/unit/test_transcription_worker.py`

**Interfaces:**
- Consumes: `Worker`, `WorkerContext`, `WorkerResult` (core); `VideoProcessor`/`SpeechToText`/`StorageProvider` via `ctx.resolver`; `ObjectRef` (storage); `Movie`/`MovieStatus`/`TranscriptRecord` (movies); `ctx.uow.transcripts`; `RetryableError` (errors); `new` id helper.
- Produces: `Transcription(Worker)`, `task_type="transcription"`. `handle`: (1) reload movie; **idempotent** — if `status is TRANSCRIBED` (or `transcripts.get_for_movie` exists) return empty `WorkerResult`; (2) stream source → temp; `video.extract_audio` → temp audio; `stt.transcribe`; (3) `storage.put(transcript_ref, json_bytes)` at `transcripts/{movie_id}.json`; (4) `uow.transcripts.add(TranscriptRecord)`; `movie.mark_transcribed(...)`; `uow.movies.update`; return `WorkerResult(events=movie.pull_events())`.

- [ ] **Step 1: Write the failing test** — `tests/unit/test_transcription_worker.py`

```python
from __future__ import annotations

import pytest

from vpipe.core.ports.video import MediaInfo
from vpipe.plugins.stt_fake import FakeSttProvider
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.transcription import Transcription
# plus the test module's shared fakes: FakeUoW, FakeResolver, FakeStorage, _task_for, _scanned_movie

pytestmark = pytest.mark.asyncio


async def test_transcription_happy_path() -> None:
    movie = _scanned_movie()  # status SCANNED
    storage = _FakeStorageWithObject(movie.source_path)
    ctx = _fake_ctx(movie, video=FakeVideoProcessor(), stt=FakeSttProvider(), storage=storage)
    result = await Transcription().handle(_task_for(movie), ctx)
    # movie transcribed + event emitted
    assert movie.status.value == "transcribed"
    assert any(e.event_type == "transcript.generated" for e, _ in result.events)
    # transcript object written to storage under transcripts/<movie_id>.json
    key = f"transcripts/{movie.id}.json"
    assert storage.put_calls and any(k.endswith(key) for k in storage.put_keys)
    # DB record added
    assert ctx.uow.transcripts.added and ctx.uow.transcripts.added[-1].segment_count == 2


async def test_transcription_is_idempotent_when_already_transcribed() -> None:
    movie = _transcribed_movie()  # status TRANSCRIBED already
    video, stt = _SpyVideo(), _SpyStt()
    ctx = _fake_ctx(movie, video=video, stt=stt, storage=_FakeStorageWithObject(movie.source_path))
    result = await Transcription().handle(_task_for(movie), ctx)
    assert result.events == []              # no new events
    assert video.calls == 0 and stt.calls == 0   # provider NOT invoked (no re-pay)


async def test_transcription_maps_transient_stt_error_to_retryable() -> None:
    movie = _scanned_movie()
    ctx = _fake_ctx(movie, video=FakeVideoProcessor(), stt=_TransientStt(), storage=_FakeStorageWithObject(movie.source_path))
    with pytest.raises(RetryableError):
        await Transcription().handle(_task_for(movie), ctx)
```

(Add the small spies/fakes: `_SpyVideo`/`_SpyStt` count calls; `_TransientStt.transcribe` raises `RetryableError`; `_FakeStorageWithObject` records `put` keys and yields source bytes on `get`.)

- [ ] **Step 2: Run it, see it FAIL** — `ModuleNotFoundError: vpipe.workers.transcription`.

- [ ] **Step 3: Implement `src/vpipe/workers/transcription.py`**

```python
"""Transcription worker: source video -> audio (ffmpeg) -> transcript (STT) -> stored."""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar
from uuid import UUID, uuid4

from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult
from vpipe.contexts.movies.domain import Movie, MovieStatus, TranscriptRecord

_MEDIA_BUCKET = "media"


async def _download(storage: object, ref: ObjectRef, path: Path) -> None:
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):  # type: ignore[attr-defined]
            fh.write(chunk)


class Transcription(Worker):
    task_type: ClassVar[str] = "transcription"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie: Movie | None = await ctx.uow.movies.get(UUID(task.entity_id))  # type: ignore[assignment]
        if movie is None:
            raise InvariantViolation(f"movie {task.entity_id} not found")
        # Idempotency: never re-pay the STT API on redelivery.
        if movie.status is MovieStatus.TRANSCRIBED:
            return WorkerResult()
        if await ctx.uow.transcripts.get_for_movie(movie.id) is not None:
            return WorkerResult()

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        video = ctx.resolver.resolve(ProviderKind.VIDEO)
        stt = ctx.resolver.resolve(ProviderKind.STT)

        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "source"
            await _download(storage, ObjectRef(bucket=_MEDIA_BUCKET, key=movie.source_path), src)
            audio = Path(td) / "audio.mp3"
            await video.extract_audio(src, audio)                       # may raise RetryableError
            transcript = await stt.transcribe(audio, language=movie.language)  # may raise RetryableError

        key = f"transcripts/{movie.id}.json"
        ref = ObjectRef(bucket=_MEDIA_BUCKET, key=key)
        await storage.put(ref, transcript.model_dump_json().encode("utf-8"), content_type="application/json")

        await ctx.uow.transcripts.add(
            TranscriptRecord(
                id=uuid4(), tenant_id=ctx.tenant.tenant_id, movie_id=movie.id,
                language=transcript.language, segment_count=len(transcript.segments),
                bucket=_MEDIA_BUCKET, key=key, created_at=ctx.clock.now(),
            )
        )
        movie.mark_transcribed(
            bucket=_MEDIA_BUCKET, key=key,
            language=transcript.language, segment_count=len(transcript.segments),
        )
        await ctx.uow.movies.update(movie)
        return WorkerResult(events=movie.pull_events())
```

> The `RetryableError` propagation is realized by the STT/video *adapters* (Task 10) raising it on transient failure; the worker does not catch it — the runner does. The unit test's `_TransientStt` simulates that.

- [ ] **Step 4: Run tests + lint** — `.venv/bin/python -m pytest tests/unit/test_transcription_worker.py -q && .venv/bin/ruff check src/vpipe/workers/transcription.py && .venv/bin/lint-imports` → pass / clean / 3 kept.

- [ ] **Step 5: Commit**

```bash
git add src/vpipe/workers/transcription.py tests/unit/test_transcription_worker.py
git commit -m "feat(workers): add Transcription worker (extract audio -> STT -> stored transcript)"
```

---

### Task 8: Config, composition, pipeline stage, and `ingest` CLI

**Files:**
- Modify: `src/vpipe/core/config.py` (video/stt provider knobs + OpenAI settings)
- Modify: `src/vpipe/composition/registry.py` (`VIDEO_FACTORIES`, `STT_FACTORIES`; register the fakes)
- Modify: `src/vpipe/composition/container.py` (register video/stt factories; resolver resolves them)
- Modify: `src/vpipe/plugins/registry.py` (`ConfiguredResolver` resolves VIDEO/STT via registry defaults)
- Modify: `config/base.yaml`, `config/local.yaml`, `config/docker.yaml`
- Modify: `config/pipelines/clip_pipeline.yaml` (add `transcription` stage)
- Modify: `src/vpipe/composition/workers.py` (register `Transcription` in the worker registry)
- Modify: `src/vpipe/workers/movie_analysis.py` (advance the status guard past `TRANSCRIBED`)
- Modify: `src/vpipe/interfaces/cli.py` (`ingest` command)
- Test: `tests/integration/test_container_media.py`, extend `tests/integration/test_container_local.py`, `tests/unit/test_workers.py`

> **Critical ordering fix:** inserting `TRANSCRIBED` between `SCANNED` and `ANALYZED` changes what state `MovieAnalysis` sees. The inc-0+1 stub `MovieAnalysis` guards `status != SCANNED` and would now no-op on a `TRANSCRIBED` movie → the workflow stalls. Step 6b updates the guard to `TRANSCRIBED`. (`mark_analyzed` itself needs no change — it calls `_transition(ANALYZED)`, and `TRANSCRIBED→ANALYZED` is now the allowed edge.)

**Interfaces:**
- Consumes: everything from T1–T7; existing `Settings`, `build_container`, `ConfiguredResolver`, `build_worker_registry`, `RegisterMovie`.
- Produces:
  - `Settings.video.provider: Literal["fake","ffmpeg"] = "fake"`; `Settings.stt.provider: Literal["fake","openai"] = "fake"`; `Settings.stt.openai_model: str = "whisper-1"`; `Settings.stt.openai_api_key: str | None = None` (from env/secret).
  - Registry `VIDEO_FACTORIES = [FakeVideoFactory()]`, `STT_FACTORIES = [FakeSttFactory()]` (Task 10 appends the real ones).
  - `ConfiguredResolver.resolve(VIDEO|STT)` returns the configured provider (no tenant wrapper — they take local paths).
  - `clip_pipeline.yaml` stage list: `library_scanner (on movie.scanned) → transcription (on transcript.generated) → movie_analysis (on movie.analyzed) → clip_discovery (on clip.discovered, join_count_from: candidate_spans)`.
  - `build_worker_registry` includes `transcription` → `Transcription()`.
  - CLI `ingest FILE --title --source --language [--tenant]`: streams FILE into tenant-scoped storage under `media/<key>` and calls `RegisterMovie` with `source_path=<key>`.

- [ ] **Step 1: Write the failing test** — `tests/integration/test_container_media.py`

```python
import pytest

from vpipe.composition.container import build_container
from vpipe.core.config import load_settings
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.tenancy import TenantContext
from vpipe.core.ids import new_tenant_id
from vpipe.plugins.stt_fake import FakeSttProvider
from vpipe.plugins.video_fake import FakeVideoProcessor

pytestmark = pytest.mark.asyncio


async def test_local_container_resolves_fake_media_providers() -> None:
    container, stack = await build_container(load_settings("local"))
    try:
        resolver = container.resolver_factory(TenantContext(tenant_id=new_tenant_id()))
        assert isinstance(resolver.resolve(ProviderKind.VIDEO), FakeVideoProcessor)
        assert isinstance(resolver.resolve(ProviderKind.STT), FakeSttProvider)
    finally:
        await stack.aclose()


def test_clip_pipeline_has_transcription_stage() -> None:
    from vpipe.core.pipeline import load_pipeline
    cfg = load_pipeline("config/pipelines/clip_pipeline.yaml")
    stages = [s.worker for s in cfg.stages]
    assert stages == ["library_scanner", "transcription", "movie_analysis", "clip_discovery"]
    # transcription advances on transcript.generated
    tr = next(s for s in cfg.stages if s.worker == "transcription")
    assert tr.on_event == "transcript.generated"
```

- [ ] **Step 2: Run it, see it FAIL** — resolver has no VIDEO/STT; pipeline lacks the stage.

- [ ] **Step 3: Implement config** — add nested `VideoSettings{provider}`, extend `SttSettings{provider, openai_model, openai_api_key}` to `Settings` in `core/config.py`. `openai_api_key` reads from env `OPENAI_API_KEY` (pydantic-settings env source already covers nested via the existing customise-sources stack; alias if needed).

- [ ] **Step 4: Implement registry + resolver** — add `VIDEO_FACTORIES`/`STT_FACTORIES` to `composition/registry.py` (the two fakes). In `composition/container.py`, register those factories into the `InMemoryPluginRegistry`. In `plugins/registry.py::ConfiguredResolver.resolve`, handle `ProviderKind.VIDEO`/`ProviderKind.STT` by returning `registry.get(kind, defaults[kind].name)` — no tenant-scoping wrapper (paths, not ObjectRefs). Pass the video/stt default names into the resolver's `defaults` the same way storage's default is passed.

- [ ] **Step 5: Implement config YAML + pipeline stage** — `config/base.yaml` gains `video: {provider: fake}` and `stt: {provider: fake, openai_model: whisper-1}`; `local.yaml` keeps fakes; `docker.yaml` sets `video: {provider: ffmpeg}`, `stt: {provider: openai}`. Insert the `transcription` stage into `config/pipelines/clip_pipeline.yaml` between `library_scanner` and `movie_analysis`:

```yaml
  - name: transcribe
    worker: transcription
    on_event: transcript.generated
```

- [ ] **Step 6: Register the worker** — in `composition/workers.py::build_worker_registry`, add `Transcription()` under key `"transcription"`. (No engine change — the reducer is generic; the new stage flows from config.)

- [ ] **Step 6b: Fix the `MovieAnalysis` status guard** — first add a failing test to `tests/unit/test_workers.py`:

```python
async def test_movie_analysis_runs_on_transcribed_movie() -> None:
    movie = _transcribed_movie()  # status TRANSCRIBED (helper builds REGISTERED->SCANNED->TRANSCRIBED)
    ctx = _fake_ctx(movie)
    result = await MovieAnalysis().handle(_task_for(movie), ctx)
    assert movie.status.value == "analyzed"
    assert any(e.event_type == "movie.analyzed" for e, _ in result.events)
```

Run it (FAIL: the current guard `status != SCANNED` skips a `TRANSCRIBED` movie). Then in `src/vpipe/workers/movie_analysis.py` change the idempotency/precondition guard from `if movie.status != MovieStatus.SCANNED:` to `if movie.status != MovieStatus.TRANSCRIBED:` (so it runs on a transcribed movie and no-ops once `ANALYZED`). Re-run: PASS. Keep the existing already-analyzed idempotency behavior intact.

- [ ] **Step 7: Add the `ingest` CLI** — in `interfaces/cli.py`:

```python
@app.command()
def ingest(file: str, title: str, source: str = "local_fs", language: str = "en",
           tenant: str | None = None) -> None:
    """Stream a local media FILE into object storage and register it as a Movie."""
    asyncio.run(_ingest(file, title, source, language, tenant))
```

`_ingest` builds the container, resolves tenant-scoped storage, streams the file to `media/<uuid>/<basename>`, and calls `RegisterMovie` with `source_path=<key>`. (Full body follows the existing CLI command patterns.)

- [ ] **Step 8: Extend `tests/integration/test_container_local.py`** — assert the local worker registry now contains `"transcription"`.

- [ ] **Step 9: Run full suite + lint** — `.venv/bin/python -m pytest -q && .venv/bin/ruff check src/vpipe config && .venv/bin/lint-imports` → all pass / clean / 3 kept.

- [ ] **Step 10: Commit**

```bash
git add src/vpipe/core/config.py src/vpipe/composition src/vpipe/plugins/registry.py \
        config/ src/vpipe/interfaces/cli.py tests/integration/test_container_media.py \
        tests/integration/test_container_local.py
git commit -m "feat(composition): wire video/stt providers + transcription pipeline stage + ingest CLI"
```

---

### Task 9: End-to-end slice with transcription

**Files:**
- Modify: `tests/e2e/test_slice.py` (assert transcript is produced)
- Create: `tests/e2e/test_transcription_e2e.py` (transcript object + record + cross-tenant)
- Modify: `tests/e2e/conftest.py` if the slice needs the source object seeded before `pump()`

**Interfaces:**
- Consumes: the full wired system (T8); `pump()` driver; local-FS storage.
- Produces: proof that `POST /movies` (with a seeded source object) → `pump()` → movie `TRANSCRIBED`→…→`COMPLETED`, with the transcript object present in storage and a `TranscriptRecord` row, tenant-scoped.

- [ ] **Step 1: Write the failing test** — `tests/e2e/test_transcription_e2e.py`

```python
import json
import pytest

pytestmark = pytest.mark.asyncio


async def test_slice_produces_transcript(slice_env) -> None:
    # seed a source object so LibraryScanner/Transcription can read it (fakes don't read content)
    await slice_env.put_source_object("media", "movies/sample.mp4", b"FAKE-VIDEO")
    movie_id = await slice_env.register_movie(source_path="movies/sample.mp4", language="en")
    state = await slice_env.pump(f"movie:{movie_id}")
    assert state.status.value == "completed"
    # movie went through TRANSCRIBED
    assert (await slice_env.get_movie(movie_id)).status.value == "analyzed"
    # transcript object present + parseable
    raw = await slice_env.get_object("media", f"transcripts/{movie_id}.json")
    doc = json.loads(raw)
    assert doc["language"] == "en" and doc["segments"]
    # DB record present
    assert await slice_env.transcript_record_exists(movie_id)


async def test_transcript_is_tenant_isolated(slice_env) -> None:
    await slice_env.put_source_object("media", "movies/s.mp4", b"X")
    movie_id = await slice_env.register_movie(source_path="movies/s.mp4", language="en")
    await slice_env.pump(f"movie:{movie_id}")
    assert await slice_env.transcript_record_exists(movie_id)                       # owner tenant
    assert not await slice_env.transcript_record_exists(movie_id, other_tenant=True) # other tenant sees nothing
```

Extend the `slice_env` fixture (conftest) with `put_source_object`, `get_object`, `transcript_record_exists`, and (if not present) `register_movie(source_path=...)`.

- [ ] **Step 2: Run it, see it FAIL** — helpers missing / (if wiring is off) workflow stalls. Debug any real wiring gap (a stall here is a genuine defect, not a test to weaken).

- [ ] **Step 3: Implement the fixture helpers** and, if the source object must exist for `pump()` to run (it does — `LibraryScanner`/`Transcription` call `storage.get`), seed it in the test as shown. No production change should be needed if T6–T8 are correct; if a wiring gap surfaces (event not subscribed, stage not advancing), fix the specific cause.

- [ ] **Step 4: Run e2e + full suite + lint** — `.venv/bin/python -m pytest tests/e2e -q && .venv/bin/python -m pytest -q && .venv/bin/ruff check tests && .venv/bin/lint-imports` → all green / clean / 3 kept.

- [ ] **Step 5: Commit**

```bash
git add tests/e2e/test_transcription_e2e.py tests/e2e/test_slice.py tests/e2e/conftest.py
git commit -m "test(e2e): slice produces a tenant-scoped transcript end-to-end"
```

---

### Task 10: Real adapters (FFmpeg + OpenAI), gated tests, deps, docs

**Files:**
- Create: `src/vpipe/plugins/video_ffmpeg.py`, `src/vpipe/plugins/stt_openai.py`
- Create: `tests/fixtures/sample.mp4` (a few-second silent/near-silent clip), `tests/fixtures/sample.mp3` (a couple seconds of speech)
- Create: `tests/integration/test_media_real.py` (gated)
- Modify: `pyproject.toml` (`openai>=1.40` dep; import-linter forbidden list), `src/vpipe/composition/registry.py` (append real factories), `config/docker.yaml`, `README.md`, `.env.example`
- Modify: `src/vpipe/core/ports/task_queue.py` / `src/vpipe/persistence/task_store.py` if implementing `extend_lease` (optional; see Step 7)

**Interfaces:**
- Consumes: `VideoProcessor`/`SpeechToText` ports; `RetryableError`; `Settings.stt.openai_*`.
- Produces:
  - `FfmpegVideoProcessor(VideoProcessor)`: `probe` runs `ffprobe -v quiet -print_format json -show_format -show_streams`; `extract_audio` runs `ffmpeg -i src -vn -acodec libmp3lame dst` via `asyncio.create_subprocess_exec` (no shell). Nonzero exit / missing binary → maps to a plain exception (terminal) except timeouts → `RetryableError`. `FfmpegVideoFactory` `kind=VIDEO name="ffmpeg"`.
  - `OpenAiSttProvider(SpeechToText)`: uploads the audio file to OpenAI audio transcription (`model` from config, `response_format="verbose_json"` for segments); maps `openai.RateLimitError`/`APITimeoutError`/`InternalServerError`/connection errors → `RetryableError`, `BadRequestError`/auth → plain exception. `OpenAiSttFactory` `kind=STT name="openai"`, `config_model=OpenAiSttConfig{api_key, model}`; `create` raises `InvariantViolation` if `api_key` is empty.

- [ ] **Step 1: Add the `openai` dependency** — add `"openai>=1.40"` to `[project].dependencies` in `pyproject.toml`; `.venv/bin/python -m pip install -e ".[dev]"`.

- [ ] **Step 2: Write the gated tests** — `tests/integration/test_media_real.py`

```python
import os
import shutil
from pathlib import Path

import pytest

pytestmark = pytest.mark.asyncio
_FIX = Path(__file__).parent.parent / "fixtures"

ffmpeg_only = pytest.mark.skipif(
    shutil.which("ffmpeg") is None or os.getenv("VPIPE_FFMPEG") != "1",
    reason="requires ffmpeg on PATH and VPIPE_FFMPEG=1",
)
openai_only = pytest.mark.skipif(
    os.getenv("OPENAI_API_KEY") is None or os.getenv("VPIPE_OPENAI") != "1",
    reason="requires OPENAI_API_KEY and VPIPE_OPENAI=1",
)


@ffmpeg_only
async def test_ffmpeg_probe_and_extract(tmp_path) -> None:
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    info = await v.probe(_FIX / "sample.mp4")
    assert info.duration > 0
    out = tmp_path / "a.mp3"
    await v.extract_audio(_FIX / "sample.mp4", out)
    assert out.exists() and out.stat().st_size > 0


@openai_only
async def test_openai_transcribes_sample(tmp_path) -> None:
    from vpipe.core.config import load_settings
    from vpipe.plugins.stt_openai import OpenAiSttConfig, OpenAiSttFactory
    s = load_settings("docker")
    provider = OpenAiSttFactory().create(
        OpenAiSttConfig(api_key=os.environ["OPENAI_API_KEY"], model=s.stt.openai_model)
    )
    t = await provider.transcribe(_FIX / "sample.mp3")
    assert t.text.strip() and t.segments
```

- [ ] **Step 3: Run it, see it SKIP locally** — `.venv/bin/python -m pytest tests/integration/test_media_real.py -q` → `2 skipped` (no ffmpeg gate / no key).

- [ ] **Step 4: Implement `FfmpegVideoProcessor`** — subprocess via `asyncio.create_subprocess_exec("ffprobe"/"ffmpeg", ...)`, parse ffprobe JSON for duration/has_audio, map failures per the resilience rule. (No `shell=True`; args as a list.)

- [ ] **Step 5: Implement `OpenAiSttProvider`** — `from openai import AsyncOpenAI`; `client.audio.transcriptions.create(model=..., file=open(audio,"rb"), response_format="verbose_json")`; build `Transcript` from the returned `language`/`text`/`segments`; map exceptions per the resilience rule; factory raises `InvariantViolation` on empty key.

- [ ] **Step 6: Register + gate the architecture** — append `FfmpegVideoFactory()` to `VIDEO_FACTORIES` and `OpenAiSttFactory(...)` to `STT_FACTORIES` in `composition/registry.py` (the OpenAI factory reads key/model from `Settings`; only constructed when `stt.provider=="openai"`). Add `vpipe.plugins.video_ffmpeg` and `vpipe.plugins.stt_openai` to the `forbidden_modules` of the "realistic adapters named only by the composition root" import-linter contract in `pyproject.toml`.

- [ ] **Step 7 (optional, recommended): `extend_lease`** — implement the deferred `TaskQueue.extend_lease` on `SqliteTaskQueue` (and note it for Postgres) so a slow transcription can heartbeat; give the `transcription` task a longer default lease in the runner/config. If deferred, record it as a known follow-up.

- [ ] **Step 8: Docs + secrets** — add `OPENAI_API_KEY=` and `VPIPE_FFMPEG`/`VPIPE_OPENAI` to `.env.example`; document in `README.md`: the `ingest` command, the `video`/`stt` provider knobs, the real profile, and how to run the gated tests (`VPIPE_FFMPEG=1`, `OPENAI_API_KEY=… VPIPE_OPENAI=1`). Update the README test count.

- [ ] **Step 9: Run full suite + lint + compose** — `.venv/bin/python -m pytest -q` (real tests skip) → green; `.venv/bin/ruff check src/vpipe tests && .venv/bin/lint-imports` → clean / 4 kept (the extended contract still passes since adapters are only in composition/registry). `docker compose config -q` still exits 0.

- [ ] **Step 10: Commit**

```bash
git add src/vpipe/plugins/video_ffmpeg.py src/vpipe/plugins/stt_openai.py \
        tests/integration/test_media_real.py tests/fixtures/ pyproject.toml \
        src/vpipe/composition/registry.py config/docker.yaml README.md .env.example
git commit -m "feat(plugins): real ffmpeg + OpenAI adapters (gated) + deps + docs"
```

---

## Definition of done (mirrors spec §8)

- `VIDEO` + `STT` ports with `fake` + real (`ffmpeg`/`openai`) adapters; registry + config knobs; `OPENAI_API_KEY` via secrets.
- `TRANSCRIBED` status + `mark_transcribed` + `TranscriptGenerated`; `TranscriptRecordORM`/repo; transcript payload stored as a tenant-scoped object; migration `0002` + drift-guard update.
- `LibraryScanner` uses real `probe` (fake in CI); new idempotent, resilient `Transcription` worker.
- `clip_pipeline.yaml` gains the `transcription` stage (config-only); e2e slice reaches `COMPLETED` with a transcript, on fakes, in CI.
- Gated real tests for ffmpeg + OpenAI; import-linter contract extended; README + `.env.example` document the key and the real profile.
- Multi-tenant scoping holds for transcript objects + records (cross-tenant e2e test).
