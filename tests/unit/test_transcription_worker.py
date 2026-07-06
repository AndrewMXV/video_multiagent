"""Unit tests for the Transcription worker.

Pure DI: fakes/spies are constructed directly in this module (no infra). The
worker must be idempotent (never re-pay the STT API on redelivery) and must
let transient provider errors (``RetryableError``) propagate uncaught so the
runner can retry with backoff.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import structlog

from vpipe.contexts.movies.domain import Movie, MovieStatus, TranscriptRecord
from vpipe.core.clock import FixedClock
from vpipe.core.errors import ProviderNotFound, RetryableError
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectStat
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerContext
from vpipe.plugins.stt_fake import FakeSttProvider
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.transcription import Transcription

pytestmark = pytest.mark.asyncio


# --------------------------------------------------------------------------- #
# In-memory fakes for the persistence + plugin seams                          #
# --------------------------------------------------------------------------- #
class FakeMovieRepo:
    def __init__(self) -> None:
        self._store: dict[MovieId, Movie] = {}

    def seed(self, movie: Movie) -> None:
        """Synchronous seeding helper for test setup (no ``await`` needed)."""
        self._store[movie.id] = movie

    async def add(self, movie: Movie) -> Movie:
        self._store[movie.id] = movie
        return movie

    async def get(self, id: MovieId) -> Movie | None:
        return self._store.get(id)

    async def update(self, movie: Movie) -> Movie:
        self._store[movie.id] = movie
        return movie

    async def get_by_source_path(self, path: str) -> Movie | None:
        return next((m for m in self._store.values() if m.source_path == path), None)


class FakeTranscriptRepo:
    def __init__(self) -> None:
        self._by_movie: dict[MovieId, TranscriptRecord] = {}
        self.added: list[TranscriptRecord] = []

    async def add(self, rec: TranscriptRecord) -> TranscriptRecord:
        self._by_movie[rec.movie_id] = rec
        self.added.append(rec)
        return rec

    async def get_for_movie(self, movie_id: MovieId) -> TranscriptRecord | None:
        return self._by_movie.get(movie_id)


class FakeUoW:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.movies = FakeMovieRepo()
        self.transcripts = FakeTranscriptRepo()

    async def __aenter__(self) -> FakeUoW:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    def add_event(self, event: object, meta: object) -> None:  # pragma: no cover - unused
        raise NotImplementedError

    async def commit(self) -> None:  # pragma: no cover - unused (worker is pure)
        raise NotImplementedError

    async def rollback(self) -> None:  # pragma: no cover - unused
        raise NotImplementedError


class FakeResolver:
    def __init__(self, *, video: object, stt: object, storage: object) -> None:
        self._video = video
        self._stt = stt
        self._storage = storage
        self.resolved: list[ProviderKind] = []

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:  # noqa: ARG002
        self.resolved.append(kind)
        if kind is ProviderKind.STORAGE:
            return self._storage
        if kind is ProviderKind.VIDEO:
            return self._video
        if kind is ProviderKind.STT:
            return self._stt
        raise ProviderNotFound(f"no fake provider for {kind}")


class _FakeStorageWithObject:
    """Fake storage whose ``get()`` streams bytes for one known object key and
    whose ``put()`` records every call for assertions."""

    def __init__(self, key: str, chunk: bytes = b"FAKE-MEDIA-BYTES") -> None:
        self._key = key
        self._chunk = chunk
        self.put_calls: list[tuple[object, bytes]] = []
        self.put_keys: list[str] = []

    async def get(self, ref):
        assert ref.key == self._key, f"unexpected object key {ref.key!r}"
        yield self._chunk

    async def put(self, ref, data, *, content_type: str | None = None) -> ObjectStat:
        self.put_calls.append((ref, data))
        self.put_keys.append(ref.key)
        size = len(data) if isinstance(data, bytes) else 0
        return ObjectStat(size=size, etag="fake-etag", content_type=content_type)


class _SpyVideo:
    """Counts ``extract_audio`` calls; used to prove providers are NOT invoked
    on an idempotent no-op."""

    def __init__(self) -> None:
        self.calls = 0

    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:  # noqa: ARG002
        self.calls += 1
        dst.write_bytes(b"unused")  # noqa: ASYNC240


class _SpyStt:
    """Counts ``transcribe`` calls; used to prove providers are NOT invoked
    on an idempotent no-op."""

    def __init__(self) -> None:
        self.calls = 0

    async def transcribe(self, audio: Path, *, language: str | None = None):  # noqa: ARG002
        self.calls += 1
        raise AssertionError("transcribe should not be called on an idempotent no-op")


class _TransientStt:
    """Simulates a transient provider failure (e.g. rate limit / network blip)."""

    async def transcribe(self, audio: Path, *, language: str | None = None):  # noqa: ARG002
        raise RetryableError("transient STT failure")


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #
def _fake_ctx(movie: Movie, *, video: object, stt: object, storage: object) -> WorkerContext:
    tenant = TenantContext(tenant_id=movie.tenant_id)
    uow = FakeUoW(tenant)
    uow.movies.seed(movie)
    resolver = FakeResolver(video=video, stt=stt, storage=storage)
    return WorkerContext(
        logger=structlog.get_logger("test"),
        tenant=tenant,
        uow=uow,
        resolver=resolver,
        clock=FixedClock(datetime(2026, 7, 5, tzinfo=UTC)),
    )


def _task_for(movie: Movie) -> LeasedTask:
    return LeasedTask(
        id=uuid4(),
        tenant_id=movie.tenant_id,
        worker="transcription",
        entity_type="movie",
        entity_id=str(movie.id),
        workflow_id=f"movie:{movie.id}",
        payload={},
        attempt=0,
        max_retries=5,
        idempotency_key=str(uuid4()),
        lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, tzinfo=UTC) + timedelta(seconds=60),
        correlation_id=uuid4(),
    )


def _scanned_movie() -> Movie:
    movie = Movie.register(
        tenant_id=TenantId(str(uuid4())), title="M", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()          # drop movie.added
    movie.mark_scanned(120.0)
    movie.pull_events()          # drop movie.scanned
    return movie


def _transcribed_movie() -> Movie:
    movie = _scanned_movie()
    movie.mark_transcribed(
        bucket="media", key=f"transcripts/{movie.id}.json", language="en", segment_count=2,
    )
    movie.pull_events()          # drop transcript.generated from setup
    return movie


# --------------------------------------------------------------------------- #
# Transcription worker                                                        #
# --------------------------------------------------------------------------- #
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
    # movie repo reflects the persisted transition
    reloaded = await ctx.uow.movies.get(movie.id)
    assert reloaded.status == MovieStatus.TRANSCRIBED


async def test_transcription_is_idempotent_when_already_transcribed() -> None:
    movie = _transcribed_movie()  # status TRANSCRIBED already
    video, stt = _SpyVideo(), _SpyStt()
    ctx = _fake_ctx(movie, video=video, stt=stt, storage=_FakeStorageWithObject(movie.source_path))

    result = await Transcription().handle(_task_for(movie), ctx)

    assert result.events == []              # no new events
    assert video.calls == 0 and stt.calls == 0   # provider NOT invoked (no re-pay)


async def test_transcription_maps_transient_stt_error_to_retryable() -> None:
    movie = _scanned_movie()
    ctx = _fake_ctx(
        movie, video=FakeVideoProcessor(), stt=_TransientStt(),
        storage=_FakeStorageWithObject(movie.source_path),
    )

    with pytest.raises(RetryableError):
        await Transcription().handle(_task_for(movie), ctx)


async def test_transcription_skips_when_transcript_record_already_exists() -> None:
    """A redelivered task can find the movie still SCANNED (e.g. the previous
    attempt persisted the TranscriptRecord and crashed before `mark_transcribed`
    committed) -- the record's existence alone must short-circuit re-payment."""
    movie = _scanned_movie()
    video, stt = _SpyVideo(), _SpyStt()
    ctx = _fake_ctx(movie, video=video, stt=stt, storage=_FakeStorageWithObject(movie.source_path))
    await ctx.uow.transcripts.add(
        TranscriptRecord(
            id=uuid4(), tenant_id=ctx.tenant.tenant_id, movie_id=movie.id,
            language="en", segment_count=2, bucket="media",
            key=f"transcripts/{movie.id}.json", created_at=ctx.clock.now(),
        )
    )

    result = await Transcription().handle(_task_for(movie), ctx)

    assert result.events == []
    assert video.calls == 0 and stt.calls == 0
