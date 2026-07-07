"""Unit tests for the Subtitle worker.

Pure DI: fakes/spies are constructed directly in this module (no infra). The
worker must be idempotent (never re-burn on redelivery) and must let
transient provider errors (``RetryableError``) propagate uncaught so the
runner can retry with backoff.
"""
from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import structlog

from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange
from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
from vpipe.contexts.movies.domain import Movie, TranscriptRecord
from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation, ProviderNotFound, RetryableError
from vpipe.core.ids import ClipId, MovieId, TenantId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectStat
from vpipe.core.ports.stt import Transcript, TranscriptSegment
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerContext
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.subtitle import Subtitle

pytestmark = pytest.mark.asyncio

_RENDERED_BYTES = b"FAKE-RENDERED-CLIP-BYTES-0123456789"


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


class FakeClipRepo:
    def __init__(self) -> None:
        self._store: dict[ClipId, Clip] = {}

    def seed(self, clip: Clip) -> None:
        """Synchronous seeding helper for test setup (no ``await`` needed)."""
        self._store[clip.id] = clip

    async def add(self, clip: Clip) -> Clip:
        self._store[clip.id] = clip
        return clip

    async def get(self, id: ClipId) -> Clip | None:
        return self._store.get(id)

    async def update(self, clip: Clip) -> Clip:
        self._store[clip.id] = clip
        return clip

    async def list_for_movie(self, movie_id: MovieId) -> list[Clip]:
        return [c for c in self._store.values() if c.movie_id == movie_id]


class FakeTranscriptRepo:
    def __init__(self) -> None:
        self._store: dict[MovieId, TranscriptRecord] = {}

    def seed(self, record: TranscriptRecord) -> None:
        """Synchronous seeding helper for test setup (no ``await`` needed)."""
        self._store[record.movie_id] = record

    async def add(self, rec: TranscriptRecord) -> TranscriptRecord:
        self._store[rec.movie_id] = rec
        return rec

    async def get_for_movie(self, movie_id: MovieId) -> TranscriptRecord | None:
        return self._store.get(movie_id)


class FakeUoW:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.clips = FakeClipRepo()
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
    def __init__(self, *, video: object, storage: object) -> None:
        self._video = video
        self._storage = storage
        self.resolved: list[ProviderKind] = []

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:  # noqa: ARG002
        self.resolved.append(kind)
        if kind is ProviderKind.STORAGE:
            return self._storage
        if kind is ProviderKind.VIDEO:
            return self._video
        raise ProviderNotFound(f"no fake provider for {kind}")


class _FakeStorageWithObjects:
    """Fake storage seeded with several known objects (keyed by object key).

    ``get()`` streams the seeded bytes for a known key; ``put()`` records
    every call for assertions (and makes the written bytes gettable too, so
    a test could chain reads after a write if it needed to)."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self._objects = dict(objects)
        self.put_calls: list[tuple[object, bytes]] = []
        self.put_keys: list[str] = []

    async def get(self, ref):
        assert ref.key in self._objects, f"unexpected object key {ref.key!r}"
        yield self._objects[ref.key]

    async def put(self, ref, data, *, content_type: str | None = None) -> ObjectStat:
        self.put_calls.append((ref, data))
        self.put_keys.append(ref.key)
        self._objects[ref.key] = data if isinstance(data, bytes) else b""
        size = len(data) if isinstance(data, bytes) else 0
        return ObjectStat(size=size, etag="fake-etag", content_type=content_type)


class _TransientVideo:
    """Simulates a transient provider failure (e.g. ffmpeg worker overload)."""

    async def burn_subtitles(self, src: Path, dst: Path, *, subtitles: Path) -> None:  # noqa: ARG002
        raise RetryableError("transient burn failure")


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #
def _fake_ctx(
    clip: Clip,
    movie: Movie | None,
    transcript_record: TranscriptRecord | None,
    *,
    video: object,
    storage: object,
) -> WorkerContext:
    tenant = TenantContext(tenant_id=clip.tenant_id)
    uow = FakeUoW(tenant)
    uow.clips.seed(clip)
    if movie is not None:
        uow.movies.seed(movie)
    if transcript_record is not None:
        uow.transcripts.seed(transcript_record)
    resolver = FakeResolver(video=video, storage=storage)
    return WorkerContext(
        logger=structlog.get_logger("test"),
        tenant=tenant,
        uow=uow,
        resolver=resolver,
        clock=FixedClock(datetime(2026, 7, 5, tzinfo=UTC)),
    )


def _task_for(clip: Clip, *, entity_id: str | None = None) -> LeasedTask:
    return LeasedTask(
        id=uuid4(),
        tenant_id=clip.tenant_id,
        worker="subtitle",
        entity_type="clip",
        entity_id=entity_id if entity_id is not None else str(clip.id),
        workflow_id=f"clip:{clip.id}",
        payload={},
        attempt=0,
        max_retries=5,
        idempotency_key=str(uuid4()),
        lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, tzinfo=UTC) + timedelta(seconds=60),
        correlation_id=uuid4(),
    )


def _movie(tenant_id: TenantId) -> Movie:
    movie = Movie.register(
        tenant_id=tenant_id, title="M", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()          # drop movie.added
    movie.mark_scanned(120.0)
    movie.pull_events()          # drop movie.scanned
    return movie


def _discovered_clip(movie: Movie, *, start: float = 0.0, end: float = 16.0) -> Clip:
    clip = Clip.discover(
        tenant_id=movie.tenant_id,
        movie_id=movie.id,
        rng=TimeRange(start=start, end=end),
        viral_score=0.8,
        emotion="joy",
        transcript="hello world",
    )
    clip.pull_events()           # drop clip.discovered from setup
    return clip


def _rendered_clip(movie: Movie, *, start: float = 0.0, end: float = 16.0) -> Clip:
    clip = _discovered_clip(movie, start=start, end=end)
    clip.mark_rendered(bucket="media", key=f"renders/{clip.id}.mp4")
    clip.pull_events()           # drop clip.rendered from setup
    return clip


def _subtitled_clip(movie: Movie) -> Clip:
    clip = _rendered_clip(movie)
    clip.mark_subtitled(bucket="media", key=f"renders/{clip.id}.sub.mp4")
    clip.pull_events()           # drop clip.subtitled from setup
    return clip


def _segments() -> list[TranscriptSegment]:
    return [
        TranscriptSegment(start=0.0, end=2.0, text="hello there"),
        TranscriptSegment(start=2.0, end=4.0, text="world"),
    ]


def _seed_transcript(
    movie: Movie, *, key: str = "transcripts/t.json"
) -> tuple[TranscriptRecord, bytes]:
    transcript = Transcript(language="en", text="hello there world", segments=_segments())
    body = transcript.model_dump_json().encode("utf-8")
    return TranscriptRecord(
        id=uuid4(),
        tenant_id=movie.tenant_id,
        movie_id=movie.id,
        language="en",
        segment_count=len(transcript.segments),
        bucket="media",
        key=key,
        created_at=datetime(2026, 7, 5, tzinfo=UTC),
    ), body


# --------------------------------------------------------------------------- #
# Subtitle worker                                                             #
# --------------------------------------------------------------------------- #
async def test_subtitle_burns_and_marks_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _rendered_clip(movie, start=0.0, end=16.0)
    record, transcript_body = _seed_transcript(movie)
    storage = _FakeStorageWithObjects(
        {clip.render_key: _RENDERED_BYTES, record.key: transcript_body}
    )
    ctx = _fake_ctx(clip, movie, record, video=FakeVideoProcessor(), storage=storage)

    result = await Subtitle().handle(_task_for(clip), ctx)

    # clip subtitled + event emitted
    assert clip.status is ClipStatus.SUBTITLED
    sub_events = [e for e, _ in result.events if e.event_type == "clip.subtitled"]
    assert len(sub_events) == 1
    assert sub_events[0].movie_id == movie.id

    # .sub.mp4 object written with the fake burn bytes derived from
    # (rendered bytes, the EXACT ASS the worker generated) -- proving the
    # exact ASS reached the port.
    key = f"renders/{clip.id}.sub.mp4"
    assert storage.put_keys and key in storage.put_keys
    put_ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    assert put_ref.bucket == "media"

    ass = build_ass(
        _segments(), clip_start=clip.start_time, clip_end=clip.end_time, style=SubtitleStyle()
    )
    digest = hashlib.sha1(ass.encode()).hexdigest()[:8].encode()
    expected = b"FAKE-SUB-" + digest + b"-" + _RENDERED_BYTES[:16]
    assert put_bytes == expected

    # clip repo reflects the persisted transition, with matching subtitled_key
    reloaded = await ctx.uow.clips.get(clip.id)
    assert reloaded.status == ClipStatus.SUBTITLED
    assert reloaded.subtitled_bucket == "media"
    assert reloaded.subtitled_key == key


async def test_subtitle_copy_through_when_no_speech() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _rendered_clip(movie, start=30.0, end=48.0)  # no overlapping segments
    record, transcript_body = _seed_transcript(movie)
    storage = _FakeStorageWithObjects(
        {clip.render_key: _RENDERED_BYTES, record.key: transcript_body}
    )
    ctx = _fake_ctx(clip, movie, record, video=FakeVideoProcessor(), storage=storage)

    result = await Subtitle().handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.sub.mp4"
    put_ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    assert put_bytes == _RENDERED_BYTES        # unchanged rendered bytes
    assert ProviderKind.VIDEO not in ctx.resolver.resolved  # VIDEO never resolved

    assert clip.status is ClipStatus.SUBTITLED
    sub_events = [e for e, _ in result.events if e.event_type == "clip.subtitled"]
    assert len(sub_events) == 1


async def test_subtitle_idempotent_when_already_subtitled() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)  # status SUBTITLED already
    storage = _FakeStorageWithObjects({})
    ctx = _fake_ctx(clip, movie, None, video=FakeVideoProcessor(), storage=storage)

    result = await Subtitle().handle(_task_for(clip), ctx)

    assert result.events == []            # no new events
    assert storage.put_calls == []        # nothing put
    assert ctx.resolver.resolved == []    # neither VIDEO nor STORAGE resolved


async def test_subtitle_requires_rendered_clip_and_transcript() -> None:
    movie = _movie(TenantId(str(uuid4())))

    # DISCOVERED clip (not yet rendered).
    discovered = _discovered_clip(movie)
    storage = _FakeStorageWithObjects({})
    ctx = _fake_ctx(discovered, movie, None, video=FakeVideoProcessor(), storage=storage)
    with pytest.raises(InvariantViolation):
        await Subtitle().handle(_task_for(discovered), ctx)

    # RENDERED clip, but no TranscriptRecord for its movie.
    rendered = _rendered_clip(movie)
    storage2 = _FakeStorageWithObjects({rendered.render_key: _RENDERED_BYTES})
    ctx2 = _fake_ctx(rendered, movie, None, video=FakeVideoProcessor(), storage=storage2)
    with pytest.raises(InvariantViolation):
        await Subtitle().handle(_task_for(rendered), ctx2)


async def test_subtitle_propagates_retryable_from_burn() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _rendered_clip(movie, start=0.0, end=16.0)
    record, transcript_body = _seed_transcript(movie)
    storage = _FakeStorageWithObjects(
        {clip.render_key: _RENDERED_BYTES, record.key: transcript_body}
    )
    ctx = _fake_ctx(clip, movie, record, video=_TransientVideo(), storage=storage)

    with pytest.raises(RetryableError):
        await Subtitle().handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.sub.mp4"
    assert key not in storage.put_keys    # nothing put at the sub key
    assert clip.status is ClipStatus.RENDERED
