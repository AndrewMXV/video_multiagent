"""Unit tests for the VideoCutter worker.

Pure DI: fakes/spies are constructed directly in this module (no infra). The
worker must be idempotent (never re-render on redelivery) and must let
transient provider errors (``RetryableError``) propagate uncaught so the
runner can retry with backoff.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import structlog

from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange
from vpipe.contexts.movies.domain import Movie
from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation, ProviderNotFound, RetryableError
from vpipe.core.ids import ClipId, MovieId, TenantId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectStat
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerContext
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.video_cutter import VideoCutter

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


class FakeUoW:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.clips = FakeClipRepo()
        self.movies = FakeMovieRepo()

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
    """Counts ``render_clip`` calls; used to prove the provider is NOT invoked
    on an idempotent no-op."""

    def __init__(self) -> None:
        self.calls = 0

    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: object
    ) -> None:  # noqa: ARG002
        self.calls += 1
        dst.write_bytes(b"unused")  # noqa: ASYNC240


class _TransientVideo:
    """Simulates a transient provider failure (e.g. ffmpeg worker overload)."""

    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: object
    ) -> None:  # noqa: ARG002
        raise RetryableError("transient render failure")


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #
def _fake_ctx(clip: Clip, movie: Movie | None, *, video: object, storage: object) -> WorkerContext:
    tenant = TenantContext(tenant_id=clip.tenant_id)
    uow = FakeUoW(tenant)
    uow.clips.seed(clip)
    if movie is not None:
        uow.movies.seed(movie)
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
        worker="video_cutter",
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


def _discovered_clip(movie: Movie) -> Clip:
    clip = Clip.discover(
        tenant_id=movie.tenant_id,
        movie_id=movie.id,
        rng=TimeRange(start=10.0, end=25.0),
        viral_score=0.8,
        emotion="joy",
        transcript="hello world",
    )
    clip.pull_events()           # drop clip.discovered from setup
    return clip


def _rendered_clip(movie: Movie) -> Clip:
    clip = _discovered_clip(movie)
    clip.mark_rendered(bucket="media", key=f"renders/{clip.id}.mp4")
    clip.pull_events()           # drop clip.rendered from setup
    return clip


# --------------------------------------------------------------------------- #
# VideoCutter worker                                                          #
# --------------------------------------------------------------------------- #
async def test_video_cutter_renders_and_marks_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _discovered_clip(movie)  # status DISCOVERED
    storage = _FakeStorageWithObject(movie.source_path)
    ctx = _fake_ctx(clip, movie, video=FakeVideoProcessor(), storage=storage)

    result = await VideoCutter().handle(_task_for(clip), ctx)

    # clip rendered + event emitted
    assert clip.status is ClipStatus.RENDERED
    render_events = [e for e, _ in result.events if e.event_type == "clip.rendered"]
    assert len(render_events) == 1
    assert render_events[0].movie_id == movie.id

    # render object grouped per movie: renders/{title-slug}-{id8}/{clip_id}.mp4
    from vpipe.contexts.movies.media_paths import render_folder
    key = f"renders/{render_folder(movie.title, movie.id)}/{clip.id}.mp4"
    assert storage.put_calls and any(k == key for k in storage.put_keys)
    put_ref, _ = storage.put_calls[-1]
    assert put_ref.bucket == "media"
    assert put_ref.key == key

    # clip repo reflects the persisted transition, with matching render_key
    reloaded = await ctx.uow.clips.get(clip.id)
    assert reloaded.status == ClipStatus.RENDERED
    assert reloaded.render_bucket == "media"
    assert reloaded.render_key == key


async def test_video_cutter_idempotent_when_already_rendered() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _rendered_clip(movie)  # status RENDERED already
    video = _SpyVideo()
    storage = _FakeStorageWithObject(movie.source_path)
    ctx = _fake_ctx(clip, movie, video=video, storage=storage)

    result = await VideoCutter().handle(_task_for(clip), ctx)

    assert result.events == []            # no new events
    assert video.calls == 0               # provider NOT invoked
    assert storage.put_calls == []        # nothing put
    assert ctx.resolver.resolved == []    # neither VIDEO nor STORAGE resolved


async def test_video_cutter_propagates_retryable_from_render() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _discovered_clip(movie)
    storage = _FakeStorageWithObject(movie.source_path)
    ctx = _fake_ctx(clip, movie, video=_TransientVideo(), storage=storage)

    with pytest.raises(RetryableError):
        await VideoCutter().handle(_task_for(clip), ctx)

    assert storage.put_calls == []        # nothing put
    assert clip.status is ClipStatus.DISCOVERED


async def test_video_cutter_missing_clip_or_movie_is_terminal() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _discovered_clip(movie)
    storage = _FakeStorageWithObject(movie.source_path)

    # Unknown clip entity_id.
    ctx = _fake_ctx(clip, movie, video=FakeVideoProcessor(), storage=storage)
    with pytest.raises(InvariantViolation):
        await VideoCutter().handle(_task_for(clip, entity_id=str(uuid4())), ctx)

    # Known clip, but its movie was never seeded.
    ctx2 = _fake_ctx(clip, None, video=FakeVideoProcessor(), storage=storage)
    with pytest.raises(InvariantViolation):
        await VideoCutter().handle(_task_for(clip), ctx2)
