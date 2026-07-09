"""Unit tests for the Metadata worker (SEO metadata + cover thumbnail -> READY)."""
from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import structlog

from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange
from vpipe.contexts.clips.metadata import ClipMeta, MetaRules, normalize_metadata, wrap_title
from vpipe.contexts.movies.domain import Movie
from vpipe.core.clock import FixedClock
from vpipe.core.errors import (
    InvariantViolation,
    LlmOutputError,
    ProviderNotFound,
    RetryableError,
)
from vpipe.core.ids import ClipId, MovieId, TenantId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectStat
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.ports.video import ThumbStyle
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerContext
from vpipe.plugins.llm_fake import FakeLlmConfig, FakeLlmProvider
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.metadata import Metadata

pytestmark = pytest.mark.asyncio

_BRANDED_BYTES = b"BRANDED-CLIP-BYTES-0123456789"


class FakeClipRepo:
    def __init__(self) -> None:
        self._clips: dict[str, Clip] = {}
        self.updated: list[Clip] = []

    def seed(self, clip: Clip) -> None:
        self._clips[str(clip.id)] = clip

    async def get(self, clip_id: ClipId) -> Clip | None:
        return self._clips.get(str(clip_id))

    async def update(self, clip: Clip) -> None:
        self.updated.append(clip)


class FakeMovieRepo:
    def __init__(self) -> None:
        self._movies: dict[str, Movie] = {}

    def seed(self, movie: Movie) -> None:
        self._movies[str(movie.id)] = movie

    async def get(self, movie_id: MovieId) -> Movie | None:
        return self._movies.get(str(movie_id))


class FakeUoW:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.clips = FakeClipRepo()
        self.movies = FakeMovieRepo()

    async def __aenter__(self) -> FakeUoW:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


class FakeResolver:
    def __init__(self, *, llm: object, video: object, storage: object) -> None:
        self._llm = llm
        self._video = video
        self._storage = storage
        self.resolved: list[ProviderKind] = []

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:  # noqa: ARG002
        self.resolved.append(kind)
        if kind is ProviderKind.LLM:
            return self._llm
        if kind is ProviderKind.STORAGE:
            return self._storage
        if kind is ProviderKind.VIDEO:
            return self._video
        raise ProviderNotFound(f"no fake provider for {kind}")


class FakeStorage:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self._objects = dict(objects)
        self.put_calls: list[tuple[object, bytes, str | None]] = []

    async def get(self, ref):
        assert ref.key in self._objects, f"unexpected object key {ref.key!r}"
        yield self._objects[ref.key]

    async def put(self, ref, data, *, content_type: str | None = None) -> ObjectStat:
        self.put_calls.append((ref, data, content_type))
        self._objects[ref.key] = data
        return ObjectStat(size=len(data), etag="fake", content_type=content_type)


class _FailingLlm:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    async def complete_structured(self, messages, *, schema, **kw):  # noqa: ARG002
        raise self._exc


class _TransientVideo:
    async def make_thumbnail(self, src, dst, *, title_text, style) -> None:  # noqa: ARG002
        raise RetryableError("transient thumbnail failure")


def _movie(tenant_id: TenantId) -> Movie:
    movie = Movie.register(
        tenant_id=tenant_id, title="My Movie", source="local",
        language="en", source_path="/library/m.mp4",
    )
    movie.pull_events()
    movie.mark_scanned(120.0)
    movie.pull_events()
    return movie


def _branded_clip(movie: Movie) -> Clip:
    clip = Clip.discover(
        tenant_id=movie.tenant_id, movie_id=movie.id,
        rng=TimeRange(start=0.0, end=16.0),
        viral_score=0.8, emotion="joy", transcript="hello world",
    )
    clip.mark_rendered(bucket="media", key=f"renders/m-1/{clip.id}.mp4")
    clip.mark_subtitled(bucket="media", key=f"renders/m-1/{clip.id}.sub.mp4")
    clip.mark_branded(bucket="media", key=f"renders/m-1/{clip.id}.branded.mp4")
    clip.pull_events()
    return clip


def _ctx(clip: Clip, movie: Movie, *, llm: object, video: object, storage: object):
    tenant = TenantContext(tenant_id=clip.tenant_id)
    uow = FakeUoW(tenant)
    uow.clips.seed(clip)
    uow.movies.seed(movie)
    return WorkerContext(
        logger=structlog.get_logger("test"),
        tenant=tenant,
        uow=uow,
        resolver=FakeResolver(llm=llm, video=video, storage=storage),
        clock=FixedClock(datetime(2026, 7, 5, tzinfo=UTC)),
    )


def _task_for(clip: Clip) -> LeasedTask:
    return LeasedTask(
        id=uuid4(), tenant_id=clip.tenant_id, worker="metadata",
        entity_type="clip", entity_id=str(clip.id), workflow_id=f"clip:{clip.id}",
        payload={}, attempt=0, max_retries=5, idempotency_key=str(uuid4()),
        correlation_id=uuid4(), lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, tzinfo=UTC) + timedelta(seconds=60),
    )


async def test_metadata_generates_and_marks_ready() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _branded_clip(movie)
    storage = FakeStorage({clip.branded_key: _BRANDED_BYTES})
    llm = FakeLlmProvider(FakeLlmConfig())
    ctx = _ctx(clip, movie, llm=llm, video=FakeVideoProcessor(), storage=storage)

    result = await Metadata().handle(_task_for(clip), ctx)

    # thumbnail landed at the DERIVED key with the fake's content-derived bytes:
    # the EXACT wrapped normalized title reached the port.
    expected_key = clip.branded_key.removesuffix(".branded.mp4") + ".thumb.jpg"
    ((ref, data, content_type),) = storage.put_calls
    assert ref.key == expected_key and content_type == "image/jpeg"
    canned = await llm.complete_structured([], schema=ClipMeta)
    meta = normalize_metadata(canned.output, fallback_title=movie.title, rules=MetaRules())
    wrapped = wrap_title(meta.title, style=ThumbStyle()).encode()
    expected = (b"FAKE-THUMB-" + hashlib.sha1(wrapped).hexdigest()[:8].encode()
                + b"-" + _BRANDED_BYTES[:16])
    assert data == expected

    assert clip.status is ClipStatus.READY
    assert clip.seo_title == meta.title
    # the worker threads credit_title=movie.title into normalize_metadata
    assert clip.seo_description.endswith('\n\nClip from: "My Movie"')
    assert clip.hashtags == meta.hashtags
    assert clip.thumb_key == expected_key
    events = [e for e, _ in result.events if e.event_type == "clip.ready"]
    assert len(events) == 1 and events[0].movie_id == movie.id


async def test_metadata_idempotent_when_already_ready() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _branded_clip(movie)
    clip.mark_ready(title="T", description="D", hashtags=["#a"],
                    thumb_bucket="media", thumb_key="k.jpg")
    clip.pull_events()
    storage = FakeStorage({})
    ctx = _ctx(clip, movie, llm=FakeLlmProvider(FakeLlmConfig()),
               video=FakeVideoProcessor(), storage=storage)

    result = await Metadata().handle(_task_for(clip), ctx)

    assert result.events == []
    assert storage.put_calls == []
    assert ctx.resolver.resolved == []       # NOTHING resolved before short-circuit


async def test_metadata_requires_branded_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = Clip.discover(tenant_id=movie.tenant_id, movie_id=movie.id,
                         rng=TimeRange(start=0.0, end=16.0))
    clip.pull_events()
    ctx = _ctx(clip, movie, llm=FakeLlmProvider(FakeLlmConfig()),
               video=FakeVideoProcessor(), storage=FakeStorage({}))
    with pytest.raises(InvariantViolation):
        await Metadata().handle(_task_for(clip), ctx)


async def test_metadata_terminal_llm_failure_propagates_nothing_put() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _branded_clip(movie)
    storage = FakeStorage({clip.branded_key: _BRANDED_BYTES})
    ctx = _ctx(clip, movie, llm=_FailingLlm(LlmOutputError("bad output")),
               video=FakeVideoProcessor(), storage=storage)
    with pytest.raises(LlmOutputError):
        await Metadata().handle(_task_for(clip), ctx)
    assert storage.put_calls == []
    assert clip.status is ClipStatus.BRANDED


async def test_metadata_transient_thumbnail_failure_propagates() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _branded_clip(movie)
    storage = FakeStorage({clip.branded_key: _BRANDED_BYTES})
    ctx = _ctx(clip, movie, llm=FakeLlmProvider(FakeLlmConfig()),
               video=_TransientVideo(), storage=storage)
    with pytest.raises(RetryableError):
        await Metadata().handle(_task_for(clip), ctx)
    assert storage.put_calls == []
    assert clip.status is ClipStatus.BRANDED
