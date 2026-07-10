"""Unit tests for the Qa worker (technical checks + moderation -> verdict)."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import structlog

from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange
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
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerContext
from vpipe.plugins.llm_fake import FakeLlmConfig, FakeLlmProvider
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.qa import Qa

pytestmark = pytest.mark.asyncio

_BRANDED = b"BRANDED-CLIP-BYTES-" + b"x" * 2048  # > min_video_bytes
_THUMB = b"THUMB-JPEG-" + b"y" * 256             # > min_thumb_bytes
_SUBTITLED = b"SUBTITLED-CLIP-BYTES-" + b"z" * 512  # silence measured HERE (pre-music)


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


class FakeComplianceRepo:
    def __init__(self) -> None:
        self.records: list[dict] = []

    async def record(self, *, entity_type, entity_id, event_type, details) -> None:
        self.records.append({
            "entity_type": entity_type, "entity_id": entity_id,
            "event_type": event_type, "details": details,
        })


class FakeUoW:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.clips = FakeClipRepo()
        self.movies = FakeMovieRepo()
        self.compliance = FakeComplianceRepo()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


class FakeResolver:
    def __init__(self, *, llm: object, video: object, storage: object) -> None:
        self._llm, self._video, self._storage = llm, video, storage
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

    async def get(self, ref):
        assert ref.key in self._objects, f"unexpected key {ref.key!r}"
        yield self._objects[ref.key]

    async def put(self, ref, data, *, content_type=None) -> ObjectStat:  # pragma: no cover
        return ObjectStat(size=len(data), etag="fake", content_type=content_type)


class _FailingLlm:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc
        self.calls = 0

    async def complete_structured(self, messages, *, schema, **kw):  # noqa: ARG002
        self.calls += 1
        raise self._exc


class _CountingLlm(FakeLlmProvider):
    def __init__(self) -> None:
        super().__init__(FakeLlmConfig())
        self.calls = 0

    async def complete_structured(self, messages, *, schema, **kw):
        self.calls += 1
        return await super().complete_structured(messages, schema=schema, **kw)


class _SilentAudioVideo(FakeVideoProcessor):
    async def measure_audio(self, src):
        from vpipe.core.ports.video import AudioStats

        return AudioStats(mean_volume_db=-72.0, max_volume_db=-60.0)


class _SilentOnlyOnSubtitledVideo(FakeVideoProcessor):
    """Silent stats ONLY for the subtitled artifact; branded reads as voiced.

    Discriminates WHICH file QA measures: since increment 10 the branded final
    carries the music bed (never silent), so the silence gate must probe the
    speech-only subtitled artifact — this fake rejects the clip only if it does.
    """

    async def measure_audio(self, src):
        from vpipe.core.ports.video import AudioStats

        if "subtitled" in src.name:
            return AudioStats(mean_volume_db=-72.0, max_volume_db=-60.0)
        return AudioStats(mean_volume_db=-18.0, max_volume_db=-5.0)


def _movie(tenant_id: TenantId) -> Movie:
    movie = Movie.register(tenant_id=tenant_id, title="My Movie", source="local",
                           language="en", source_path="/library/m.mp4")
    movie.pull_events()
    movie.mark_scanned(120.0)
    movie.pull_events()
    return movie


def _ready_clip(movie: Movie) -> Clip:
    clip = Clip.discover(tenant_id=movie.tenant_id, movie_id=movie.id,
                         rng=TimeRange(start=0.0, end=16.0),
                         viral_score=0.8, emotion="joy", transcript="hello world")
    clip.mark_rendered(bucket="media", key=f"renders/m-1/{clip.id}.mp4")
    clip.mark_subtitled(bucket="media", key=f"renders/m-1/{clip.id}.sub.mp4")
    clip.mark_branded(bucket="media", key=f"renders/m-1/{clip.id}.branded.mp4")
    clip.mark_ready(title="Great Title", description="Nice.", hashtags=["#a"],
                    thumb_bucket="media", thumb_key=f"renders/m-1/{clip.id}.thumb.jpg")
    clip.pull_events()
    return clip


def _ctx(clip: Clip, movie: Movie, *, llm, video, storage) -> WorkerContext:
    tenant = TenantContext(tenant_id=clip.tenant_id)
    uow = FakeUoW(tenant)
    uow.clips.seed(clip)
    uow.movies.seed(movie)
    return WorkerContext(
        logger=structlog.get_logger("test"), tenant=tenant, uow=uow,
        resolver=FakeResolver(llm=llm, video=video, storage=storage),
        clock=FixedClock(datetime(2026, 7, 5, tzinfo=UTC)),
    )


def _task_for(clip: Clip) -> LeasedTask:
    return LeasedTask(
        id=uuid4(), tenant_id=clip.tenant_id, worker="qa", entity_type="clip",
        entity_id=str(clip.id), workflow_id=f"clip:{clip.id}", payload={},
        attempt=0, max_retries=5, idempotency_key=str(uuid4()),
        correlation_id=uuid4(), lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, tzinfo=UTC) + timedelta(seconds=60),
    )


def _storage_for(clip: Clip) -> FakeStorage:
    return FakeStorage({
        clip.branded_key: _BRANDED,
        clip.thumb_key: _THUMB,
        clip.subtitled_key: _SUBTITLED,
    })


async def test_qa_approves_coherent_bundle_and_records_compliance() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    llm = _CountingLlm()
    ctx = _ctx(clip, movie, llm=llm, video=FakeVideoProcessor(), storage=_storage_for(clip))

    result = await Qa().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.APPROVED and clip.qa_reasons == []
    assert llm.calls == 1
    ((ev, _m),) = [(e, m) for e, m in result.events if e.event_type == "clip.checked"]
    assert ev.approved is True and ev.movie_id == movie.id
    (rec,) = ctx.uow.compliance.records
    assert rec["event_type"] == "qa.approved"
    assert all(c["passed"] for c in rec["details"]["checks"])


async def test_qa_technical_failure_rejects_and_skips_paid_moderation() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    llm = _CountingLlm()
    ctx = _ctx(clip, movie, llm=llm, video=_SilentAudioVideo(), storage=_storage_for(clip))

    result = await Qa().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.REJECTED
    assert any("audio_silence" in r for r in clip.qa_reasons)
    assert llm.calls == 0                     # short-circuit: no paid call
    assert ProviderKind.LLM not in ctx.resolver.resolved
    ((ev, _m),) = [(e, m) for e, m in result.events if e.event_type == "clip.checked"]
    assert ev.approved is False
    (rec,) = ctx.uow.compliance.records
    assert rec["event_type"] == "qa.rejected"
    assert rec["details"]["moderation_skipped"] is True


async def test_qa_measures_silence_on_the_subtitled_artifact() -> None:
    """Increment 10: the branded final carries the music bed and is never
    silent — lost speech is only visible on the subtitled artifact. A clip
    whose SUB is silent while its BRANDED is voiced must still be rejected."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    llm = _CountingLlm()
    ctx = _ctx(clip, movie, llm=llm, video=_SilentOnlyOnSubtitledVideo(),
               storage=_storage_for(clip))

    await Qa().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.REJECTED
    assert any("audio_silence" in r for r in clip.qa_reasons)


async def test_qa_moderation_reject_rejects_with_reasons() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    llm = FakeLlmProvider(FakeLlmConfig(canned={"ModerationVerdict": {
        "violations_hate": "none", "violations_adult": "none",
        "violations_violence_or_death": "claims a real death on camera",
        "violations_clickbait_lie": "none", "violations_scam_or_dangerous": "none",
        "violations_sponsored_ad": "none",
        "approved": False,
    }}))
    ctx = _ctx(clip, movie, llm=llm, video=FakeVideoProcessor(), storage=_storage_for(clip))

    await Qa().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.REJECTED
    assert clip.qa_reasons == ["moderation.violence_or_death: claims a real death on camera"]


async def test_qa_idempotent_when_already_checked() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    clip.mark_approved()
    clip.pull_events()
    ctx = _ctx(clip, movie, llm=_CountingLlm(), video=FakeVideoProcessor(),
               storage=FakeStorage({}))

    result = await Qa().handle(_task_for(clip), ctx)

    assert result.events == []
    assert ctx.resolver.resolved == []
    assert ctx.uow.compliance.records == []


async def test_qa_terminal_llm_failure_propagates() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    ctx = _ctx(clip, movie, llm=_FailingLlm(LlmOutputError("bad")),
               video=FakeVideoProcessor(), storage=_storage_for(clip))

    with pytest.raises(LlmOutputError):
        await Qa().handle(_task_for(clip), ctx)
    assert clip.status is ClipStatus.READY    # no verdict on an ERROR
    assert ctx.uow.compliance.records == []


async def test_qa_transient_probe_failure_propagates() -> None:
    class _TransientVideo(FakeVideoProcessor):
        async def probe(self, path):
            raise RetryableError("transient probe failure")

    movie = _movie(TenantId(str(uuid4())))
    clip = _ready_clip(movie)
    ctx = _ctx(clip, movie, llm=_CountingLlm(), video=_TransientVideo(),
               storage=_storage_for(clip))

    with pytest.raises(RetryableError):
        await Qa().handle(_task_for(clip), ctx)
    assert clip.status is ClipStatus.READY


async def test_qa_requires_ready_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = Clip.discover(tenant_id=movie.tenant_id, movie_id=movie.id,
                         rng=TimeRange(start=0.0, end=16.0))
    clip.pull_events()
    ctx = _ctx(clip, movie, llm=_CountingLlm(), video=FakeVideoProcessor(),
               storage=FakeStorage({}))
    with pytest.raises(InvariantViolation):
        await Qa().handle(_task_for(clip), ctx)