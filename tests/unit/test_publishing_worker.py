"""Unit tests for the Publishing worker (upload + thumbnail + history)."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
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
from vpipe.plugins.publisher_fake import FakePublisher, FakePublisherConfig
from vpipe.workers.publishing import Publishing

pytestmark = pytest.mark.asyncio

_BRANDED = b"BRANDED-" + b"x" * 64
_THUMB = b"THUMB-" + b"y" * 64


class FakeClipRepo:
    def __init__(self) -> None:
        self._clips: dict[str, Clip] = {}

    def seed(self, clip: Clip) -> None:
        self._clips[str(clip.id)] = clip

    async def get(self, clip_id: ClipId) -> Clip | None:
        return self._clips.get(str(clip_id))

    async def update(self, clip: Clip) -> None:
        pass


class FakeMovieRepo:
    def __init__(self) -> None:
        self._movies: dict[str, Movie] = {}

    def seed(self, movie: Movie) -> None:
        self._movies[str(movie.id)] = movie

    async def get(self, movie_id: MovieId) -> Movie | None:
        return self._movies.get(str(movie_id))


class FakePublicationsRepo:
    def __init__(self) -> None:
        self.records: list[dict] = []
        self.seeded: set[tuple[str, str]] = set()   # (clip_id, platform) already published

    def seed(self, clip_id, platform: str = "youtube") -> None:
        self.seeded.add((str(clip_id), platform))

    async def exists(self, *, clip_id, platform: str) -> bool:
        return (str(clip_id), platform) in self.seeded or any(
            str(r["clip_id"]) == str(clip_id) and r["platform"] == platform
            for r in self.records
        )

    async def record_published(self, **kw) -> None:
        self.records.append(kw)


class FakeComplianceRepo:
    def __init__(self) -> None:
        self.records: list[dict] = []

    async def record(self, **kw) -> None:
        self.records.append(kw)


class FakeUoW:
    def __init__(self, tenant: TenantContext) -> None:
        self.tenant = tenant
        self.clips = FakeClipRepo()
        self.movies = FakeMovieRepo()
        self.publications = FakePublicationsRepo()
        self.compliance = FakeComplianceRepo()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


class FakeResolver:
    def __init__(self, *, publisher: object, storage: object) -> None:
        self._publisher, self._storage = publisher, storage
        self.resolved: list[ProviderKind] = []

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:  # noqa: ARG002
        self.resolved.append(kind)
        if kind is ProviderKind.PUBLISHING:
            return self._publisher
        if kind is ProviderKind.STORAGE:
            return self._storage
        raise ProviderNotFound(f"no fake provider for {kind}")


class FakeStorage:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self._objects = dict(objects)

    async def get(self, ref):
        assert ref.key in self._objects, f"unexpected key {ref.key!r}"
        yield self._objects[ref.key]

    async def put(self, ref, data, *, content_type=None) -> ObjectStat:  # pragma: no cover
        return ObjectStat(size=len(data), etag="fake", content_type=content_type)


class _QuotaPublisher:
    async def upload_video(self, video, **kw):  # noqa: ARG002
        raise InvariantViolation("youtube upload: daily quota exhausted — replay tomorrow")

    async def set_thumbnail(self, video_id, thumbnail):  # pragma: no cover
        return True


class _TransientPublisher:
    async def upload_video(self, video, **kw):  # noqa: ARG002
        raise RetryableError("youtube upload: transient 503")

    async def set_thumbnail(self, video_id, thumbnail):  # pragma: no cover
        return True


def _movie(tenant_id: TenantId) -> Movie:
    movie = Movie.register(tenant_id=tenant_id, title="My Movie", source="local",
                           language="en", source_path="/library/m.mp4")
    movie.pull_events()
    movie.mark_scanned(120.0)
    movie.pull_events()
    return movie


def _approved_clip(movie: Movie) -> Clip:
    clip = Clip.discover(tenant_id=movie.tenant_id, movie_id=movie.id,
                         rng=TimeRange(start=0.0, end=16.0),
                         viral_score=0.9, emotion="joy", transcript="hello")
    clip.mark_rendered(bucket="media", key=f"renders/m-1/{clip.id}.mp4")
    clip.mark_subtitled(bucket="media", key=f"renders/m-1/{clip.id}.sub.mp4")
    clip.mark_branded(bucket="media", key=f"renders/m-1/{clip.id}.branded.mp4")
    clip.mark_ready(title="Great Title", description="Nice.", hashtags=["#a", "#b"],
                    thumb_bucket="media", thumb_key=f"renders/m-1/{clip.id}.thumb.jpg")
    clip.mark_approved()
    clip.pull_events()
    return clip


def _ctx(clip: Clip, movie: Movie, *, publisher, storage) -> WorkerContext:
    tenant = TenantContext(tenant_id=clip.tenant_id)
    uow = FakeUoW(tenant)
    uow.clips.seed(clip)
    uow.movies.seed(movie)
    return WorkerContext(
        logger=structlog.get_logger("test"), tenant=tenant, uow=uow,
        resolver=FakeResolver(publisher=publisher, storage=storage),
        clock=FixedClock(datetime(2026, 7, 9, tzinfo=UTC)),
    )


def _task_for(clip: Clip) -> LeasedTask:
    return LeasedTask(
        id=uuid4(), tenant_id=clip.tenant_id, worker="publishing", entity_type="clip",
        entity_id=str(clip.id), workflow_id=None, payload={},
        attempt=0, max_retries=5, idempotency_key=f"publish:{clip.id}",
        correlation_id=uuid4(), lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 9, tzinfo=UTC) + timedelta(seconds=60),
    )


def _storage_for(clip: Clip) -> FakeStorage:
    return FakeStorage({clip.branded_key: _BRANDED, clip.thumb_key: _THUMB})


async def test_publishing_uploads_bundle_and_records_history() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    publisher = FakePublisher(FakePublisherConfig())
    ctx = _ctx(clip, movie, publisher=publisher, storage=_storage_for(clip))

    result = await Publishing(privacy_status="private").handle(_task_for(clip), ctx)

    (upload,) = publisher.uploads
    assert upload["title"] == "Great Title"
    assert upload["tags"] == ["#a", "#b"] and upload["privacy"] == "private"
    assert upload["language"] == "en"
    assert "#a #b" in upload["description"]          # hashtags appended
    assert publisher.thumbnails and publisher.thumbnails[0][0] == upload["video_id"]

    assert clip.status is ClipStatus.PUBLISHED
    assert clip.published_video_id == upload["video_id"]
    (pub,) = ctx.uow.publications.records
    assert pub["external_id"] == upload["video_id"] and pub["platform"] == "youtube"
    (comp,) = ctx.uow.compliance.records
    assert comp["event_type"] == "publish.succeeded"
    ((ev, _m),) = [(e, m) for e, m in result.events if e.event_type == "clip.published"]
    assert ev.url.startswith("https://youtu.be/")


async def test_publishing_idempotent_when_already_published() -> None:
    """Per-platform idempotency: a publications row for (clip, platform) makes
    the task a no-op — the quota is never re-spent (increment 13)."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    publisher = FakePublisher(FakePublisherConfig())
    ctx = _ctx(clip, movie, publisher=publisher, storage=FakeStorage({}))
    ctx.uow.publications.seed(clip.id, "youtube")     # already on youtube

    result = await Publishing().handle(_task_for(clip), ctx)

    assert result.events == [] and publisher.uploads == []
    assert ctx.resolver.resolved == []               # quota never re-spent


async def test_publishing_thumbnail_refusal_still_publishes() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    publisher = FakePublisher(FakePublisherConfig(thumbnail_accepted=False))
    ctx = _ctx(clip, movie, publisher=publisher, storage=_storage_for(clip))

    await Publishing().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.PUBLISHED       # benign refusal != failure
    assert publisher.thumbnails                       # it was attempted


async def test_publishing_rejected_upload_records_and_does_not_publish() -> None:
    """Increment 12: a rejected upload (copyright/…) made a video id but no
    publishable video — record compliance publish.rejected, ACK (no retry),
    and never mark_published; the clip keeps its task so it isn't re-enqueued."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    publisher = FakePublisher(FakePublisherConfig(reject_reason="copyright"))
    ctx = _ctx(clip, movie, publisher=publisher, storage=_storage_for(clip))

    await Publishing().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.APPROVED          # NOT published
    assert ctx.uow.publications.records == []          # no publish history
    (comp,) = ctx.uow.compliance.records
    assert comp["event_type"] == "publish.rejected"
    assert comp["details"]["reason"] == "copyright"
    assert not publisher.thumbnails                     # rejected before thumbnail


class _ThumbnailExplodingPublisher(FakePublisher):
    """Upload succeeds; set_thumbnail raises like the real-run incident did."""

    async def set_thumbnail(self, video_id, thumbnail):  # noqa: ARG002
        raise InvariantViolation(
            "youtube thumbnail: The authenticated user doesn't have permissions "
            "to upload and set custom video thumbnails."
        )


async def test_publishing_thumbnail_error_after_upload_still_publishes() -> None:
    """Real-run incident regression: the upload SUCCEEDED (quota spent, video
    live) and then thumbnails.set raised a terminal error — the task DLQ'd and
    a replay would have uploaded a DUPLICATE. Post-upload, ANY thumbnail error
    must degrade to a warning: the clip still reaches PUBLISHED with history."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    publisher = _ThumbnailExplodingPublisher(FakePublisherConfig())
    ctx = _ctx(clip, movie, publisher=publisher, storage=_storage_for(clip))

    await Publishing().handle(_task_for(clip), ctx)

    assert clip.status is ClipStatus.PUBLISHED
    (pub,) = ctx.uow.publications.records            # history still recorded
    assert pub["external_id"] == clip.published_video_id


async def test_publishing_quota_error_is_terminal_nothing_recorded() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    ctx = _ctx(clip, movie, publisher=_QuotaPublisher(), storage=_storage_for(clip))

    with pytest.raises(InvariantViolation, match="quota"):
        await Publishing().handle(_task_for(clip), ctx)
    assert clip.status is ClipStatus.APPROVED
    assert ctx.uow.publications.records == []


async def test_publishing_transient_error_propagates() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    ctx = _ctx(clip, movie, publisher=_TransientPublisher(), storage=_storage_for(clip))

    with pytest.raises(RetryableError):
        await Publishing().handle(_task_for(clip), ctx)
    assert clip.status is ClipStatus.APPROVED


def _task_for_platform(clip: Clip, platform: str) -> LeasedTask:
    t = _task_for(clip)
    return t.model_copy(update={"payload": {"platform": platform}})


async def test_publishing_fans_out_to_a_second_platform() -> None:
    """Increment 13: a clip already published to youtube is still publishable to
    another platform — per-platform idempotency, record-only (no re-transition)."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _approved_clip(movie)
    yt, preview = FakePublisher(FakePublisherConfig()), FakePublisher(FakePublisherConfig())
    publishers = {"youtube": yt, "preview": preview}
    worker = Publishing(publishers=publishers, privacy={"youtube": "private", "preview": "public"})

    # first platform: youtube — transitions APPROVED -> PUBLISHED
    ctx1 = _ctx(clip, movie, publisher=yt, storage=_storage_for(clip))
    await worker.handle(_task_for_platform(clip, "youtube"), ctx1)
    assert clip.status is ClipStatus.PUBLISHED
    assert yt.uploads and yt.uploads[0]["privacy"] == "private"

    # second platform: preview — clip already PUBLISHED, still uploads + records
    ctx2 = _ctx(clip, movie, publisher=preview, storage=_storage_for(clip))
    await worker.handle(_task_for_platform(clip, "preview"), ctx2)
    assert preview.uploads and preview.uploads[0]["privacy"] == "public"
    (pub,) = ctx2.uow.publications.records
    assert pub["platform"] == "preview"

    # re-delivering the youtube task is a no-op (publication already exists)
    ctx3 = _ctx(clip, movie, publisher=yt, storage=_storage_for(clip))
    ctx3.uow.publications.seed(clip.id, "youtube")
    await worker.handle(_task_for_platform(clip, "youtube"), ctx3)
    assert ctx3.uow.publications.records == []


async def test_publishing_requires_approved_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = Clip.discover(tenant_id=movie.tenant_id, movie_id=movie.id,
                         rng=TimeRange(start=0.0, end=16.0))
    clip.pull_events()
    ctx = _ctx(clip, movie, publisher=FakePublisher(FakePublisherConfig()),
               storage=FakeStorage({}))
    with pytest.raises(InvariantViolation):
        await Publishing().handle(_task_for(clip), ctx)
