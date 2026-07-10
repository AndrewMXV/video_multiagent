"""Unit tests for the Branding worker.

Pure DI: fakes/spies are constructed directly in this module (no infra). The
worker must be idempotent (never re-overlay on redelivery), branch on
``storage.exists()`` for the missing-logo copy-through path, and let
transient provider errors (``RetryableError``) propagate uncaught -- INCLUDING
from the ``exists()`` probe itself, which is not wrapped in try/except -- so
the runner can retry with backoff.
"""
from __future__ import annotations

import hashlib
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
from vpipe.plugins.video_fake import FakeVideoProcessor
from vpipe.workers.branding import Branding

pytestmark = pytest.mark.asyncio

_SUBTITLED_BYTES = b"FAKE-SUBTITLED-CLIP-BYTES-0123456789"
_LOGO_BYTES = b"\x89PNG-fake-logo-bytes-ABCDEFG"
_LOGO_KEY = "assets/logo.png"


# --------------------------------------------------------------------------- #
# In-memory fakes for the persistence + plugin seams                          #
# --------------------------------------------------------------------------- #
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
    """Fake storage seeded with known objects + a switchable ``exists()``.

    ``get()`` streams the seeded bytes for a known key; ``put()`` records
    every call for assertions; ``exists()`` answers per the ``logo_exists``
    switch (or raises ``RetryableError`` when ``exists_raises`` is set,
    simulating a transient storage fault on the probe itself)."""

    def __init__(
        self,
        objects: dict[str, bytes],
        *,
        logo_exists: bool = False,
        exists_raises: bool = False,
    ) -> None:
        self._objects = dict(objects)
        self.logo_exists = logo_exists
        self.exists_raises = exists_raises
        self.put_calls: list[tuple[object, bytes]] = []
        self.put_keys: list[str] = []
        self.exists_calls: list[object] = []

    async def get(self, ref):
        assert ref.key in self._objects, f"unexpected object key {ref.key!r}"
        yield self._objects[ref.key]

    async def put(self, ref, data, *, content_type: str | None = None) -> ObjectStat:
        self.put_calls.append((ref, data))
        self.put_keys.append(ref.key)
        self._objects[ref.key] = data if isinstance(data, bytes) else b""
        size = len(data) if isinstance(data, bytes) else 0
        return ObjectStat(size=size, etag="fake-etag", content_type=content_type)

    async def exists(self, ref) -> bool:
        self.exists_calls.append(ref)
        if self.exists_raises:
            raise RetryableError("transient exists failure")
        if ref.key == _LOGO_KEY:
            return self.logo_exists
        return ref.key in self._objects

    async def list_keys(self, bucket: str, *, prefix: str) -> list[str]:
        return sorted(k for k in self._objects if k.startswith(prefix))


class _TransientVideo:
    """Simulates a transient provider failure (e.g. ffmpeg worker overload)."""

    async def overlay_logo(self, src, dst, *, logo, profile) -> None:  # noqa: ARG002
        raise RetryableError("transient overlay failure")


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #
def _fake_ctx(clip: Clip, *, video: object, storage: object) -> WorkerContext:
    tenant = TenantContext(tenant_id=clip.tenant_id)
    uow = FakeUoW(tenant)
    uow.clips.seed(clip)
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
        worker="branding",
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


def _branded_clip(movie: Movie) -> Clip:
    clip = _subtitled_clip(movie)
    clip.mark_branded(bucket="media", key=f"renders/{clip.id}.branded.mp4")
    clip.pull_events()           # drop clip.branded from setup
    return clip


# --------------------------------------------------------------------------- #
# Branding worker                                                             #
# --------------------------------------------------------------------------- #
async def test_branding_overlays_and_marks_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {clip.subtitled_key: _SUBTITLED_BYTES, _LOGO_KEY: _LOGO_BYTES},
        logo_exists=True,
    )
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    result = await Branding().handle(_task_for(clip), ctx)

    # clip branded + event emitted
    assert clip.status is ClipStatus.BRANDED
    branded_events = [e for e, _ in result.events if e.event_type == "clip.branded"]
    assert len(branded_events) == 1
    assert branded_events[0].movie_id == movie.id

    # .branded.mp4 object written with the fake overlay bytes derived from
    # (subtitled bytes, the EXACT logo bytes) -- proving the exact logo
    # reached the port.
    key = f"renders/{clip.id}.branded.mp4"
    assert storage.put_keys and key in storage.put_keys
    put_ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    assert put_ref.bucket == "media"

    digest = hashlib.sha1(_LOGO_BYTES).hexdigest()[:8].encode()
    expected = b"FAKE-BRAND-" + digest + b"-" + _SUBTITLED_BYTES[:16]
    assert put_bytes == expected

    # clip repo reflects the persisted transition, with matching branded_key
    reloaded = await ctx.uow.clips.get(clip.id)
    assert reloaded.status == ClipStatus.BRANDED
    assert reloaded.branded_bucket == "media"
    assert reloaded.branded_key == key


async def test_branding_copy_through_when_no_logo() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {clip.subtitled_key: _SUBTITLED_BYTES}, logo_exists=False
    )
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    with structlog.testing.capture_logs() as logs:
        result = await Branding().handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.branded.mp4"
    put_ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    assert put_bytes == _SUBTITLED_BYTES        # unchanged subtitled bytes
    assert ProviderKind.VIDEO not in ctx.resolver.resolved  # VIDEO never resolved

    # spec decision #3: a missing logo is a config STATE, logged as a warning.
    warnings = [
        log for log in logs
        if log.get("event") == "branding.logo_absent" and log.get("log_level") == "warning"
    ]
    assert len(warnings) == 1
    assert warnings[0]["clip_id"] == str(clip.id)

    assert clip.status is ClipStatus.BRANDED
    branded_events = [e for e, _ in result.events if e.event_type == "clip.branded"]
    assert len(branded_events) == 1


_TRACK_KEY = "assets/music/beat.mp3"


async def test_branding_mixes_music_over_the_logo_output() -> None:
    """Increment 10: with a seeded track the final artifact is the MUSIC pass
    over the LOGO pass (fake bytes prove both the order and the exact track)."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {
            clip.subtitled_key: _SUBTITLED_BYTES,
            _LOGO_KEY: _LOGO_BYTES,
            _TRACK_KEY: b"FAKE-MP3-BYTES",
        },
        logo_exists=True,
    )
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    await Branding().handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.branded.mp4"
    _ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    logo_digest = hashlib.sha1(_LOGO_BYTES).hexdigest()[:8].encode()
    logo_out = b"FAKE-BRAND-" + logo_digest + b"-" + _SUBTITLED_BYTES[:16]
    track_digest = hashlib.sha1(b"beat.mp3").hexdigest()[:8].encode()
    assert put_bytes == b"FAKE-MUSIC-" + track_digest + b"-" + logo_out[:16]
    assert clip.status is ClipStatus.BRANDED


async def test_branding_music_pick_is_deterministic_across_retries() -> None:
    """Same clip id + same library -> same track -> identical output bytes,
    no matter how often the task is re-run (user decision: retry-safe pick)."""
    movie = _movie(TenantId(str(uuid4())))
    tracks = {f"assets/music/{n}.mp3": b"x" for n in ("a", "b", "c", "d", "e")}
    clip = _subtitled_clip(movie)
    key = f"renders/{clip.id}.branded.mp4"

    outs: list[bytes] = []
    for _ in range(2):
        storage = _FakeStorageWithObjects(
            {clip.subtitled_key: _SUBTITLED_BYTES, **tracks}, logo_exists=False
        )
        ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)
        clip.status = ClipStatus.SUBTITLED   # undo the previous run's transition
        await Branding().handle(_task_for(clip), ctx)
        outs.append(next(b for r, b in storage.put_calls if r.key == key))

    assert outs[0].startswith(b"FAKE-MUSIC-")
    assert outs[0] == outs[1]


async def test_branding_music_disabled_skips_the_mix() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {clip.subtitled_key: _SUBTITLED_BYTES, _TRACK_KEY: b"FAKE-MP3-BYTES"},
        logo_exists=False,
    )
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    await Branding(music=False).handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.branded.mp4"
    _ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    assert put_bytes == _SUBTITLED_BYTES         # no music pass, no logo -> verbatim


async def test_branding_music_absent_warns_and_passes_through() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {clip.subtitled_key: _SUBTITLED_BYTES}, logo_exists=False
    )
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    with structlog.testing.capture_logs() as logs:
        await Branding().handle(_task_for(clip), ctx)

    warnings = [
        log for log in logs
        if log.get("event") == "branding.music_absent" and log.get("log_level") == "warning"
    ]
    assert len(warnings) == 1
    key = f"renders/{clip.id}.branded.mp4"
    _ref, put_bytes = next((r, b) for r, b in storage.put_calls if r.key == key)
    assert put_bytes == _SUBTITLED_BYTES


async def test_branding_idempotent_when_already_branded() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _branded_clip(movie)  # status BRANDED already
    storage = _FakeStorageWithObjects({})
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    result = await Branding().handle(_task_for(clip), ctx)

    assert result.events == []            # no new events
    assert storage.put_calls == []        # nothing put
    assert ctx.resolver.resolved == []    # neither VIDEO nor STORAGE resolved


async def test_branding_requires_subtitled_clip() -> None:
    movie = _movie(TenantId(str(uuid4())))
    rendered = _rendered_clip(movie)
    storage = _FakeStorageWithObjects({})
    ctx = _fake_ctx(rendered, video=FakeVideoProcessor(), storage=storage)

    with pytest.raises(InvariantViolation):
        await Branding().handle(_task_for(rendered), ctx)


async def test_branding_transient_storage_error_propagates() -> None:
    """The money test for decision #3: exists() is NOT wrapped in try/except."""
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {clip.subtitled_key: _SUBTITLED_BYTES}, exists_raises=True
    )
    ctx = _fake_ctx(clip, video=FakeVideoProcessor(), storage=storage)

    with pytest.raises(RetryableError):
        await Branding().handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.branded.mp4"
    assert key not in storage.put_keys    # nothing put at the branded key
    assert clip.status is ClipStatus.SUBTITLED


async def test_branding_propagates_retryable_from_overlay() -> None:
    movie = _movie(TenantId(str(uuid4())))
    clip = _subtitled_clip(movie)
    storage = _FakeStorageWithObjects(
        {clip.subtitled_key: _SUBTITLED_BYTES, _LOGO_KEY: _LOGO_BYTES},
        logo_exists=True,
    )
    ctx = _fake_ctx(clip, video=_TransientVideo(), storage=storage)

    with pytest.raises(RetryableError):
        await Branding().handle(_task_for(clip), ctx)

    key = f"renders/{clip.id}.branded.mp4"
    assert key not in storage.put_keys    # nothing put at the branded key
    assert clip.status is ClipStatus.SUBTITLED
