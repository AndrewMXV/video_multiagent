"""VideoCutter worker: clip span -> 9:16 render (VIDEO port) -> tenant storage.

Downloads the clip's source movie from tenant-scoped storage to a local temp
file, renders the clip's ``[start_time, end_time)`` span via the VideoProcessor
port into a vertical (9:16) file, uploads the render to the media bucket, and
marks the clip RENDERED.

Idempotent: a redelivered task that finds the clip already RENDERED is a pure
no-op -- it never resolves or invokes the VIDEO/STORAGE providers again, so
retries never re-render. Transient provider failures (``RetryableError``) are
NOT caught here; they propagate so the ``WorkerRunner`` can back off and retry.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.contexts.movies.media_paths import render_folder
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import ClipId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.ports.video import RenderProfile
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class VideoCutter(Worker):
    """Reload the clip, render its span, and mark it rendered."""

    task_type: ClassVar[str] = "video_cutter"

    def __init__(self, *, profile: RenderProfile | None = None) -> None:
        # Composition threads Settings.render (mirror/sharpen) in here; the
        # default profile keeps unit harnesses zero-ceremony.
        self._profile = profile or RenderProfile()

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"video_cutter: clip {clip_id} not found")

        # Idempotency: never re-render on redelivery.
        if clip.status is ClipStatus.RENDERED:
            ctx.logger.info("video_cutter.skip_already_rendered", clip_id=str(clip_id))
            return WorkerResult()

        movie = await ctx.uow.movies.get(clip.movie_id)
        if movie is None:
            raise InvariantViolation(f"video_cutter: movie {clip.movie_id} not found")

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        video = ctx.resolver.resolve(ProviderKind.VIDEO)

        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "source"
            await _download(storage, ObjectRef(bucket=_MEDIA_BUCKET, key=movie.source_path), src)
            out = Path(td) / "render.mp4"
            # may raise RetryableError
            await video.render_clip(
                src, out, start=clip.start_time, end=clip.end_time, profile=self._profile
            )
            # Grouped renders: every artifact of one movie lands in one folder
            # (readable title slug + id prefix). Downstream stages DERIVE their
            # keys from this one, so the folder is decided exactly once, here.
            folder = render_folder(movie.title, movie.id)
            key = f"renders/{folder}/{clip.id}.mp4"
            ref = ObjectRef(bucket=_MEDIA_BUCKET, key=key)
            await storage.put(ref, out.read_bytes(), content_type="video/mp4")

        clip.mark_rendered(bucket=_MEDIA_BUCKET, key=key)
        await ctx.uow.clips.update(clip)
        ctx.logger.info("clip.rendered", clip_id=str(clip_id), movie_id=str(clip.movie_id))
        # ClipRendered payload includes movie_id (via make_meta).
        return WorkerResult(events=clip.pull_events())
