"""Subtitle worker: transcript segments -> styled ASS -> burned onto rendered clip.

Reloads the clip, loads the movie's transcript object from tenant-scoped
storage, builds a styled ASS document for the clip's ``[start_time, end_time)``
window (T1's ``build_ass``), downloads the rendered clip, burns the ASS onto it
via the VIDEO port, uploads the result to the media bucket, and marks the clip
SUBTITLED. Speechless clips (no transcript segments overlap the window) are
copy-through: the rendered bytes are republished unchanged at the ``.sub.mp4``
key and the VIDEO provider is never invoked.

Idempotent: a redelivered task that finds the clip already SUBTITLED is a pure
no-op -- it never resolves or invokes the STORAGE/VIDEO providers again, so
retries never re-burn. Transient provider failures (``RetryableError``) are
NOT caught here; they propagate so the ``WorkerRunner`` can back off and retry.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import ClipId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.stt import Transcript
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Subtitle(Worker):
    """Reload the clip, burn styled captions onto its render, and mark it subtitled."""

    task_type: ClassVar[str] = "subtitle"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"subtitle: clip {clip_id} not found")

        # Idempotency: never re-burn on redelivery, before any provider resolve.
        if clip.status is ClipStatus.SUBTITLED:
            ctx.logger.info("subtitle.skip_already_subtitled", clip_id=str(clip_id))
            return WorkerResult()

        if clip.status is not ClipStatus.RENDERED or not clip.render_key:
            raise InvariantViolation(
                f"subtitle: clip {clip_id} not rendered (status={clip.status.value!r})"
            )

        record = await ctx.uow.transcripts.get_for_movie(clip.movie_id)
        if record is None:
            raise InvariantViolation(f"subtitle: no transcript for movie {clip.movie_id}")

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)

        transcript_ref = ObjectRef(bucket=record.bucket, key=record.key)
        transcript_chunks = [chunk async for chunk in storage.get(transcript_ref)]
        transcript = Transcript.model_validate_json(b"".join(transcript_chunks))
        ass = build_ass(
            transcript.segments,
            clip_start=clip.start_time,
            clip_end=clip.end_time,
            style=SubtitleStyle(),
        )

        # Derived key: same folder as the render (grouped per movie), decided
        # once by video_cutter — renders/{folder}/{clip_id}.mp4 -> .sub.mp4.
        key = clip.render_key.removesuffix(".mp4") + ".sub.mp4"
        ref = ObjectRef(bucket=_MEDIA_BUCKET, key=key)

        with tempfile.TemporaryDirectory() as td:
            rendered = Path(td) / "rendered.mp4"
            render_ref = ObjectRef(bucket=clip.render_bucket or _MEDIA_BUCKET, key=clip.render_key)
            await _download(storage, render_ref, rendered)

            if ass:
                ass_path = Path(td) / "clip.ass"
                ass_path.write_text(ass, encoding="utf-8")  # noqa: ASYNC240
                out = Path(td) / "out.mp4"
                video = ctx.resolver.resolve(ProviderKind.VIDEO)
                # may raise RetryableError
                await video.burn_subtitles(rendered, out, subtitles=ass_path)
                await storage.put(ref, out.read_bytes(), content_type="video/mp4")
            else:
                # No speech overlaps the clip window: republish the render unchanged.
                await storage.put(ref, rendered.read_bytes(), content_type="video/mp4")

        clip.mark_subtitled(bucket=_MEDIA_BUCKET, key=key)
        await ctx.uow.clips.update(clip)
        ctx.logger.info("clip.subtitled", clip_id=str(clip_id), movie_id=str(clip.movie_id))
        # ClipSubtitled payload includes movie_id (via make_meta).
        return WorkerResult(events=clip.pull_events())
