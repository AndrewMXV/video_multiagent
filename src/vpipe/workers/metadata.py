"""Metadata worker: SEO metadata (LLM) + cover thumbnail -> clip becomes READY.

Reloads the clip and its movie, asks the LLM for title/description/hashtags IN
the movie's language (structured output), deterministically normalizes the
result (the model can never violate the caps), then renders the cover: the
VIDEO port picks a representative frame of the BRANDED clip and burns the
emoji-stripped, word-wrapped title in the TOP third (captions live in the
bottom third, so they never collide). The thumbnail key is DERIVED from
``branded_key`` so it lands in the movie's grouped-render folder.

Idempotent: a redelivered task that finds the clip already READY is a pure
no-op — it never resolves LLM/STORAGE/VIDEO again, so retries never re-pay the
LLM call. Guard order matches movie_analysis: idempotency BEFORE any provider
resolution. Transient failures (``RetryableError``) propagate for runner
backoff; ``LlmOutputError`` and other terminal errors dead-letter after
exactly one paid attempt.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.contexts.clips.metadata import (
    ClipMeta,
    MetaRules,
    build_metadata_prompt,
    normalize_metadata,
    wrap_title,
)
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import ClipId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.ports.video import ThumbStyle
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Metadata(Worker):
    """Reload the clip, generate SEO metadata + a cover thumbnail, mark it READY."""

    task_type: ClassVar[str] = "metadata"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"metadata: clip {clip_id} not found")

        # Idempotency: never re-pay the LLM on redelivery, before any resolve.
        if clip.status is ClipStatus.READY:
            ctx.logger.info("metadata.skip_already_ready", clip_id=str(clip_id))
            return WorkerResult()

        if clip.status is not ClipStatus.BRANDED or not clip.branded_key:
            raise InvariantViolation(
                f"metadata: clip {clip_id} not branded (status={clip.status.value!r})"
            )

        movie = await ctx.uow.movies.get(clip.movie_id)
        if movie is None:
            raise InvariantViolation(f"metadata: movie {clip.movie_id} not found")

        rules = MetaRules()
        llm = ctx.resolver.resolve(ProviderKind.LLM)
        messages = build_metadata_prompt(
            movie_title=movie.title,
            language=movie.language,
            emotion=clip.emotion,
            viral_score=clip.viral_score,
            excerpt=clip.transcript,
            rules=rules,
        )
        # may raise RetryableError (transient) or LlmOutputError (terminal)
        completion = await llm.complete_structured(messages, schema=ClipMeta)
        meta = normalize_metadata(
            completion.output,
            fallback_title=movie.title,
            rules=rules,
            credit_title=movie.title,
        )

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        video = ctx.resolver.resolve(ProviderKind.VIDEO)
        style = ThumbStyle()
        key = clip.branded_key.removesuffix(".branded.mp4") + ".thumb.jpg"

        with tempfile.TemporaryDirectory() as td:
            branded = Path(td) / "branded.mp4"
            branded_ref = ObjectRef(
                bucket=clip.branded_bucket or _MEDIA_BUCKET, key=clip.branded_key
            )
            await _download(storage, branded_ref, branded)

            title_text = Path(td) / "title.txt"
            title_text.write_text(wrap_title(meta.title, style=style), encoding="utf-8")
            thumb = Path(td) / "thumb.jpg"
            # may raise RetryableError
            await video.make_thumbnail(branded, thumb, title_text=title_text, style=style)
            await storage.put(
                ObjectRef(bucket=_MEDIA_BUCKET, key=key),
                thumb.read_bytes(),
                content_type="image/jpeg",
            )

        clip.mark_ready(
            title=meta.title,
            description=meta.description,
            hashtags=meta.hashtags,
            thumb_bucket=_MEDIA_BUCKET,
            thumb_key=key,
        )
        await ctx.uow.clips.update(clip)
        ctx.logger.info(
            "clip.ready", clip_id=str(clip_id), movie_id=str(clip.movie_id),
            seo_title=meta.title,
        )
        return WorkerResult(events=clip.pull_events())
