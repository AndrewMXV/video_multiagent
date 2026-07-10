"""Publishing worker: upload an APPROVED clip bundle to the platform.

Enqueued by the operator command (``vpipe publish --limit N``) — never by the
pipeline DAG (the workflow completes at QA; publishing cadence is a human/
scheduler decision until the channels increment). Uploads the branded video
with the clip's SEO metadata, then attempts the custom thumbnail — a benign
platform refusal (unverified account) is a WARNING, the video stays published.

Idempotent: PUBLISHED on redelivery is a no-op before any resolve, so a crash
between commit and ack never re-uploads (and never double-spends quota). The
platform handle lands on the clip (published_video_id/url), in the
``publications`` history table, and in the compliance audit trail.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import ClipId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"
_PLATFORM = "youtube"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Publishing(Worker):
    """Upload the clip's publishable bundle and mark it PUBLISHED."""

    task_type: ClassVar[str] = "publishing"

    def __init__(self, *, privacy_status: str = "private") -> None:
        self._privacy_status = privacy_status

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"publishing: clip {clip_id} not found")

        # Idempotency: an upload is paid quota — never repeat it on redelivery.
        if clip.status is ClipStatus.PUBLISHED:
            ctx.logger.info("publishing.skip_already_published", clip_id=str(clip_id))
            return WorkerResult()

        if clip.status is not ClipStatus.APPROVED or not clip.branded_key:
            raise InvariantViolation(
                f"publishing: clip {clip_id} not approved (status={clip.status.value!r})"
            )
        if not clip.seo_title:
            raise InvariantViolation(f"publishing: clip {clip_id} has no metadata")

        movie = await ctx.uow.movies.get(clip.movie_id)
        if movie is None:
            raise InvariantViolation(f"publishing: movie {clip.movie_id} not found")

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        publisher = ctx.resolver.resolve(ProviderKind.PUBLISHING)

        description = clip.seo_description or ""
        if clip.hashtags:
            description = f"{description}\n\n{' '.join(clip.hashtags)}".strip()

        with tempfile.TemporaryDirectory() as td:
            video = Path(td) / "video.mp4"
            await _download(
                storage,
                ObjectRef(bucket=clip.branded_bucket or _MEDIA_BUCKET, key=clip.branded_key),
                video,
            )
            # may raise RetryableError (transient) or terminal errors (quota/auth)
            result = await publisher.upload_video(
                video,
                title=clip.seo_title,
                description=description,
                tags=clip.hashtags,
                privacy=self._privacy_status,
                language=movie.language,
            )

            # REJECTED upload (copyright/duplicate/inappropriate): the platform
            # made a video id but no publishable video. Record it for the
            # monitoring bot, ACK the task (never retry — a copyright rejection
            # would just re-reject), and do NOT mark_published. The clip keeps
            # its (SUCCEEDED) task so the scheduler won't re-enqueue it.
            if (result.rejection_reason
                    or (result.upload_status and result.upload_status != "processed"
                        and result.upload_status != "uploaded")):
                reason = result.rejection_reason or result.upload_status or "rejected"
                await ctx.uow.compliance.record(
                    entity_type="clip",
                    entity_id=str(clip.id),
                    event_type="publish.rejected",
                    details={"platform": _PLATFORM, "video_id": result.video_id,
                             "reason": reason, "upload_status": result.upload_status},
                )
                ctx.logger.warning(
                    "publishing.rejected", clip_id=str(clip_id),
                    video_id=result.video_id, reason=reason,
                )
                return WorkerResult()

            # POST-UPLOAD INVARIANT: the upload above spent real quota and the
            # video EXISTS on the platform — from here on, NOTHING cosmetic may
            # fail the task (a retry/DLQ here re-uploads a duplicate). Real-run
            # incident: an unmatched thumbnail refusal DLQ'd the task after two
            # successful uploads. Thumbnail errors of ANY kind are warnings.
            if clip.thumb_key:
                try:
                    thumb = Path(td) / "thumb.jpg"
                    await _download(
                        storage,
                        ObjectRef(
                            bucket=clip.thumb_bucket or _MEDIA_BUCKET, key=clip.thumb_key
                        ),
                        thumb,
                    )
                    accepted = await publisher.set_thumbnail(result.video_id, thumb)
                except Exception as exc:  # noqa: BLE001 - see post-upload invariant
                    ctx.logger.warning(
                        "publishing.thumbnail_failed",
                        clip_id=str(clip_id),
                        video_id=result.video_id,
                        error=str(exc),
                    )
                else:
                    if not accepted:
                        ctx.logger.warning(
                            "publishing.thumbnail_refused",
                            clip_id=str(clip_id),
                            video_id=result.video_id,
                            hint="YouTube requires a verified account for custom thumbnails",
                        )

        clip.mark_published(platform=_PLATFORM, video_id=result.video_id, url=result.url)
        await ctx.uow.clips.update(clip)
        await ctx.uow.publications.record_published(
            clip_id=clip.id,
            platform=_PLATFORM,
            external_id=result.video_id,
            published_at=ctx.clock.now(),
        )
        await ctx.uow.compliance.record(
            entity_type="clip",
            entity_id=str(clip.id),
            event_type="publish.succeeded",
            details={"platform": _PLATFORM, "video_id": result.video_id, "url": result.url},
        )
        ctx.logger.info(
            "clip.published", clip_id=str(clip_id), video_id=result.video_id, url=result.url
        )
        return WorkerResult(events=clip.pull_events())
