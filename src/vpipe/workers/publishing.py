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
from vpipe.core.ports.publisher import Publisher
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Publishing(Worker):
    """Upload the clip's publishable bundle to the task's platform.

    Multi-platform (increment 13): the target platform rides in the task
    payload; the worker picks that platform's Publisher from an injected map,
    gates idempotency on ``publications(clip, platform)`` (a clip already on
    YouTube is still un-published on TikTok), and records the per-platform
    publication. ``clip.status`` becomes "published to >=1 platform" — the
    APPROVED->PUBLISHED transition fires on the FIRST platform only.
    """

    task_type: ClassVar[str] = "publishing"

    def __init__(
        self,
        *,
        publishers: dict[str, Publisher] | None = None,
        privacy: dict[str, str] | None = None,
        privacy_status: str = "private",
    ) -> None:
        # publishers: platform name -> adapter (composition injects the real
        # map). None keeps the single-provider path for existing unit harnesses
        # that resolve PUBLISHING via the resolver.
        self._publishers = publishers
        self._privacy = privacy or {}
        self._privacy_status = privacy_status

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        platform = task.payload.get("platform", "youtube")
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"publishing: clip {clip_id} not found")

        # Per-platform idempotency: an upload is paid quota — never repeat it on
        # redelivery, but a different platform is a separate publication.
        if await ctx.uow.publications.exists(clip_id=clip.id, platform=platform):
            ctx.logger.info(
                "publishing.skip_already_published", clip_id=str(clip_id), platform=platform
            )
            return WorkerResult()

        if clip.status not in (ClipStatus.APPROVED, ClipStatus.PUBLISHED) or not clip.branded_key:
            raise InvariantViolation(
                f"publishing: clip {clip_id} not publishable (status={clip.status.value!r})"
            )
        if not clip.seo_title:
            raise InvariantViolation(f"publishing: clip {clip_id} has no metadata")

        movie = await ctx.uow.movies.get(clip.movie_id)
        if movie is None:
            raise InvariantViolation(f"publishing: movie {clip.movie_id} not found")

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        publisher = (
            self._publishers[platform] if self._publishers is not None
            else ctx.resolver.resolve(ProviderKind.PUBLISHING)
        )
        privacy = self._privacy.get(platform, self._privacy_status)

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
                privacy=privacy,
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
                    details={"platform": platform, "video_id": result.video_id,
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

        # Per-platform publication is the source of truth. The clip's
        # APPROVED->PUBLISHED transition fires only on the FIRST platform (its
        # published_video_id/url record the primary platform); a later platform
        # just adds its own publications row.
        if clip.status is ClipStatus.APPROVED:
            clip.mark_published(platform=platform, video_id=result.video_id, url=result.url)
            await ctx.uow.clips.update(clip)
        await ctx.uow.publications.record_published(
            clip_id=clip.id,
            platform=platform,
            external_id=result.video_id,
            published_at=ctx.clock.now(),
        )
        await ctx.uow.compliance.record(
            entity_type="clip",
            entity_id=str(clip.id),
            event_type="publish.succeeded",
            details={"platform": platform, "video_id": result.video_id, "url": result.url},
        )
        ctx.logger.info(
            "clip.published", clip_id=str(clip_id), platform=platform,
            video_id=result.video_id, url=result.url,
        )
        return WorkerResult(events=clip.pull_events())
