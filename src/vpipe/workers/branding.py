"""Branding worker: watermark the tenant's logo onto the subtitled clip.

Reloads the clip, downloads the subtitled render from tenant-scoped storage,
and branches on ``storage.exists(logo_ref)``: when the tenant's logo asset is
present at ``assets/logo.png`` the worker overlays it (top-right,
semi-transparent) via the VIDEO port; when absent, the subtitled bytes are
republished unchanged at the ``.branded.mp4`` key and the VIDEO provider is
never invoked. Either way the clip is marked BRANDED, completing the pipeline.

Idempotent: a redelivered task that finds the clip already BRANDED is a pure
no-op -- it never resolves or invokes the STORAGE/VIDEO providers again, so
retries never re-overlay. The ``exists()`` probe is NOT wrapped in try/except:
a transient storage fault must propagate, not silently fall through to
copy-through. Transient provider failures (``RetryableError``) from the probe
or the overlay are NOT caught here; they propagate so the ``WorkerRunner`` can
back off and retry.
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
from vpipe.core.ports.video import BrandProfile
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Branding(Worker):
    """Reload the clip, watermark its logo (or copy through), and mark it branded."""

    task_type: ClassVar[str] = "branding"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"branding: clip {clip_id} not found")

        # Idempotency: never re-overlay on redelivery, before any provider resolve.
        if clip.status is ClipStatus.BRANDED:
            ctx.logger.info("branding.skip_already_branded", clip_id=str(clip_id))
            return WorkerResult()

        if clip.status is not ClipStatus.SUBTITLED or not clip.subtitled_key:
            raise InvariantViolation(
                f"branding: clip {clip_id} not subtitled (status={clip.status.value!r})"
            )

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)

        # Derived key: same folder as the subtitled artifact (grouped per
        # movie) — renders/{folder}/{clip_id}.sub.mp4 -> .branded.mp4.
        key = clip.subtitled_key.removesuffix(".sub.mp4") + ".branded.mp4"
        ref = ObjectRef(bucket=_MEDIA_BUCKET, key=key)

        with tempfile.TemporaryDirectory() as td:
            subtitled = Path(td) / "subtitled.mp4"
            subtitled_ref = ObjectRef(
                bucket=clip.subtitled_bucket or _MEDIA_BUCKET, key=clip.subtitled_key
            )
            await _download(storage, subtitled_ref, subtitled)

            profile = BrandProfile()
            logo_ref = ObjectRef(bucket=_MEDIA_BUCKET, key=profile.logo_key)
            # NOT wrapped in try/except: a transient storage fault must
            # propagate, not fall through to copy-through.
            if await storage.exists(logo_ref):
                logo_path = Path(td) / "logo.png"
                await _download(storage, logo_ref, logo_path)
                out = Path(td) / "out.mp4"
                video = ctx.resolver.resolve(ProviderKind.VIDEO)
                # may raise RetryableError
                await video.overlay_logo(subtitled, out, logo=logo_path, profile=profile)
                await storage.put(ref, out.read_bytes(), content_type="video/mp4")
            else:
                # No logo configured for the tenant: republish unchanged.
                await storage.put(ref, subtitled.read_bytes(), content_type="video/mp4")
                ctx.logger.warning(
                    "branding.logo_absent",
                    tenant_id=str(ctx.tenant.tenant_id),
                    clip_id=str(clip_id),
                )

        clip.mark_branded(bucket=_MEDIA_BUCKET, key=key)
        await ctx.uow.clips.update(clip)
        ctx.logger.info("clip.branded", clip_id=str(clip_id), movie_id=str(clip.movie_id))
        # ClipBranded payload includes movie_id (via make_meta).
        return WorkerResult(events=clip.pull_events())
