"""Branding worker: logo watermark + background-music mix — the "final look".

Reloads the clip, downloads the subtitled render from tenant-scoped storage,
and applies up to two passes:

1. LOGO — branches on ``storage.exists(logo_ref)``: present at
   ``assets/logo.png`` -> overlay (top-right, semi-transparent) via the VIDEO
   port; absent -> pass through with a ``branding.logo_absent`` warning.
2. MUSIC (increment 10) — lists ``assets/music/``; a track is picked
   DETERMINISTICALLY from the clip id (retry-safe) and mixed under the speech
   with sidechain ducking (audio-only pass, video stream copied). No tracks ->
   ``branding.music_absent`` warning, same pass-through pattern as the logo.

Either way ONE ``.branded.mp4`` artifact is written and the clip is marked
BRANDED, completing the presentation pipeline.

Idempotent: a redelivered task that finds the clip already BRANDED is a pure
no-op -- it never resolves or invokes the STORAGE/VIDEO providers again, so
retries never re-overlay. The ``exists()``/``list_keys()`` probes are NOT
wrapped in try/except: a transient storage fault must propagate, not silently
fall through to pass-through. Transient provider failures (``RetryableError``)
are NOT caught here; they propagate so the ``WorkerRunner`` can back off and
retry.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.contexts.clips.music import pick_music_track
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import ClipId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.ports.video import BrandProfile
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"
_MUSIC_PREFIX = "assets/music/"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Branding(Worker):
    """Reload the clip, apply logo + music (or pass through), mark it branded."""

    task_type: ClassVar[str] = "branding"

    def __init__(self, *, music: bool = True, music_gain_db: float = -12.0) -> None:
        self._music = music
        self._music_gain_db = music_gain_db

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
            current = subtitled
            # NOT wrapped in try/except: a transient storage fault must
            # propagate, not fall through to pass-through.
            if await storage.exists(logo_ref):
                logo_path = Path(td) / "logo.png"
                await _download(storage, logo_ref, logo_path)
                out = Path(td) / "logo_out.mp4"
                video = ctx.resolver.resolve(ProviderKind.VIDEO)
                # may raise RetryableError
                await video.overlay_logo(current, out, logo=logo_path, profile=profile)
                current = out
            else:
                # No logo configured for the tenant: pass through unchanged.
                ctx.logger.warning(
                    "branding.logo_absent",
                    tenant_id=str(ctx.tenant.tenant_id),
                    clip_id=str(clip_id),
                )

            if self._music:
                tracks = await storage.list_keys(_MEDIA_BUCKET, prefix=_MUSIC_PREFIX)
                track_key = pick_music_track(str(clip_id), tracks)
                if track_key is None:
                    ctx.logger.warning(
                        "branding.music_absent",
                        tenant_id=str(ctx.tenant.tenant_id),
                        clip_id=str(clip_id),
                        hint=f"drop no-copyright files under {_MUSIC_PREFIX}",
                    )
                else:
                    music_path = Path(td) / Path(track_key).name
                    await _download(
                        storage, ObjectRef(bucket=_MEDIA_BUCKET, key=track_key), music_path
                    )
                    mixed = Path(td) / "music_out.mp4"
                    video = ctx.resolver.resolve(ProviderKind.VIDEO)
                    # may raise RetryableError
                    await video.mix_music(
                        current, mixed, music=music_path,
                        music_gain_db=self._music_gain_db, duck=True,
                    )
                    current = mixed
                    ctx.logger.info(
                        "branding.music_mixed", clip_id=str(clip_id), track=track_key
                    )

            await storage.put(ref, current.read_bytes(), content_type="video/mp4")

        clip.mark_branded(bucket=_MEDIA_BUCKET, key=key)
        await ctx.uow.clips.update(clip)
        ctx.logger.info("clip.branded", clip_id=str(clip_id), movie_id=str(clip.movie_id))
        # ClipBranded payload includes movie_id (via make_meta).
        return WorkerResult(events=clip.pull_events())
