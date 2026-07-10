"""QA worker: deterministic technical checks + LLM metadata moderation -> verdict.

The publish gate. Reloads the READY clip, measures the FINAL bundle (branded
video: probe geometry/codecs/duration + volumedetect loudness + byte sizes;
thumbnail: byte size; metadata completeness), then — ONLY if every technical
check passed — asks the LLM to moderate the metadata text (reasons-first
schema; the paid call is short-circuited entirely by any technical failure).
The verdict is a first-class OUTCOME: ``mark_approved`` or
``mark_rejected(reasons)``, one ``clip.checked`` event either way (the QA join
always completes), and a compliance event (``qa.approved``/``qa.rejected``
with the full check list) lands in the audit trail.

Idempotent: APPROVED/REJECTED on redelivery is a pure no-op before any
resolve. Transient failures propagate for runner backoff; terminal LLM
failures DLQ after exactly one paid attempt (an LLM *failure* is an error;
only an LLM *verdict* is an outcome).
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.contexts.clips.qa import (
    ModerationVerdict,
    QaRules,
    build_moderation_prompt,
    combine_verdict,
    run_technical_checks,
)
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import ClipId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_MEDIA_BUCKET = "media"


async def _download(storage: StorageProvider, ref: ObjectRef, path: Path) -> None:
    """Stream ``storage.get(ref)`` into the local file at ``path``."""
    with path.open("wb") as fh:
        async for chunk in storage.get(ref):
            fh.write(chunk)


class Qa(Worker):
    """Measure the publishable bundle, moderate the metadata, record the verdict."""

    task_type: ClassVar[str] = "qa"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        clip_id = ClipId(task.entity_id)
        clip: Clip | None = await ctx.uow.clips.get(clip_id)
        if clip is None:
            raise InvariantViolation(f"qa: clip {clip_id} not found")

        # Idempotency: a verdict is final — never re-check on redelivery.
        if clip.status in (ClipStatus.APPROVED, ClipStatus.REJECTED):
            ctx.logger.info(
                "qa.skip_already_checked", clip_id=str(clip_id), status=clip.status.value
            )
            return WorkerResult()

        if (
            clip.status is not ClipStatus.READY
            or not clip.branded_key
            or not clip.thumb_key
            or not clip.subtitled_key
        ):
            raise InvariantViolation(
                f"qa: clip {clip_id} not ready (status={clip.status.value!r})"
            )

        movie = await ctx.uow.movies.get(clip.movie_id)
        if movie is None:
            raise InvariantViolation(f"qa: movie {clip.movie_id} not found")

        rules = QaRules()
        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        video = ctx.resolver.resolve(ProviderKind.VIDEO)

        with tempfile.TemporaryDirectory() as td:
            branded = Path(td) / "branded.mp4"
            await _download(
                storage,
                ObjectRef(bucket=clip.branded_bucket or _MEDIA_BUCKET, key=clip.branded_key),
                branded,
            )
            thumb = Path(td) / "thumb.jpg"
            await _download(
                storage,
                ObjectRef(bucket=clip.thumb_bucket or _MEDIA_BUCKET, key=clip.thumb_key),
                thumb,
            )
            # Silence is measured on the SUBTITLED artifact (speech only):
            # the branded final carries the music bed since increment 10, so
            # it is never silent and would blind the check to lost speech.
            subtitled = Path(td) / "subtitled.mp4"
            await _download(
                storage,
                ObjectRef(
                    bucket=clip.subtitled_bucket or _MEDIA_BUCKET, key=clip.subtitled_key
                ),
                subtitled,
            )
            media = await video.probe(branded)
            audio = await video.measure_audio(subtitled)
            technical = run_technical_checks(
                media=media,
                audio=audio,
                video_bytes_len=branded.stat().st_size,
                thumb_bytes_len=thumb.stat().st_size,
                seo_title=clip.seo_title,
                hashtags=clip.hashtags,
                rules=rules,
            )

        if all(r.passed for r in technical):
            # Only a technically-sound bundle earns the PAID moderation call.
            llm = ctx.resolver.resolve(ProviderKind.LLM)
            messages = build_moderation_prompt(
                title=clip.seo_title or "",
                description=clip.seo_description or "",
                hashtags=clip.hashtags,
                excerpt=clip.transcript,
                language=movie.language,
            )
            # may raise RetryableError (transient) or LlmOutputError (terminal)
            completion = await llm.complete_structured(messages, schema=ModerationVerdict)
            moderation = completion.output
        else:
            moderation = None

        if moderation is None:
            approved = False
            reasons = [f"{r.name}: {r.detail}" for r in technical if not r.passed]
        else:
            approved, reasons = combine_verdict(technical, moderation)

        if approved:
            clip.mark_approved()
        else:
            clip.mark_rejected(reasons=reasons)
        await ctx.uow.clips.update(clip)
        await ctx.uow.compliance.record(
            entity_type="clip",
            entity_id=str(clip.id),
            event_type="qa.approved" if approved else "qa.rejected",
            details={
                "checks": [r.model_dump() for r in technical],
                "moderation_skipped": moderation is None,
                "reasons": reasons,
            },
        )
        ctx.logger.info(
            "clip.checked",
            clip_id=str(clip_id),
            movie_id=str(clip.movie_id),
            approved=approved,
            reasons=reasons[:3],
        )
        return WorkerResult(events=clip.pull_events())
