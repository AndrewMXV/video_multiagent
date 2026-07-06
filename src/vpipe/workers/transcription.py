"""Transcription worker: source movie -> audio (VIDEO port) -> transcript (STT port).

Downloads the source object from tenant-scoped storage to a local temp file,
extracts its audio track via the VideoProcessor port, transcribes the audio via
the SpeechToText port, stores the transcript object in the media bucket, records
a ``TranscriptRecord``, and marks the movie TRANSCRIBED.

Idempotent: a redelivered task that finds the movie already TRANSCRIBED (or a
``TranscriptRecord`` already persisted for it) is a pure no-op -- it never
invokes the STT/VIDEO providers again, so retries never re-pay the API.
Transient provider failures (``RetryableError``) are NOT caught here; they
propagate so the ``WorkerRunner`` can back off and retry.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar
from uuid import uuid4

from vpipe.contexts.movies.domain import Movie, MovieStatus, TranscriptRecord
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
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


class Transcription(Worker):
    """Reload the movie, transcribe its audio, and mark it transcribed."""

    task_type: ClassVar[str] = "transcription"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie: Movie | None = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"transcription: movie {movie_id} not found")

        # Idempotency: never re-pay the STT API on redelivery.
        if movie.status is MovieStatus.TRANSCRIBED:
            ctx.logger.info("transcription.skip_already_done", movie_id=str(movie_id))
            return WorkerResult()
        if await ctx.uow.transcripts.get_for_movie(movie.id) is not None:
            ctx.logger.info("transcription.skip_record_exists", movie_id=str(movie_id))
            return WorkerResult()

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        video = ctx.resolver.resolve(ProviderKind.VIDEO)
        stt = ctx.resolver.resolve(ProviderKind.STT)

        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "source"
            await _download(storage, ObjectRef(bucket=_MEDIA_BUCKET, key=movie.source_path), src)
            audio = Path(td) / "audio.mp3"
            await video.extract_audio(src, audio)  # may raise RetryableError
            # may raise RetryableError
            transcript = await stt.transcribe(audio, language=movie.language)

        key = f"transcripts/{movie.id}.json"
        ref = ObjectRef(bucket=_MEDIA_BUCKET, key=key)
        await storage.put(
            ref, transcript.model_dump_json().encode("utf-8"), content_type="application/json"
        )

        await ctx.uow.transcripts.add(
            TranscriptRecord(
                id=uuid4(),
                tenant_id=ctx.tenant.tenant_id,
                movie_id=movie.id,
                language=transcript.language,
                segment_count=len(transcript.segments),
                bucket=_MEDIA_BUCKET,
                key=key,
                created_at=ctx.clock.now(),
            )
        )
        movie.mark_transcribed(
            bucket=_MEDIA_BUCKET,
            key=key,
            language=transcript.language,
            segment_count=len(transcript.segments),
        )
        await ctx.uow.movies.update(movie)
        ctx.logger.info(
            "movie.transcribed", movie_id=str(movie_id), segment_count=len(transcript.segments)
        )
        # TranscriptGenerated payload includes movie_id (via make_meta).
        return WorkerResult(events=movie.pull_events())
