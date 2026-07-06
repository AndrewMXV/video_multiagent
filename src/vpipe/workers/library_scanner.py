"""LibraryScanner worker: probes a registered movie and marks it SCANNED.

Downloads the source object from tenant-scoped storage to a local temp file
and probes it via the VideoProcessor port for the real duration.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import ClassVar

from vpipe.contexts.movies.domain import MovieStatus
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


class LibraryScanner(Worker):
    """Reload the movie referenced by the task, probe its source, and mark it scanned."""

    task_type: ClassVar[str] = "library_scanner"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"library_scanner: movie {movie_id} not found")
        if movie.status != MovieStatus.REGISTERED:
            # Idempotent no-op: a redelivered task raced a completed/failed scan.
            # The work already happened (or the movie has since failed); skip
            # rather than raise InvalidStateTransition on the losing delivery.
            ctx.logger.info(
                "library_scanner.skip_already_done",
                movie_id=str(movie_id),
                status=movie.status.value,
            )
            return WorkerResult()

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        video = ctx.resolver.resolve(ProviderKind.VIDEO)
        src_ref = ObjectRef(bucket=_MEDIA_BUCKET, key=movie.source_path)
        with tempfile.TemporaryDirectory() as td:
            src_path = Path(td) / "source"
            await _download(storage, src_ref, src_path)
            info = await video.probe(src_path)
        movie.mark_scanned(info.duration)
        await ctx.uow.movies.update(movie)
        ctx.logger.info("movie.scanned", movie_id=str(movie_id), duration=info.duration)
        # movie.pull_events() yields MovieScanned (payload includes movie_id),
        # recorded by the domain via make_meta -> inherits the bound correlation.
        return WorkerResult(events=movie.pull_events())
