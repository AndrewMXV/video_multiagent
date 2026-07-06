"""LibraryScanner worker: probes a registered movie and marks it SCANNED.

Slice stub: a real scanner would `stat` the source object via the storage
provider to read its duration. Here we resolve the (tenant-scoped) storage
seam — proving the port is wired — and use a deterministic stub duration.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_STUB_DURATION_S = 120.0


class LibraryScanner(Worker):
    """Reload the movie referenced by the task and mark it scanned."""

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
        # Seam touch: resolve the tenant-scoped storage provider. A real
        # scanner would probe the source object here for its true duration.
        ctx.resolver.resolve(ProviderKind.STORAGE)
        duration = _STUB_DURATION_S
        movie.mark_scanned(duration)
        await ctx.uow.movies.update(movie)
        ctx.logger.info("movie.scanned", movie_id=str(movie_id), duration=duration)
        # movie.pull_events() yields MovieScanned (payload includes movie_id),
        # recorded by the domain via make_meta -> inherits the bound correlation.
        return WorkerResult(events=movie.pull_events())
