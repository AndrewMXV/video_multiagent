"""MovieAnalysis worker: deterministic stub that marks a movie ANALYZED.

Slice stub: emits a fixed set of candidate spans and a fixed dominant emotion
so the pipeline is reproducible end-to-end without FFmpeg / an LLM. The engine
reducer turns `movie.analyzed` into a `clip_discovery` dispatch and seeds the
join counter from `candidate_spans`.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

_STUB_SPANS: list[tuple[float, float]] = [(10.0, 25.0), (60.0, 78.0)]
_STUB_EMOTION = "joy"


class MovieAnalysis(Worker):
    """Reload the movie and mark it analyzed with stub analysis output."""

    task_type: ClassVar[str] = "movie_analysis"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"movie_analysis: movie {movie_id} not found")
        if movie.status != MovieStatus.TRANSCRIBED:
            # Idempotent no-op: a redelivered task raced a completed analysis
            # (or the movie isn't transcribed yet / has since failed). Analysis
            # is the edge TRANSCRIBED -> ANALYZED (T3 inserted TRANSCRIBED
            # between SCANNED and ANALYZED), so a movie that is not TRANSCRIBED
            # is skipped rather than raising InvalidStateTransition on the
            # losing delivery.
            ctx.logger.info(
                "movie_analysis.skip_already_done",
                movie_id=str(movie_id),
                status=movie.status.value,
            )
            return WorkerResult()
        summary = {
            "scene_count": len(_STUB_SPANS),
            "dominant_emotion": _STUB_EMOTION,
            "candidate_spans": _STUB_SPANS,
            "language": movie.language,
        }
        movie.mark_analyzed(summary)
        await ctx.uow.movies.update(movie)
        ctx.logger.info(
            "movie.analyzed",
            movie_id=str(movie_id),
            scene_count=summary["scene_count"],
        )
        # MovieAnalyzed payload includes movie_id + candidate_spans (via make_meta).
        return WorkerResult(events=movie.pull_events())
