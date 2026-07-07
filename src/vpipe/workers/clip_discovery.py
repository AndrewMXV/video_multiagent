"""ClipDiscovery worker: turns analysis spans into DISCOVERED clips.

Reads candidate spans from the task payload (a non-authoritative hint carried
from `movie.analyzed`), reloads the authoritative movie, and delegates to the
`DiscoverClips` use-case. Idempotent under redelivery: spans already
discovered for the movie are skipped by the use-case, so a re-run adds nothing.
Emits one `clip.discovered` per new clip; each event payload (recorded by the
domain via make_meta) carries both `clip_id` and `movie_id` (D2/D4).
"""
from __future__ import annotations

from typing import ClassVar

from pydantic import ValidationError

from vpipe.contexts.clips.application import DiscoverClips
from vpipe.contexts.movies.integration import CandidateSpan
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ids import MovieId
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class ClipDiscovery(Worker):
    """Create clips for a movie from `movie.analyzed` candidate spans."""

    task_type: ClassVar[str] = "clip_discovery"

    def __init__(self) -> None:
        self._use_case = DiscoverClips()

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"clip_discovery: movie {movie_id} not found")
        raw = task.payload.get("candidate_spans", [])
        try:
            spans = [CandidateSpan.model_validate(s) for s in raw]
        except ValidationError as exc:
            raise InvariantViolation(
                f"clip_discovery: invalid candidate_spans payload: {exc}"
            ) from exc
        clips = await self._use_case.execute(ctx.uow, movie, spans)
        events: list[tuple[DomainEvent, EventMeta]] = []
        for clip in clips:
            await ctx.uow.clips.add(clip)
            events.extend(clip.pull_events())   # ClipDiscovered: clip_id + movie_id
        ctx.logger.info("clips.created", movie_id=str(movie_id), count=len(clips))
        return WorkerResult(events=events)
