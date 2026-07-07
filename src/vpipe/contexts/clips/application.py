"""Application use-cases for the clips context (command side).

`DiscoverClips` enforces the cross-aggregate rule `end_time <= movie.duration`
(which the `TimeRange` VO cannot know) and builds one `Clip` per candidate
span. Spans already discovered for the movie are skipped, so a redelivered
discovery task is a no-op.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from vpipe.contexts.clips.domain import Clip, TimeRange
from vpipe.contexts.clips.repository import ClipsUnitOfWork
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.observability import get_logger

_logger = get_logger(__name__)


class MovieView(Protocol):
    """Structural view of a Movie the clips context is allowed to read.

    Declared locally so the clips context does not import the movies context
    (bounded-context isolation). The concrete `Movie` satisfies it duck-typed.
    """

    id: MovieId
    tenant_id: TenantId
    duration: float | None


class SpanView(Protocol):
    """Structural view of an enriched candidate span (movies context owns the model)."""

    start: float
    end: float
    viral_score: float
    emotion: str
    excerpt: str


class DiscoverClips:
    """Create DISCOVERED clips for a movie from analysis candidate spans."""

    async def execute(
        self,
        uow: ClipsUnitOfWork,
        movie: MovieView,
        spans: Sequence[SpanView],
    ) -> list[Clip]:
        if movie.duration is None or movie.duration <= 0:
            raise InvariantViolation(
                f"cannot discover clips for movie {movie.id}: duration not set"
            )
        existing = await uow.clips.list_for_movie(movie.id)
        seen: set[tuple[float, float]] = {(c.start_time, c.end_time) for c in existing}
        clips: list[Clip] = []
        for s in spans:
            if s.end > movie.duration:
                raise InvariantViolation(
                    f"clip span ({s.start}, {s.end}) exceeds movie duration "
                    f"{movie.duration}"
                )
            key = (float(s.start), float(s.end))
            if key in seen:
                continue
            seen.add(key)
            clip = Clip.discover(
                tenant_id=movie.tenant_id,
                movie_id=movie.id,
                rng=TimeRange(start=float(s.start), end=float(s.end)),
                viral_score=s.viral_score,
                emotion=s.emotion,
                transcript=s.excerpt or None,
            )
            clips.append(clip)
        _logger.info("clips.discovered", movie_id=str(movie.id), count=len(clips))
        return clips
