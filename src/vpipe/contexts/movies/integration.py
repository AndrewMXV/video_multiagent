"""Published integration events for the Movies context.

These are the ONLY symbols other contexts / the workflow engine may depend on.
All are registered into EVENT_REGISTRY via @register (keyed on ``event_type``).
Every payload carries ``movie_id`` so the engine can route by movie (D2).
"""
from __future__ import annotations

from typing import ClassVar
from uuid import UUID

from vpipe.core.events import DomainEvent, register


@register
class MovieAdded(DomainEvent):
    """A movie was registered (control-plane trigger for clip_pipeline)."""

    event_type: ClassVar[str] = "movie.added"

    movie_id: UUID
    source_path: str
    source: str
    language: str
    title: str


@register
class MovieScanned(DomainEvent):
    """LibraryScanner probed the source and recorded its duration."""

    event_type: ClassVar[str] = "movie.scanned"

    movie_id: UUID
    duration: float
    subtitle_path: str | None = None


@register
class TranscriptGenerated(DomainEvent):
    """Transcriber produced a transcript for this movie (SCANNED -> TRANSCRIBED)."""

    event_type: ClassVar[str] = "transcript.generated"

    movie_id: UUID
    bucket: str
    key: str
    language: str
    segment_count: int


@register
class MovieAnalyzed(DomainEvent):
    """MovieAnalysis produced candidate spans + dominant emotion."""

    event_type: ClassVar[str] = "movie.analyzed"

    movie_id: UUID
    scene_count: int
    dominant_emotion: str
    candidate_spans: list[tuple[float, float]]
    language: str
