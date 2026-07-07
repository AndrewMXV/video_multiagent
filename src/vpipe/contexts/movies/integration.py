"""Published integration events for the Movies context.

These are the ONLY symbols other contexts / the workflow engine may depend on.
All are registered into EVENT_REGISTRY via @register (keyed on ``event_type``).
Every payload carries ``movie_id`` so the engine can route by movie (D2).
"""
from __future__ import annotations

from typing import ClassVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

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


class CandidateSpan(BaseModel):
    """An LLM-selected clip candidate. Published event vocabulary (movies context owns it)."""

    model_config = ConfigDict(extra="forbid")

    start: float
    end: float
    # worker pre-clamps; bounds enforced OUTSIDE the LLM strict boundary
    viral_score: float = Field(ge=0.0, le=1.0)
    emotion: str  # plain str on the wire; the Emotion Literal lives at the LLM boundary
    excerpt: str  # may be "" when no segment overlaps


@register
class MovieAnalyzed(DomainEvent):
    """MovieAnalysis produced candidate spans + dominant emotion."""

    event_type: ClassVar[str] = "movie.analyzed"

    schema_version: int = 2
    movie_id: UUID
    scene_count: int
    dominant_emotion: str
    candidate_spans: list[CandidateSpan]
    language: str
