"""Published integration events for the clips context (contract other contexts consume).

``ClipDiscovered`` carries BOTH ``clip_id`` (the emitting aggregate) and
``movie_id`` — the engine routes the workflow by ``movie_id`` (D2), never by the
clip aggregate id.
"""
from __future__ import annotations

from typing import ClassVar
from uuid import UUID

from vpipe.core.events import DomainEvent, register


@register
class ClipDiscovered(DomainEvent):
    """A candidate viral clip was discovered within a movie."""

    event_type: ClassVar[str] = "clip.discovered"

    clip_id: UUID
    movie_id: UUID
    start_time: float
    end_time: float
    viral_score: float | None = None
    emotion: str | None = None
    transcript: str | None = None


@register
class ClipRendered(DomainEvent):
    """A clip was rendered to its final storage location."""

    event_type: ClassVar[str] = "clip.rendered"

    clip_id: UUID
    movie_id: UUID
    bucket: str
    key: str


@register
class ClipSubtitled(DomainEvent):
    """A clip had subtitles burned into its final storage location."""

    event_type: ClassVar[str] = "clip.subtitled"

    clip_id: UUID
    movie_id: UUID
    bucket: str
    key: str


@register
class ClipBranded(DomainEvent):
    """A clip was branded with a logo watermark."""

    event_type: ClassVar[str] = "clip.branded"

    clip_id: UUID
    movie_id: UUID
    bucket: str
    key: str


@register
class ClipReady(DomainEvent):
    """A clip got SEO metadata + a cover thumbnail and is ready to publish."""

    event_type: ClassVar[str] = "clip.ready"

    clip_id: UUID
    movie_id: UUID
    bucket: str
    key: str


@register
class ClipChecked(DomainEvent):
    """A clip passed the QA gate — with an APPROVED or REJECTED verdict."""

    event_type: ClassVar[str] = "clip.checked"

    clip_id: UUID
    movie_id: UUID
    approved: bool


@register
class ClipPublished(DomainEvent):
    """A clip was uploaded to an external platform."""

    event_type: ClassVar[str] = "clip.published"

    clip_id: UUID
    movie_id: UUID
    platform: str
    video_id: str
    url: str
