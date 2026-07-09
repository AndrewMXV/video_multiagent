"""Clip aggregate + TimeRange value object with tenant-aware invariants.

Pure domain — imports only stdlib, pydantic, and vpipe.core (+ this context's
integration event). ``Clip.discover`` builds its EventMeta via ``make_meta`` so
every clip discovered on a run inherits the run's one correlation_id (D3) —
NEVER ``correlation_id=uuid4()`` inline.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

from vpipe.contexts.clips.integration import (
    ClipBranded,
    ClipChecked,
    ClipDiscovered,
    ClipPublished,
    ClipReady,
    ClipRendered,
    ClipSubtitled,
)
from vpipe.core.errors import InvalidStateTransition, InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta, make_meta
from vpipe.core.ids import ClipId, MovieId, TenantId, new_clip_id

_DURATION_TOLERANCE = 1e-9
_PRODUCER = "clips.domain"


@dataclass(frozen=True, slots=True)
class TimeRange:
    """A validated half-open time span ``[start, end)`` in seconds."""

    start: float
    end: float

    def __post_init__(self) -> None:
        if self.start < 0:
            raise InvariantViolation(f"TimeRange.start must be >= 0, got {self.start}")
        if self.end <= self.start:
            raise InvariantViolation(
                f"TimeRange requires start < end, got start={self.start} end={self.end}"
            )

    @property
    def duration(self) -> float:
        """Length of the span in seconds."""
        return self.end - self.start


class ClipStatus(StrEnum):
    """Lifecycle of a clip; forward-moving through the pipeline."""

    DISCOVERED = "discovered"
    SCORED = "scored"
    RENDERED = "rendered"
    SUBTITLED = "subtitled"
    BRANDED = "branded"
    READY = "ready"
    APPROVED = "approved"
    REJECTED = "rejected"
    PUBLISHED = "published"
    FAILED = "failed"


class Clip(BaseModel):
    """A candidate viral clip carved out of a movie."""

    model_config = ConfigDict(extra="forbid", validate_assignment=False)

    id: ClipId
    tenant_id: TenantId
    movie_id: MovieId
    start_time: float
    end_time: float
    duration: float
    viral_score: float | None = None
    emotion: str | None = None
    characters: list[str] = Field(default_factory=list)
    transcript: str | None = None
    status: ClipStatus = ClipStatus.DISCOVERED
    render_bucket: str | None = None
    render_key: str | None = None
    subtitled_bucket: str | None = None
    subtitled_key: str | None = None
    branded_bucket: str | None = None
    branded_key: str | None = None
    seo_title: str | None = None
    seo_description: str | None = None
    hashtags: list[str] = Field(default_factory=list)
    thumb_bucket: str | None = None
    thumb_key: str | None = None
    qa_reasons: list[str] = Field(default_factory=list)
    published_video_id: str | None = None
    published_url: str | None = None
    created_at: datetime
    updated_at: datetime

    _events: list[tuple[DomainEvent, EventMeta]] = PrivateAttr(default_factory=list)

    @model_validator(mode="after")
    def _check_invariants(self) -> Clip:
        if abs(self.duration - (self.end_time - self.start_time)) > _DURATION_TOLERANCE:
            raise InvariantViolation(
                f"duration {self.duration} != end-start "
                f"{self.end_time - self.start_time} for clip {self.id}"
            )
        if self.viral_score is not None and not (0.0 <= self.viral_score <= 1.0):
            raise InvariantViolation(
                f"viral_score must be in [0, 1], got {self.viral_score}"
            )
        return self

    @classmethod
    def discover(
        cls,
        tenant_id: TenantId,
        movie_id: MovieId,
        rng: TimeRange,
        viral_score: float | None = None,
        emotion: str | None = None,
        transcript: str | None = None,
    ) -> Clip:
        """Create a DISCOVERED clip from a validated span, recording ClipDiscovered."""
        now = datetime.now(UTC)
        clip = cls(
            id=new_clip_id(),
            tenant_id=tenant_id,
            movie_id=movie_id,
            start_time=rng.start,
            end_time=rng.end,
            duration=rng.duration,
            viral_score=viral_score,
            emotion=emotion,
            transcript=transcript,
            status=ClipStatus.DISCOVERED,
            created_at=now,
            updated_at=now,
        )
        event = ClipDiscovered(
            clip_id=clip.id,
            movie_id=clip.movie_id,
            start_time=clip.start_time,
            end_time=clip.end_time,
            viral_score=clip.viral_score,
            emotion=clip.emotion,
            transcript=clip.transcript,
        )
        # Build meta via make_meta so the correlation threads the whole run (D3).
        meta = make_meta(
            event_type=ClipDiscovered.event_type,
            tenant_id=tenant_id,
            aggregate_id=clip.id,
            producer=_PRODUCER,
            schema_version=getattr(event, "schema_version", 1),
        )
        clip._events.append((event, meta))
        return clip

    def mark_rendered(self, *, bucket: str, key: str) -> None:
        """Transition DISCOVERED → RENDERED, recording ``clip.rendered``."""
        if not bucket or not key:
            raise InvariantViolation("render ref bucket/key must be non-empty")
        if self.status is not ClipStatus.DISCOVERED:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot render from {self.status.value!r}"
            )
        self.status = ClipStatus.RENDERED
        self.render_bucket = bucket
        self.render_key = key
        self.updated_at = datetime.now(UTC)
        self._record(
            ClipRendered(clip_id=self.id, movie_id=self.movie_id, bucket=bucket, key=key)
        )

    def mark_subtitled(self, *, bucket: str, key: str) -> None:
        """Transition RENDERED → SUBTITLED, recording ``clip.subtitled``."""
        if not bucket or not key:
            raise InvariantViolation("subtitled ref bucket/key must be non-empty")
        if self.status is not ClipStatus.RENDERED:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot subtitle from {self.status.value!r}"
            )
        self.status = ClipStatus.SUBTITLED
        self.subtitled_bucket = bucket
        self.subtitled_key = key
        self.updated_at = datetime.now(UTC)
        self._record(
            ClipSubtitled(clip_id=self.id, movie_id=self.movie_id, bucket=bucket, key=key)
        )

    def mark_branded(self, *, bucket: str, key: str) -> None:
        """Transition SUBTITLED → BRANDED, recording ``clip.branded``."""
        if not bucket or not key:
            raise InvariantViolation("branded ref bucket/key must be non-empty")
        if self.status is not ClipStatus.SUBTITLED:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot brand from {self.status.value!r}"
            )
        self.status = ClipStatus.BRANDED
        self.branded_bucket = bucket
        self.branded_key = key
        self.updated_at = datetime.now(UTC)
        self._record(
            ClipBranded(clip_id=self.id, movie_id=self.movie_id, bucket=bucket, key=key)
        )

    def mark_ready(
        self,
        *,
        title: str,
        description: str,
        hashtags: list[str],
        thumb_bucket: str,
        thumb_key: str,
    ) -> None:
        """Transition BRANDED → READY, recording ``clip.ready``."""
        if not title.strip():
            raise InvariantViolation("seo title must be non-empty")
        if not thumb_bucket or not thumb_key:
            raise InvariantViolation("thumb ref bucket/key must be non-empty")
        if self.status is not ClipStatus.BRANDED:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot mark ready from {self.status.value!r}"
            )
        self.status = ClipStatus.READY
        self.seo_title = title
        self.seo_description = description
        self.hashtags = list(hashtags)
        self.thumb_bucket = thumb_bucket
        self.thumb_key = thumb_key
        self.updated_at = datetime.now(UTC)
        self._record(
            ClipReady(
                clip_id=self.id, movie_id=self.movie_id, bucket=thumb_bucket, key=thumb_key
            )
        )

    def mark_approved(self) -> None:
        """Transition READY → APPROVED (QA verdict), recording ``clip.checked``."""
        if self.status is not ClipStatus.READY:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot approve from {self.status.value!r}"
            )
        self.status = ClipStatus.APPROVED
        self.qa_reasons = []
        self.updated_at = datetime.now(UTC)
        self._record(ClipChecked(clip_id=self.id, movie_id=self.movie_id, approved=True))

    def mark_rejected(self, *, reasons: list[str]) -> None:
        """Transition READY → REJECTED (QA verdict + reasons), recording ``clip.checked``."""
        if not reasons:
            raise InvariantViolation("a QA rejection requires at least one reason")
        if self.status is not ClipStatus.READY:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot reject from {self.status.value!r}"
            )
        self.status = ClipStatus.REJECTED
        self.qa_reasons = list(reasons)
        self.updated_at = datetime.now(UTC)
        self._record(ClipChecked(clip_id=self.id, movie_id=self.movie_id, approved=False))

    def mark_published(self, *, platform: str, video_id: str, url: str) -> None:
        """Transition APPROVED → PUBLISHED, recording ``clip.published``."""
        if not video_id or not url:
            raise InvariantViolation("publish requires a non-empty video_id and url")
        if self.status is not ClipStatus.APPROVED:
            raise InvalidStateTransition(
                f"clip {self.id}: cannot publish from {self.status.value!r}"
            )
        self.status = ClipStatus.PUBLISHED
        self.published_video_id = video_id
        self.published_url = url
        self.updated_at = datetime.now(UTC)
        self._record(
            ClipPublished(
                clip_id=self.id, movie_id=self.movie_id,
                platform=platform, video_id=video_id, url=url,
            )
        )

    def pull_events(self) -> list[tuple[DomainEvent, EventMeta]]:
        """Return and clear the buffered domain events (drained exactly once)."""
        drained = list(self._events)
        self._events.clear()
        return drained

    def _record(self, event: DomainEvent) -> None:
        # Build meta through make_meta so every event on this run shares one
        # correlation_id (D3) — NEVER `correlation_id=uuid4()` inline.
        meta = make_meta(
            event_type=event.event_type,
            tenant_id=self.tenant_id,
            aggregate_id=self.id,
            producer=_PRODUCER,
            schema_version=getattr(event, "schema_version", 1),
        )
        self._events.append((event, meta))
