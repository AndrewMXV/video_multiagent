"""Movie aggregate: invariants + forward-only status machine + event recording.

Pure domain — imports only stdlib, pydantic, and vpipe.core (+ this context's
integration events). NEVER imports sqlalchemy/fastapi/redis. All EventMeta is
built via ``make_meta`` so every event on a run inherits one correlation_id (D3).
"""
from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationError,
    field_validator,
)

from vpipe.contexts.movies.integration import (
    CandidateSpan,
    MovieAdded,
    MovieAnalyzed,
    MovieScanned,
    TranscriptGenerated,
)
from vpipe.core.errors import InvalidStateTransition, InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta, make_meta
from vpipe.core.ids import MovieId, TenantId, new_movie_id

_PRODUCER = "vpipe.contexts.movies"


class MovieStatus(StrEnum):
    """Forward-only lifecycle; any non-terminal state may fail."""

    REGISTERED = "registered"
    SCANNED = "scanned"
    TRANSCRIBED = "transcribed"
    ANALYZED = "analyzed"
    FAILED = "failed"


# Allowed forward transitions (terminal states have no outgoing edges).
_ALLOWED: dict[MovieStatus, set[MovieStatus]] = {
    MovieStatus.REGISTERED: {MovieStatus.SCANNED, MovieStatus.FAILED},
    MovieStatus.SCANNED: {MovieStatus.TRANSCRIBED, MovieStatus.FAILED},
    MovieStatus.TRANSCRIBED: {MovieStatus.ANALYZED, MovieStatus.FAILED},
    MovieStatus.ANALYZED: {MovieStatus.FAILED},
    MovieStatus.FAILED: set(),
}


def _now() -> datetime:
    return datetime.now(UTC)


class Movie(BaseModel):
    """A source movie tracked through registration → scan → analysis."""

    model_config = ConfigDict(extra="forbid", validate_assignment=False)

    id: MovieId
    tenant_id: TenantId
    title: str
    source: str
    language: str
    genre: str | None = None
    studio: str | None = None
    release_year: int | None = None
    duration: float | None = None
    source_path: str
    subtitle_path: str | None = None
    meta: dict = Field(default_factory=dict)
    status: MovieStatus = MovieStatus.REGISTERED
    created_at: datetime = Field(default_factory=_now)
    updated_at: datetime = Field(default_factory=_now)

    _events: list[tuple[DomainEvent, EventMeta]] = PrivateAttr(default_factory=list)

    @field_validator("source_path")
    @classmethod
    def _source_path_non_empty(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("source_path must be non-empty")
        return value

    @field_validator("release_year")
    @classmethod
    def _release_year_in_range(cls, value: int | None) -> int | None:
        if value is None:
            return value
        upper = _now().year + 2
        if not (1888 <= value <= upper):
            raise ValueError(f"release_year must be in [1888, {upper}]")
        return value

    # --- construction -----------------------------------------------------

    @classmethod
    def register(
        cls,
        *,
        tenant_id: TenantId,
        title: str,
        source: str,
        language: str,
        source_path: str,
        genre: str | None = None,
        studio: str | None = None,
        release_year: int | None = None,
        subtitle_path: str | None = None,
        meta: dict | None = None,
    ) -> Movie:
        """Create a REGISTERED movie and record a ``movie.added`` event."""
        movie = cls(
            id=new_movie_id(),
            tenant_id=tenant_id,
            title=title,
            source=source,
            language=language,
            source_path=source_path,
            genre=genre,
            studio=studio,
            release_year=release_year,
            subtitle_path=subtitle_path,
            meta=meta or {},
            status=MovieStatus.REGISTERED,
        )
        movie._record(
            MovieAdded(
                movie_id=movie.id,
                source_path=source_path,
                source=source,
                language=language,
                title=title,
            )
        )
        return movie

    # --- mutators ---------------------------------------------------------

    def mark_scanned(self, duration: float, subtitle_path: str | None = None) -> None:
        """Transition REGISTERED → SCANNED, recording ``movie.scanned``."""
        if duration <= 0:
            raise InvariantViolation("duration must be > 0 on scan")
        self._transition(MovieStatus.SCANNED)
        self.duration = duration
        if subtitle_path is not None:
            self.subtitle_path = subtitle_path
        self.updated_at = _now()
        self._record(
            MovieScanned(
                movie_id=self.id,
                duration=duration,
                subtitle_path=self.subtitle_path,
            )
        )

    def mark_transcribed(
        self, *, bucket: str, key: str, language: str, segment_count: int
    ) -> None:
        """Transition SCANNED → TRANSCRIBED, recording ``transcript.generated``."""
        if not bucket or not key or not language:
            raise InvariantViolation("transcript ref/language must be non-empty")
        if segment_count < 0:
            raise InvariantViolation("segment_count must be >= 0")
        self._transition(MovieStatus.TRANSCRIBED)
        self.updated_at = _now()
        self._record(
            TranscriptGenerated(
                movie_id=self.id,
                bucket=bucket,
                key=key,
                language=language,
                segment_count=segment_count,
            )
        )

    def mark_analyzed(self, summary: dict) -> None:
        """Transition TRANSCRIBED → ANALYZED, recording ``movie.analyzed``."""
        for key in ("scene_count", "dominant_emotion", "candidate_spans"):
            if key not in summary:
                raise InvariantViolation(f"summary missing required key {key!r} for mark_analyzed")
        try:
            scene_count = int(summary["scene_count"])
            dominant_emotion = str(summary["dominant_emotion"])
            candidate_spans = [
                CandidateSpan.model_validate(s) for s in summary["candidate_spans"]
            ]
        except (TypeError, ValueError, ValidationError) as exc:
            raise InvariantViolation(
                f"summary has invalid field types for mark_analyzed: {exc}"
            ) from exc
        self._transition(MovieStatus.ANALYZED)
        self.updated_at = _now()
        self._record(
            MovieAnalyzed(
                movie_id=self.id,
                scene_count=scene_count,
                dominant_emotion=dominant_emotion,
                candidate_spans=candidate_spans,
                language=str(summary.get("language", self.language)),
            )
        )

    def mark_failed(self, reason: str) -> None:
        """Transition any non-terminal state → FAILED (no integration event)."""
        self._transition(MovieStatus.FAILED)
        self.meta = {**self.meta, "failure_reason": reason}
        self.updated_at = _now()

    # --- event buffer -----------------------------------------------------

    def pull_events(self) -> list[tuple[DomainEvent, EventMeta]]:
        """Return and clear buffered (event, meta) pairs."""
        drained = list(self._events)
        self._events.clear()
        return drained

    # --- internals --------------------------------------------------------

    def _transition(self, target: MovieStatus) -> None:
        if target not in _ALLOWED[self.status]:
            raise InvalidStateTransition(
                f"illegal movie transition {self.status.value} -> {target.value}"
            )
        self.status = target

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


class TranscriptRecord(BaseModel):
    """DB source-of-truth that a transcript object exists for a movie."""

    model_config = ConfigDict(extra="forbid")

    id: UUID
    tenant_id: TenantId
    movie_id: MovieId
    language: str
    segment_count: int
    bucket: str
    key: str
    created_at: datetime
