"""Unit tests for the Movie aggregate: invariants, transitions, events."""
from __future__ import annotations

import pytest
from pydantic import ValidationError

from vpipe.contexts.movies.domain import Movie, MovieStatus
from vpipe.core.errors import InvalidStateTransition, InvariantViolation
from vpipe.core.ids import new_tenant_id

_ANALYSIS = {
    "scene_count": 12,
    "dominant_emotion": "joy",
    "candidate_spans": [(10.0, 25.0), (60.0, 78.0)],
    "language": "en",
}

_TRANSCRIPT = {
    "bucket": "media",
    "key": "transcripts/bbb.json",
    "language": "en",
    "segment_count": 3,
}


@pytest.fixture(autouse=True)
def _reset_correlation():
    """Isolate the run correlation per test so threading assertions are deterministic."""
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def _register() -> Movie:
    return Movie.register(
        tenant_id=new_tenant_id(),
        title="Big Buck Bunny",
        source="local",
        language="en",
        source_path="/library/bbb.mp4",
    )


def test_register_records_movie_added() -> None:
    movie = _register()
    assert movie.status is MovieStatus.REGISTERED
    events = movie.pull_events()
    assert len(events) == 1
    event, meta = events[0]
    assert event.event_type == "movie.added"
    assert meta.event_type == "movie.added"
    assert event.source_path == "/library/bbb.mp4"
    assert event.movie_id == movie.id
    assert meta.tenant_id == movie.tenant_id
    assert meta.aggregate_id == movie.id
    # pull_events drains the buffer
    assert movie.pull_events() == []


def test_forward_only_scan_then_analyze() -> None:
    movie = _register()
    movie.mark_scanned(120.0)
    assert movie.status is MovieStatus.SCANNED
    assert movie.duration == 120.0
    movie.mark_transcribed(**_TRANSCRIPT)
    assert movie.status is MovieStatus.TRANSCRIBED
    movie.mark_analyzed(_ANALYSIS)
    assert movie.status is MovieStatus.ANALYZED
    types = [e.event_type for e, _ in movie.pull_events()]
    assert types == ["movie.added", "movie.scanned", "transcript.generated", "movie.analyzed"]


def test_events_share_one_correlation_id() -> None:
    # D3: make_meta threads one correlation across every event on the run.
    movie = _register()
    movie.mark_scanned(120.0)
    movie.mark_transcribed(**_TRANSCRIPT)
    movie.mark_analyzed(_ANALYSIS)
    correlations = {meta.correlation_id for _, meta in movie.pull_events()}
    assert len(correlations) == 1


def test_illegal_transition_analyzed_to_scanned_raises() -> None:
    movie = _register()
    movie.mark_scanned(120.0)
    movie.mark_transcribed(**_TRANSCRIPT)
    movie.mark_analyzed(_ANALYSIS)
    with pytest.raises(InvalidStateTransition):
        movie.mark_scanned(120.0)


def test_mark_scanned_zero_duration_raises() -> None:
    movie = _register()
    with pytest.raises(InvariantViolation):
        movie.mark_scanned(0)
    # still REGISTERED, no scan event recorded
    assert movie.status is MovieStatus.REGISTERED
    assert [e.event_type for e, _ in movie.pull_events()] == ["movie.added"]


def test_mark_analyzed_missing_fields_raises_and_does_not_transition() -> None:
    movie = _register()
    movie.mark_scanned(120.0)
    movie.pull_events()  # drain movie.added + movie.scanned
    with pytest.raises(InvariantViolation):
        movie.mark_analyzed({"scene_count": 1})
    # still SCANNED, no analyzed event recorded
    assert movie.status is MovieStatus.SCANNED
    assert "movie.analyzed" not in [e.event_type for e, _ in movie.pull_events()]


def test_release_year_1500_raises() -> None:
    with pytest.raises(ValidationError):
        Movie.register(
            tenant_id=new_tenant_id(),
            title="Ancient",
            source="local",
            language="en",
            source_path="/library/old.mp4",
            release_year=1500,
        )


def test_mark_transcribed_transitions_and_records_event() -> None:
    m = Movie.register(
        tenant_id=new_tenant_id(), title="t", source="local_fs",
        language="en", source_path="movies/x.mp4",
    )
    m.mark_scanned(90.0)
    m.pull_events()  # drain add/scan
    m.mark_transcribed(bucket="media", key="transcripts/x.json", language="en", segment_count=2)
    assert m.status is MovieStatus.TRANSCRIBED
    events = m.pull_events()
    assert len(events) == 1
    ev, _meta = events[0]
    assert ev.event_type == "transcript.generated"
    assert ev.movie_id == m.id and ev.segment_count == 2 and ev.key == "transcripts/x.json"


def test_mark_transcribed_requires_scanned_first() -> None:
    m = Movie.register(
        tenant_id=new_tenant_id(), title="t", source="local_fs",
        language="en", source_path="movies/y.mp4",
    )
    # still REGISTERED -> illegal
    with pytest.raises(InvalidStateTransition):
        m.mark_transcribed(bucket="media", key="k", language="en", segment_count=1)


def test_mark_transcribed_rejects_bad_input_without_transitioning() -> None:
    m = Movie.register(
        tenant_id=new_tenant_id(), title="t", source="local_fs",
        language="en", source_path="movies/z.mp4",
    )
    m.mark_scanned(90.0)
    with pytest.raises(InvariantViolation):
        m.mark_transcribed(bucket="", key="k", language="en", segment_count=1)
    assert m.status is MovieStatus.SCANNED  # unchanged
