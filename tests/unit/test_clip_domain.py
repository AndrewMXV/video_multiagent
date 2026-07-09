"""Unit tests for the clips domain: TimeRange + Clip invariants and discovery."""
from __future__ import annotations

from datetime import UTC, datetime

import pytest

from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange
from vpipe.core.errors import InvalidStateTransition, InvariantViolation
from vpipe.core.ids import new_clip_id, new_movie_id, new_tenant_id


def _discovered_clip() -> Clip:
    """Build a DISCOVERED clip for mutator tests."""
    return Clip.discover(new_tenant_id(), new_movie_id(), TimeRange(10.0, 25.0))


@pytest.fixture(autouse=True)
def _reset_correlation():
    """Isolate the run correlation per test so threading assertions are deterministic."""
    from vpipe.core import context as ctx

    token = ctx._correlation.set(None)
    try:
        yield
    finally:
        ctx._correlation.reset(token)


def test_timerange_rejects_zero_length() -> None:
    with pytest.raises(InvariantViolation):
        TimeRange(5.0, 5.0)


def test_timerange_rejects_reversed() -> None:
    with pytest.raises(InvariantViolation):
        TimeRange(9.0, 3.0)


def test_timerange_rejects_negative_start() -> None:
    with pytest.raises(InvariantViolation):
        TimeRange(-1.0, 3.0)


def test_timerange_duration_is_span() -> None:
    assert TimeRange(10.0, 25.0).duration == 15.0


def test_clip_duration_must_match_span() -> None:
    now = datetime.now(UTC)
    with pytest.raises(InvariantViolation):
        Clip(
            id=new_clip_id(),
            tenant_id=new_tenant_id(),
            movie_id=new_movie_id(),
            start_time=0.0,
            end_time=10.0,
            duration=5.0,
            created_at=now,
            updated_at=now,
        )


def test_clip_viral_score_out_of_range() -> None:
    with pytest.raises(InvariantViolation):
        Clip.discover(new_tenant_id(), new_movie_id(), TimeRange(0.0, 10.0), viral_score=1.5)


def test_discover_records_event_and_sets_fields() -> None:
    tenant = new_tenant_id()
    movie = new_movie_id()
    clip = Clip.discover(tenant, movie, TimeRange(10.0, 25.0), viral_score=0.8, emotion="joy")

    assert clip.status is ClipStatus.DISCOVERED
    assert clip.duration == 15.0
    assert clip.viral_score == 0.8

    events = clip.pull_events()
    assert len(events) == 1
    event, meta = events[0]
    assert event.event_type == "clip.discovered"
    assert event.clip_id == clip.id
    assert event.movie_id == movie
    assert event.start_time == 10.0 and event.end_time == 25.0
    assert meta.tenant_id == tenant
    assert meta.aggregate_id == clip.id
    # events drained exactly once
    assert clip.pull_events() == []


def test_discover_with_transcript_sets_field_and_event() -> None:
    tenant = new_tenant_id()
    movie = new_movie_id()
    clip = Clip.discover(
        tenant, movie, TimeRange(1.0, 20.0),
        viral_score=0.5, emotion="joy", transcript="what was said",
    )
    assert clip.transcript == "what was said"
    [(ev, _meta)] = clip.pull_events()
    assert ev.transcript == "what was said"   # event built AT construction, not stale


def test_mark_rendered_transitions_and_records_event() -> None:
    clip = _discovered_clip()          # file's existing helper -> status DISCOVERED
    clip.pull_events()                 # drain discovery event
    clip.mark_rendered(bucket="media", key=f"renders/{clip.id}.mp4")
    assert clip.status is ClipStatus.RENDERED
    assert clip.render_bucket == "media" and clip.render_key == f"renders/{clip.id}.mp4"
    ((ev, meta),) = clip.pull_events()
    assert ev.event_type == "clip.rendered"
    assert ev.movie_id == clip.movie_id and ev.clip_id == clip.id and ev.key.endswith(".mp4")


def test_mark_rendered_requires_discovered() -> None:
    clip = _discovered_clip()
    clip.mark_rendered(bucket="media", key="renders/x.mp4")
    with pytest.raises(InvalidStateTransition):
        clip.mark_rendered(bucket="media", key="renders/x.mp4")   # already RENDERED


def test_mark_rendered_rejects_empty_ref_without_transitioning() -> None:
    clip = _discovered_clip()
    with pytest.raises(InvariantViolation):
        clip.mark_rendered(bucket="", key="renders/x.mp4")
    assert clip.status is ClipStatus.DISCOVERED and clip.render_key is None


def _rendered_clip() -> Clip:
    """Build a RENDERED clip for mark_subtitled tests."""
    clip = _discovered_clip()
    clip.pull_events()
    clip.mark_rendered(bucket="media", key=f"renders/{clip.id}.mp4")
    clip.pull_events()
    return clip


def test_mark_subtitled_transitions_and_records_event() -> None:
    clip = _rendered_clip()             # RENDERED, events drained
    clip.mark_subtitled(bucket="media", key=f"subtitled/{clip.id}.mp4")
    assert clip.status is ClipStatus.SUBTITLED
    assert (
        clip.subtitled_bucket == "media"
        and clip.subtitled_key == f"subtitled/{clip.id}.mp4"
    )
    ((ev, meta),) = clip.pull_events()
    assert ev.event_type == "clip.subtitled"
    assert ev.movie_id == clip.movie_id and ev.clip_id == clip.id and ev.key.endswith(".mp4")


def test_mark_subtitled_requires_rendered() -> None:
    discovered = _discovered_clip()
    with pytest.raises(InvalidStateTransition):
        discovered.mark_subtitled(bucket="media", key="subtitled/x.mp4")

    clip = _rendered_clip()
    clip.mark_subtitled(bucket="media", key="subtitled/x.mp4")
    with pytest.raises(InvalidStateTransition):
        clip.mark_subtitled(bucket="media", key="subtitled/x.mp4")   # already SUBTITLED


def test_mark_subtitled_rejects_empty_ref_without_transitioning() -> None:
    clip = _rendered_clip()
    with pytest.raises(InvariantViolation):
        clip.mark_subtitled(bucket="", key="subtitled/x.mp4")
    assert clip.status is ClipStatus.RENDERED and clip.subtitled_key is None
    assert clip.pull_events() == []


def test_discovered_clips_share_one_correlation_id() -> None:
    # D3: make_meta threads one correlation across every clip discovered on the run.
    tenant = new_tenant_id()
    movie = new_movie_id()
    first = Clip.discover(tenant, movie, TimeRange(10.0, 25.0))
    second = Clip.discover(tenant, movie, TimeRange(60.0, 78.0))
    m1 = first.pull_events()[0][1]
    m2 = second.pull_events()[0][1]
    assert m1.correlation_id == m2.correlation_id


def _subtitled_clip() -> Clip:
    """Build a SUBTITLED clip for mark_branded tests."""
    clip = _rendered_clip()
    clip.mark_subtitled(bucket="media", key=f"subtitled/{clip.id}.mp4")
    clip.pull_events()
    return clip


def test_mark_branded_transitions_and_records_event() -> None:
    clip = _subtitled_clip()  # SUBTITLED, events drained
    clip.mark_branded(bucket="media", key=f"renders/{clip.id}.branded.mp4")
    assert clip.status is ClipStatus.BRANDED
    assert (
        clip.branded_bucket == "media"
        and clip.branded_key == f"renders/{clip.id}.branded.mp4"
    )
    ((ev, meta),) = clip.pull_events()
    assert ev.event_type == "clip.branded"
    assert ev.movie_id == clip.movie_id and ev.clip_id == clip.id and ev.key.endswith(".mp4")


def test_mark_branded_requires_subtitled() -> None:
    rendered = _rendered_clip()
    with pytest.raises(InvalidStateTransition):
        rendered.mark_branded(bucket="media", key="renders/x.branded.mp4")

    clip = _subtitled_clip()
    clip.mark_branded(bucket="media", key="renders/x.branded.mp4")
    with pytest.raises(InvalidStateTransition):
        clip.mark_branded(bucket="media", key="renders/x.branded.mp4")  # already BRANDED


def test_mark_branded_rejects_empty_ref_without_transitioning() -> None:
    clip = _subtitled_clip()
    with pytest.raises(InvariantViolation):
        clip.mark_branded(bucket="", key="renders/x.branded.mp4")
    assert clip.status is ClipStatus.SUBTITLED and clip.branded_key is None
    assert clip.pull_events() == []


def _branded_clip_for_ready():
    clip = _discovered_clip()
    clip.mark_rendered(bucket="media", key="renders/m-1/x.mp4")
    clip.mark_subtitled(bucket="media", key="renders/m-1/x.sub.mp4")
    clip.mark_branded(bucket="media", key="renders/m-1/x.branded.mp4")
    clip.pull_events()
    return clip


def test_mark_ready_transitions_and_records_event() -> None:
    clip = _branded_clip_for_ready()
    clip.mark_ready(
        title="T", description="D", hashtags=["#a"],
        thumb_bucket="media", thumb_key="renders/m-1/x.thumb.jpg",
    )
    assert clip.status is ClipStatus.READY
    assert clip.seo_title == "T" and clip.seo_description == "D"
    assert clip.hashtags == ["#a"]
    assert clip.thumb_key == "renders/m-1/x.thumb.jpg"
    ((ev, _meta),) = clip.pull_events()
    assert ev.event_type == "clip.ready"
    assert ev.movie_id == clip.movie_id and ev.key.endswith(".thumb.jpg")


def test_mark_ready_requires_branded() -> None:
    clip = _discovered_clip()
    with pytest.raises(InvalidStateTransition):
        clip.mark_ready(title="T", description="D", hashtags=["#a"],
                        thumb_bucket="media", thumb_key="k.jpg")
    ready = _branded_clip_for_ready()
    ready.mark_ready(title="T", description="D", hashtags=["#a"],
                     thumb_bucket="media", thumb_key="k.jpg")
    with pytest.raises(InvalidStateTransition):
        ready.mark_ready(title="T", description="D", hashtags=["#a"],
                         thumb_bucket="media", thumb_key="k.jpg")


def test_mark_ready_guard_first_rejects_empty_title_and_thumb() -> None:
    clip = _branded_clip_for_ready()
    with pytest.raises(InvariantViolation):
        clip.mark_ready(title="  ", description="D", hashtags=["#a"],
                        thumb_bucket="media", thumb_key="k.jpg")
    with pytest.raises(InvariantViolation):
        clip.mark_ready(title="T", description="D", hashtags=["#a"],
                        thumb_bucket="", thumb_key="k.jpg")
    assert clip.status is ClipStatus.BRANDED and clip.seo_title is None


def _ready_clip():
    clip = _branded_clip_for_ready()
    clip.mark_ready(title="T", description="D", hashtags=["#a"],
                    thumb_bucket="media", thumb_key="renders/m-1/x.thumb.jpg")
    clip.pull_events()
    return clip


def test_mark_approved_transitions_and_records_checked() -> None:
    clip = _ready_clip()
    clip.mark_approved()
    assert clip.status is ClipStatus.APPROVED
    assert clip.qa_reasons == []
    ((ev, _m),) = clip.pull_events()
    assert ev.event_type == "clip.checked" and ev.approved is True
    assert ev.movie_id == clip.movie_id


def test_mark_rejected_records_reasons_and_checked() -> None:
    clip = _ready_clip()
    clip.mark_rejected(reasons=["audio_silence: mean -72.0dB"])
    assert clip.status is ClipStatus.REJECTED
    assert clip.qa_reasons == ["audio_silence: mean -72.0dB"]
    ((ev, _m),) = clip.pull_events()
    assert ev.event_type == "clip.checked" and ev.approved is False


def test_qa_verdicts_are_guard_first() -> None:
    branded = _branded_clip_for_ready()
    with pytest.raises(InvalidStateTransition):
        branded.mark_approved()          # not READY yet
    ready = _ready_clip()
    with pytest.raises(InvariantViolation):
        ready.mark_rejected(reasons=[])  # rejection REQUIRES reasons
    assert ready.status is ClipStatus.READY
    ready.mark_approved()
    with pytest.raises(InvalidStateTransition):
        ready.mark_rejected(reasons=["x"])  # terminal already


def _approved_clip():
    clip = _ready_clip()
    clip.mark_approved()
    clip.pull_events()
    return clip


def test_mark_published_transitions_and_records_event() -> None:
    clip = _approved_clip()
    clip.mark_published(platform="youtube", video_id="abc123def45", url="https://youtu.be/abc123def45")
    assert clip.status is ClipStatus.PUBLISHED
    assert clip.published_video_id == "abc123def45"
    ((ev, _m),) = clip.pull_events()
    assert ev.event_type == "clip.published"
    assert ev.movie_id == clip.movie_id and ev.platform == "youtube"


def test_mark_published_guard_first() -> None:
    ready = _ready_clip()
    with pytest.raises(InvalidStateTransition):
        ready.mark_published(platform="youtube", video_id="x", url="u")  # not APPROVED
    approved = _approved_clip()
    with pytest.raises(InvariantViolation):
        approved.mark_published(platform="youtube", video_id="", url="u")
    assert approved.status is ClipStatus.APPROVED and approved.published_video_id is None
