"""Table-driven tests for the deterministic candidate validation pipeline."""
from __future__ import annotations

import math
import random

import pytest

from vpipe.contexts.movies.analysis import (
    ClipCandidate,
    ClipRules,
    ClipSelection,
    build_discovery_prompt,
    estimate_tokens,
    guard_prompt_size,
    validate_candidates,
)
from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.stt import TranscriptSegment

_RULES = ClipRules()   # 15/60/8
_SEGS = [
    TranscriptSegment(start=0.0, end=10.0, text="alpha"),
    TranscriptSegment(start=10.0, end=20.0, text="bravo"),
    TranscriptSegment(start=20.0, end=30.0, text="charlie"),
]


def _cand(start: float, end: float, score: float = 0.5, emotion: str = "joy") -> ClipCandidate:
    return ClipCandidate(start=start, end=end, viral_score=score, emotion=emotion, reason="r")


def _sel(*cands: ClipCandidate) -> ClipSelection:
    return ClipSelection(dominant_emotion="joy", candidates=list(cands))


def _run(sel: ClipSelection, duration: float = 100.0, rules: ClipRules = _RULES):
    return validate_candidates(sel, segments=_SEGS, movie_duration=duration, rules=rules)


def test_in_bounds_passthrough_with_derived_excerpt() -> None:
    [span] = _run(_sel(_cand(0.0, 16.0, 0.9)))
    assert (span.start, span.end, span.viral_score) == (0.0, 16.0, 0.9)
    assert span.excerpt == "alpha bravo"      # [0,16) overlaps segs 1+2, not 3


def test_clamps_then_drops_and_trims() -> None:
    assert _run(_sel(_cand(-5.0, 20.0)))[0].start == 0.0             # start clamped
    # 10s after end-clamp -> too short -> drop
    assert _run(_sel(_cand(90.0, 130.0)), duration=100.0) == []
    long = _run(_sel(_cand(0.0, 90.0)))[0]
    assert long.end == 60.0                                    # trimmed to start+max, hook kept
    assert _run(_sel(_cand(50.0, 40.0))) == []                 # inverted -> drop
    assert _run(_sel(_cand(0.0, 10.0))) == []                  # too short -> DROP, never padded
    nan_cand = ClipCandidate(start=math.nan, end=20.0, viral_score=0.5, emotion="joy", reason="r")
    assert _run(_sel(nan_cand)) == []


def test_score_clamped_both_directions() -> None:
    assert _run(_sel(_cand(0.0, 20.0, 1.7)))[0].viral_score == 1.0
    assert _run(_sel(_cand(0.0, 20.0, -0.2)))[0].viral_score == 0.0


def test_overlap_keeps_higher_score_and_duplicates_collapse() -> None:
    spans = _run(_sel(_cand(0.0, 20.0, 0.5), _cand(10.0, 30.0, 0.9), _cand(10.0, 30.0, 0.9)))
    assert [(s.start, s.end) for s in spans] == [(10.0, 30.0)]


def test_adjacent_half_open_spans_do_not_overlap() -> None:
    spans = _run(_sel(_cand(0.0, 20.0, 0.5), _cand(20.0, 40.0, 0.9)))
    assert len(spans) == 2 and spans[0].start == 0.0                 # returned sorted by start


def test_cap_by_score_not_input_order() -> None:
    cands = [_cand(i * 20.0, i * 20.0 + 16.0, score=i / 10) for i in range(10)]  # scores 0.0..0.9
    spans = _run(_sel(*cands), duration=400.0)
    assert len(spans) == _RULES.max_clips
    assert min(s.viral_score for s in spans) == pytest.approx(0.2)   # lowest two dropped


def test_shuffled_input_is_deterministic() -> None:
    cands = [_cand(i * 20.0, i * 20.0 + 16.0, score=(i % 5) / 5) for i in range(10)]
    a = _run(_sel(*cands), duration=400.0)
    shuffled = list(cands)
    random.Random(7).shuffle(shuffled)
    b = _run(_sel(*shuffled), duration=400.0)
    assert a == b


def test_empty_selection_returns_empty() -> None:
    assert _run(_sel()) == []


def test_prompt_renders_segments_and_rules() -> None:
    msgs = build_discovery_prompt(
        title="T", language="en", duration=30.0, segments=_SEGS, rules=_RULES,
    )
    assert msgs[0].role == "system" and "15" in msgs[0].content and "60" in msgs[0].content
    # segments are fed as coalesced >=15s blocks (real timestamps, text joined)
    assert "[0.0-20.0] alpha bravo" in msgs[1].content
    assert "[20.0-30.0] charlie" in msgs[1].content


def test_estimate_tokens_is_chars_over_four() -> None:
    msgs = [LlmMessage(role="system", content="a" * 8), LlmMessage(role="user", content="b" * 9)]
    assert estimate_tokens(msgs) == (8 + 9) // 4


def test_guard_prompt_size() -> None:
    prompt = build_discovery_prompt(
        title="T", language="en", duration=30.0, segments=_SEGS, rules=_RULES,
    )
    msgs = [prompt[1]]
    guard_prompt_size(msgs, max_input_tokens=10_000)   # fine
    with pytest.raises(InvariantViolation):
        guard_prompt_size(msgs, max_input_tokens=1)


def test_validate_candidates_never_exceeds_duration_after_rounding() -> None:
    """Regression (first real run): clamp-then-round pushed end ABOVE duration.

    movie_duration=582.366621; a candidate ending at/after the movie end gets
    clamped to duration, then round(., 3) lifts it to 582.367 — 0.4ms past the
    end — and the clips-side guard (s.end > movie.duration) kills the task.
    The post-condition is: every returned span satisfies end <= duration.
    """
    duration = 582.366621
    selection = ClipSelection(
        dominant_emotion="surprise",
        candidates=[
            ClipCandidate(
                start=560.0, end=600.0, viral_score=0.9, emotion="surprise", reason="t"
            ),
        ]
    )
    result = validate_candidates(
        selection, movie_duration=duration, rules=ClipRules(), segments=[]
    )
    assert result, "span should survive validation"
    for span in result:
        assert span.end <= duration, f"span end {span.end} exceeds duration {duration}"


def test_prompt_pins_min_duration_as_hard_rule() -> None:
    """Real-run regression: without reasoning, models return 5-9s spans unless
    the min duration is framed as a hard, self-verified rule with a mini-story
    framing — every candidate then died at validate_candidates (never-pad)."""
    from vpipe.core.ports.stt import TranscriptSegment

    messages = build_discovery_prompt(
        title="t", language="en", duration=600.0,
        segments=[TranscriptSegment(start=0.0, end=2.0, text="x")], rules=ClipRules(),
    )
    system = messages[0].content
    assert "HARD RULES" in system
    assert "INVALID and will be discarded" in system
    assert "MINI-STORY" in system
    assert "ONE block or 2-3 CONSECUTIVE blocks" in system


def test_coalesce_segments_blocks_meet_minimum() -> None:
    """Real-run fix: raw 2-6s whisper segments made every model anchor spans to
    single short lines; blocks >= min_clip_s make 'point at a line' valid."""
    from vpipe.contexts.movies.analysis import coalesce_segments
    from vpipe.core.ports.stt import TranscriptSegment

    segs = [
        TranscriptSegment(start=float(i * 4), end=float(i * 4 + 4), text=f"s{i}")
        for i in range(10)  # 10 x 4s = 40s total
    ]
    blocks = coalesce_segments(segs, min_block_s=15.0)
    # all blocks except possibly the last are >= 15s; boundaries are real
    assert all(b.end - b.start >= 15.0 for b in blocks[:-1])
    assert blocks[0].start == 0.0 and blocks[-1].end == 40.0
    # text is concatenated in order, nothing lost
    assert " ".join(b.text for b in blocks) == " ".join(s.text for s in segs)
    # contiguous coverage: each block starts where the previous ended
    for prev, nxt in zip(blocks, blocks[1:], strict=False):
        assert nxt.start == prev.end


def test_prompt_feeds_coalesced_blocks_not_raw_segments() -> None:
    from vpipe.core.ports.stt import TranscriptSegment

    segs = [
        TranscriptSegment(start=float(i * 4), end=float(i * 4 + 4), text=f"s{i}")
        for i in range(10)
    ]
    messages = build_discovery_prompt(
        title="t", language="en", duration=40.0, segments=segs, rules=ClipRules(),
    )
    user = messages[1].content
    # raw 4s lines must NOT appear; 16s blocks must
    assert "[0.0-4.0]" not in user
    assert "[0.0-16.0]" in user
