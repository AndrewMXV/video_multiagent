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

_RULES = ClipRules()   # 25/60/8
# Punctuated like real whisper output (95% of real segments end a sentence):
# sentence-final ends are what block boundaries and trim-snapping anchor to.
_WORDS = ("alpha", "bravo", "charlie", "delta", "echo",
          "foxtrot", "golf", "hotel", "india", "juliet")
_SEGS = [
    TranscriptSegment(start=i * 10.0, end=(i + 1) * 10.0, text=f"{w}.")
    for i, w in enumerate(_WORDS)
]


def _cand(start: float, end: float, score: float = 0.5, emotion: str = "joy") -> ClipCandidate:
    return ClipCandidate(start=start, end=end, viral_score=score, emotion=emotion, reason="r")


def _sel(*cands: ClipCandidate, sponsor_spans=()) -> ClipSelection:
    return ClipSelection(
        sponsor_spans=list(sponsor_spans), dominant_emotion="joy", candidates=list(cands)
    )


def _run(sel: ClipSelection, duration: float = 100.0, rules: ClipRules = _RULES):
    return validate_candidates(sel, segments=_SEGS, movie_duration=duration, rules=rules)


def test_in_bounds_passthrough_with_derived_excerpt() -> None:
    [span] = _run(_sel(_cand(0.0, 26.0, 0.9)))
    assert (span.start, span.end, span.viral_score) == (0.0, 26.0, 0.9)
    assert span.excerpt == "alpha. bravo. charlie."  # [0,26) overlaps segs 1-3, not 4


def test_clamps_then_drops_and_trims() -> None:
    assert _run(_sel(_cand(-5.0, 25.0)))[0].start == 0.0             # start clamped
    # 10s after end-clamp -> too short -> drop
    assert _run(_sel(_cand(90.0, 130.0)), duration=100.0) == []
    long = _run(_sel(_cand(0.0, 90.0)))[0]
    assert long.end == 60.0             # trimmed to start+max, which IS a sentence end here
    assert _run(_sel(_cand(50.0, 40.0))) == []                 # inverted -> drop
    assert _run(_sel(_cand(0.0, 20.0))) == []                  # too short -> DROP, never padded
    nan_cand = ClipCandidate(start=math.nan, end=30.0, viral_score=0.5, emotion="joy", reason="r")
    assert _run(_sel(nan_cand)) == []


def test_trim_snaps_down_to_a_sentence_end() -> None:
    """User-visible regression (published clips): the model proposed ~61-62s
    spans and the hard start+max trim cut them MID-SENTENCE at exactly 60.0s
    ('...but there's little things that are|'). An over-long span must end at
    the last sentence-final segment end within the limit, never mid-phrase."""
    # limit = 5 + 60 = 65 lands mid-segment [60,70); last sentence end <= 65 is 60.0
    [span] = _run(_sel(_cand(5.0, 90.0, 0.9)))
    assert span.end == 60.0


def test_trim_falls_back_to_any_segment_end_without_punctuation() -> None:
    segs = [TranscriptSegment(start=i * 10.0, end=(i + 1) * 10.0, text=f"w{i}")
            for i in range(10)]  # no sentence-final punctuation anywhere
    [span] = validate_candidates(
        _sel(_cand(5.0, 90.0, 0.9)), segments=segs, movie_duration=100.0, rules=_RULES,
    )
    assert span.end == 60.0                            # last segment end <= 65


def test_trim_hard_cuts_when_no_segments_cover_the_span() -> None:
    [span] = validate_candidates(
        _sel(_cand(5.0, 90.0, 0.9)), segments=[], movie_duration=100.0, rules=_RULES,
    )
    assert span.end == 65.0                            # old behavior preserved


def test_coalesce_waits_for_a_sentence_end_past_the_minimum() -> None:
    from vpipe.contexts.movies.analysis import coalesce_segments

    segs = [
        TranscriptSegment(start=0.0, end=4.0, text="he opens the"),
        TranscriptSegment(start=4.0, end=8.0, text="door and sees"),
        TranscriptSegment(start=8.0, end=12.0, text="the whole crowd"),   # >= min, no "."
        TranscriptSegment(start=12.0, end=16.0, text="waiting inside."),  # sentence ends HERE
        TranscriptSegment(start=16.0, end=30.0, text="Next story."),
    ]
    blocks = coalesce_segments(segs, min_block_s=12.0)
    assert (blocks[0].start, blocks[0].end) == (0.0, 16.0)   # closed at the ".", not at 12s


def test_contiguous_too_short_candidates_merge_into_one_span() -> None:
    """Live-probe finding: the no-think model nondeterministically returns a
    WALLPAPER of single 12-16s blocks — every one below min_clip_s, so whole
    discoveries died with 0 valid spans. Contiguous too-short candidates are
    the model selecting one story in pieces: merge each chain (this is NOT
    padding — every second was model-selected)."""
    spans = _run(_sel(
        _cand(0.0, 13.0, 0.6), _cand(13.0, 26.0, 0.9), _cand(26.0, 39.0, 0.7),
        _cand(60.0, 73.0, 0.8),                      # isolated chain, still too short
    ))
    assert [(s.start, s.end) for s in spans] == [(0.0, 39.0)]
    assert spans[0].viral_score == 0.9               # chain takes its best member's score


def test_merged_chain_still_respects_max_via_sentence_trim() -> None:
    cands = [_cand(i * 13.0, (i + 1) * 13.0, 0.5 + i / 100) for i in range(7)]  # 0..91s
    [span] = _run(_sel(*cands))
    assert span.start == 0.0
    assert span.end == 60.0                          # sentence-final end within start+60


def test_valid_candidates_are_never_absorbed_by_the_rescue() -> None:
    spans = _run(_sel(_cand(0.0, 30.0, 0.9), _cand(30.0, 43.0, 0.5)))
    # the 13s tail is NOT merged into the valid neighbor and NOT kept alone
    assert [(s.start, s.end) for s in spans] == [(0.0, 30.0)]


def test_coalesce_caps_a_block_when_punctuation_never_comes() -> None:
    from vpipe.contexts.movies.analysis import coalesce_segments

    segs = [TranscriptSegment(start=i * 4.0, end=(i + 1) * 4.0, text=f"w{i}")
            for i in range(10)]  # 40s, zero punctuation
    blocks = coalesce_segments(segs, min_block_s=12.0)
    # closes at the 2x cap instead of swallowing the whole transcript
    assert blocks[0].end - blocks[0].start <= 24.0
    assert blocks[-1].end == 40.0


def test_score_clamped_both_directions() -> None:
    assert _run(_sel(_cand(0.0, 30.0, 1.7)))[0].viral_score == 1.0
    assert _run(_sel(_cand(0.0, 30.0, -0.2)))[0].viral_score == 0.0


def test_overlap_keeps_higher_score_and_duplicates_collapse() -> None:
    spans = _run(_sel(_cand(0.0, 30.0, 0.5), _cand(15.0, 45.0, 0.9), _cand(15.0, 45.0, 0.9)))
    assert [(s.start, s.end) for s in spans] == [(15.0, 45.0)]


def test_adjacent_half_open_spans_do_not_overlap() -> None:
    spans = _run(_sel(_cand(0.0, 25.0, 0.5), _cand(25.0, 50.0, 0.9)))
    assert len(spans) == 2 and spans[0].start == 0.0                 # returned sorted by start


def test_cap_by_score_not_input_order() -> None:
    cands = [_cand(i * 30.0, i * 30.0 + 26.0, score=i / 10) for i in range(10)]  # scores 0.0..0.9
    spans = _run(_sel(*cands), duration=400.0)
    assert len(spans) == _RULES.max_clips
    assert min(s.viral_score for s in spans) == pytest.approx(0.2)   # lowest two dropped


def test_shuffled_input_is_deterministic() -> None:
    cands = [_cand(i * 30.0, i * 30.0 + 26.0, score=(i % 5) / 5) for i in range(10)]
    a = _run(_sel(*cands), duration=400.0)
    shuffled = list(cands)
    random.Random(7).shuffle(shuffled)
    b = _run(_sel(*shuffled), duration=400.0)
    assert a == b


def test_empty_selection_returns_empty() -> None:
    assert _run(_sel()) == []


def test_prompt_renders_segments_and_rules() -> None:
    msgs = build_discovery_prompt(
        title="T", language="en", duration=100.0, segments=_SEGS, rules=_RULES,
    )
    assert msgs[0].role == "system" and "25" in msgs[0].content and "60" in msgs[0].content
    # segments are fed as coalesced >=12s sentence-aligned blocks
    assert "[0.0-20.0] alpha. bravo." in msgs[1].content
    assert "[20.0-40.0] charlie. delta." in msgs[1].content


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
        sponsor_spans=[],
        dominant_emotion="surprise",
        candidates=[
            ClipCandidate(
                start=540.0, end=600.0, viral_score=0.9, emotion="surprise", reason="t"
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
    assert "ONE complete story" in system
    assert "2-4 CONSECUTIVE blocks" in system
    # story-shaped boundaries, not whisper-phrase boundaries
    assert "never mid-thought" in system and "payoff" in system
    assert "mid-sentence" in system


def test_prompt_excludes_sponsor_ad_content() -> None:
    """User-visible regression: the Shopify sponsor read of the source video
    sailed through discovery (one clip even got titled '(Shopify Ad)'). The
    system prompt must declare sponsor/ad blocks INVALID candidates."""
    messages = build_discovery_prompt(
        title="t", language="en", duration=600.0,
        segments=[TranscriptSegment(start=0.0, end=2.0, text="x")], rules=ClipRules(),
    )
    system = messages[0].content
    assert "NEVER select sponsor or ad content" in system
    assert "'sponsored by'" in system
    assert "promo codes" in system
    assert "FIRST fill sponsor_spans" in system


def test_sponsor_spans_lead_the_schema() -> None:
    """SPONSOR-FIRST order is load-bearing (same trick as moderation's
    REASONS-FIRST): the model must detect ads BEFORE selecting candidates."""
    assert next(iter(ClipSelection.model_json_schema()["properties"])) == "sponsor_spans"


def test_declared_sponsor_spans_drop_overlapping_candidates() -> None:
    """Probe-proven: the prompt-only ad ban was ignored (2/8 spans overlapped
    the real Shopify read in both runs) — exclusion must be deterministic."""
    from vpipe.contexts.movies.analysis import SponsorSpan

    ad = SponsorSpan(start=20.0, end=40.0, reason="shopify read")
    spans = _run(_sel(
        _cand(0.0, 30.0, 0.9),     # overlaps [20,40) -> dropped despite top score
        _cand(40.0, 70.0, 0.8),    # clear of the ad -> kept
        sponsor_spans=[ad],
    ))
    assert [(s.start, s.end) for s in spans] == [(40.0, 70.0)]


def test_malformed_sponsor_spans_are_ignored() -> None:
    from vpipe.contexts.movies.analysis import SponsorSpan

    bad = [
        SponsorSpan(start=math.nan, end=40.0, reason="nan"),
        SponsorSpan(start=50.0, end=50.0, reason="empty"),
        SponsorSpan(start=70.0, end=65.0, reason="inverted"),
    ]
    spans = _run(_sel(_cand(0.0, 30.0, 0.9), sponsor_spans=bad))
    assert [(s.start, s.end) for s in spans] == [(0.0, 30.0)]


def _seg(start: float, end: float, text: str) -> TranscriptSegment:
    return TranscriptSegment(start=start, end=end, text=text)


def test_detect_sponsor_spans_expands_domain_anchor_to_brand_mentions() -> None:
    """Mirrors the real Shopify read: the brand is introduced ~35s before the
    spoken '.com' CTA — the detected span must cover the WHOLE read."""
    from vpipe.contexts.movies.analysis import detect_sponsor_spans

    segments = [
        _seg(0.0, 10.0, "the prank begins here"),
        _seg(516.0, 520.0, "What Speed forgot to mention is how I use Shopify to sell."),
        _seg(520.0, 524.0, "Shopify powers my business."),
        _seg(542.0, 544.0, "And that's where Shopify comes in clutch."),
        _seg(551.0, 554.0, "Go to Shopify.com slash mystery to turn that dream."),
        _seg(560.0, 570.0, "back to the story now"),
    ]
    assert detect_sponsor_spans(segments) == [(516.0, 554.0)]


def test_detect_sponsor_spans_anchors_without_domain_and_merges() -> None:
    from vpipe.contexts.movies.analysis import detect_sponsor_spans

    segments = [
        _seg(0.0, 5.0, "today's video is sponsored by our friends"),
        _seg(5.0, 9.0, "use code VIRAL for 20% off"),
        _seg(100.0, 105.0, "the story continues"),
    ]
    assert detect_sponsor_spans(segments) == [(0.0, 9.0)]  # adjacent anchors merged


def test_detect_sponsor_spans_clean_transcript_finds_nothing() -> None:
    from vpipe.contexts.movies.analysis import detect_sponsor_spans

    segments = [
        _seg(0.0, 5.0, "we built a fake studio"),
        _seg(5.0, 9.0, "everyone believed the stream was live"),
    ]
    assert detect_sponsor_spans(segments) == []


def test_detected_ad_spans_drop_candidates_and_reach_the_prompt() -> None:
    from vpipe.contexts.movies.analysis import detect_sponsor_spans

    segments = [
        _seg(0.0, 30.0, "story part one and two"),
        _seg(30.0, 45.0, "go to Brand.com slash deal for 50% off"),
        _seg(45.0, 90.0, "story part three"),
    ]
    assert detect_sponsor_spans(segments) == [(30.0, 45.0)]
    # validator drops the overlapping candidate even though the model
    # declared NO sponsor spans (empirically its usual behavior)
    spans = validate_candidates(
        _sel(_cand(20.0, 50.0, 0.9), _cand(45.0, 80.0, 0.5)),
        segments=segments, movie_duration=90.0, rules=_RULES,
    )
    assert [(s.start, s.end) for s in spans] == [(45.0, 80.0)]
    # and the prompt warns the model upfront
    msgs = build_discovery_prompt(
        title="t", language="en", duration=90.0, segments=segments, rules=_RULES,
    )
    assert "Known ad spans" in msgs[1].content and "[30.0-45.0]" in msgs[1].content


def test_block_size_decoupled_from_min_clip() -> None:
    """Blocks must be ~HALF the minimum span: when block == min_clip_s every
    single block was a valid span and the model lazily took one block —
    bare-minimum clips cut at whisper-phrase boundaries."""
    from vpipe.contexts.movies.analysis import _BLOCK_S

    rules = ClipRules()
    assert _BLOCK_S <= rules.min_clip_s / 2
    assert f"~{_BLOCK_S:.0f}-" in build_discovery_prompt(
        title="t", language="en", duration=40.0, segments=_SEGS, rules=rules,
    )[0].content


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
        TranscriptSegment(start=float(i * 4), end=float(i * 4 + 4), text=f"s{i}.")
        for i in range(10)
    ]
    messages = build_discovery_prompt(
        title="t", language="en", duration=40.0, segments=segs, rules=ClipRules(),
    )
    user = messages[1].content
    # raw 4s lines must NOT appear; ~12s blocks must
    assert "[0.0-4.0]" not in user
    assert "[0.0-12.0]" in user
