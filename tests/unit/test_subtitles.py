"""Unit tests for the pure ASS subtitle builder."""
from __future__ import annotations

import pytest

from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
from vpipe.core.ports.stt import TranscriptSegment


def _seg(start: float, end: float, text: str) -> TranscriptSegment:
    return TranscriptSegment(start=start, end=end, text=text)


def test_style_is_frozen_baseline() -> None:
    s = SubtitleStyle()
    assert (s.font, s.font_size, s.bold, s.alignment, s.margin_v) == (
        "DejaVu Sans", 64, True, 2, 260,
    )
    with pytest.raises((AttributeError, TypeError)):
        s.font_size = 12  # type: ignore[misc]


def test_selects_clamps_and_shifts_overlapping_segments() -> None:
    segments = [
        _seg(0.0, 2.0, "before and into"),   # straddles clip start
        _seg(2.0, 4.0, "fully inside"),
        _seg(9.5, 12.0, "straddles the end"),
        _seg(16.0, 18.0, "starts exactly at clip_end -> excluded"),  # half-open
        _seg(20.0, 22.0, "fully after"),
    ]
    doc = build_ass(segments, clip_start=1.0, clip_end=16.0, style=SubtitleStyle())
    lines = [line for line in doc.splitlines() if line.startswith("Dialogue:")]
    assert len(lines) == 3
    # segment 1 clamped to window start, shifted by -1.0 -> 0:00:00.00 .. 0:00:01.00
    # (styles alternate Shorts/ShortsAccent since presentation v2)
    assert lines[0].startswith("Dialogue: 0,0:00:00.00,0:00:01.00,Shorts,")
    assert "before and into" in lines[0]
    # segment 2: 2.0..4.0 -> 1.0..3.0
    assert lines[1].startswith("Dialogue: 0,0:00:01.00,0:00:03.00,ShortsAccent,")
    # segment 3 clamped to window end: 9.5..12.0 -> 8.5..11.0
    assert lines[2].startswith("Dialogue: 0,0:00:08.50,0:00:11.00,Shorts,")


def test_escapes_ass_special_text() -> None:
    doc = build_ass(
        [_seg(0.0, 1.0, "curly {tags} and \\ back\nslash")],
        clip_start=0.0, clip_end=5.0, style=SubtitleStyle(),
    )
    dialogue = next(line for line in doc.splitlines() if line.startswith("Dialogue:"))
    text = dialogue.split(",", 4)[4]
    # the ONLY raw-brace region is our animation override block at the start;
    # every brace coming from USER text must be escaped
    assert text.startswith("{\\fad(")
    user_text = text.split("}", 1)[1]
    assert "{" not in user_text.replace("\\{", "")  # user braces escaped
    assert "}" not in user_text.replace("\\}", "")
    assert "\\N" in user_text                        # newline -> \N


def test_header_carries_canvas_and_style() -> None:
    doc = build_ass([_seg(0.0, 1.0, "hi")], clip_start=0.0, clip_end=5.0, style=SubtitleStyle())
    assert "PlayResX: 1080" in doc and "PlayResY: 1920" in doc
    style_row = next(line for line in doc.splitlines() if line.startswith("Style: Shorts,"))
    assert "DejaVu Sans" in style_row and ",64," in style_row


def test_no_overlap_returns_empty_string() -> None:
    result = build_ass(
        [_seg(0.0, 2.0, "x")], clip_start=30.0, clip_end=48.0, style=SubtitleStyle()
    )
    assert result == ""


def test_dialogue_lines_sorted_by_start() -> None:
    doc = build_ass(
        [_seg(3.0, 4.0, "later"), _seg(0.5, 1.5, "earlier")],
        clip_start=0.0, clip_end=10.0, style=SubtitleStyle(),
    )
    lines = [line for line in doc.splitlines() if line.startswith("Dialogue:")]
    assert "earlier" in lines[0] and "later" in lines[1]


def test_segment_ending_exactly_at_clip_start_is_excluded() -> None:
    """Half-open lower-bound: seg.end == clip_start (False > False) is excluded."""
    result = build_ass(
        [_seg(start=-2.0, end=1.0, text="x")],
        clip_start=1.0, clip_end=5.0, style=SubtitleStyle()
    )
    assert result == ""


def test_style_carries_accent_and_animation_baseline() -> None:
    s = SubtitleStyle()
    assert s.accent_colour == "&H0000FFFF"  # ASS BGR: yellow
    assert (s.fade_in_ms, s.popin_ms, s.popin_start_scale) == (120, 120, 60)


def test_header_carries_both_styles() -> None:
    doc = build_ass(
        [_seg(0.0, 1.0, "hi")], clip_start=0.0, clip_end=5.0, style=SubtitleStyle()
    )
    assert any(line.startswith("Style: Shorts,") for line in doc.splitlines())
    accent = next(line for line in doc.splitlines() if line.startswith("Style: ShortsAccent,"))
    assert "&H0000FFFF" in accent  # yellow accent primary colour


def test_phrases_alternate_white_and_accent_styles() -> None:
    doc = build_ass(
        [_seg(0.0, 1.0, "one"), _seg(1.0, 2.0, "two"), _seg(2.0, 3.0, "three")],
        clip_start=0.0, clip_end=5.0, style=SubtitleStyle(),
    )
    lines = [line for line in doc.splitlines() if line.startswith("Dialogue:")]
    styles = [line.split(",", 4)[3] for line in lines]
    assert styles == ["Shorts", "ShortsAccent", "Shorts"]


def test_every_phrase_gets_popin_fade_animation() -> None:
    doc = build_ass(
        [_seg(0.0, 1.0, "one"), _seg(1.0, 2.0, "two")],
        clip_start=0.0, clip_end=5.0, style=SubtitleStyle(),
    )
    for line in doc.splitlines():
        if not line.startswith("Dialogue:"):
            continue
        text = line.split(",", 4)[4]
        assert text.startswith(
            "{\\fad(120,0)\\fscx60\\fscy60\\t(0,120,\\fscx100\\fscy100)}"
        ), text
