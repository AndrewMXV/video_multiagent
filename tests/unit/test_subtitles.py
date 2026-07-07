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
    assert lines[0].startswith("Dialogue: 0,0:00:00.00,0:00:01.00,Shorts,")
    assert "before and into" in lines[0]
    # segment 2: 2.0..4.0 -> 1.0..3.0
    assert lines[1].startswith("Dialogue: 0,0:00:01.00,0:00:03.00,Shorts,")
    # segment 3 clamped to window end: 9.5..12.0 -> 8.5..11.0
    assert lines[2].startswith("Dialogue: 0,0:00:08.50,0:00:11.00,Shorts,")


def test_escapes_ass_special_text() -> None:
    doc = build_ass(
        [_seg(0.0, 1.0, "curly {tags} and \\ back\nslash")],
        clip_start=0.0, clip_end=5.0, style=SubtitleStyle(),
    )
    dialogue = next(line for line in doc.splitlines() if line.startswith("Dialogue:"))
    assert "{" not in dialogue.split(",", 9)[-1].replace("\\{", "")  # braces escaped
    assert "\\N" in dialogue                                          # newline -> \N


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
