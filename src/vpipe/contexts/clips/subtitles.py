"""Pure ASS subtitle generation for clip captions.

Styling is DOMAIN logic: this module turns transcript segments into a complete,
styled ASS document; the VIDEO port's ``burn_subtitles`` just burns whatever it
is given. Pure — stdlib + core types only, no I/O, no providers, deterministic.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from vpipe.core.ports.stt import TranscriptSegment


@dataclass(frozen=True, slots=True)
class SubtitleStyle:
    """Fixed Shorts caption baseline. Becomes per-channel config in a later increment.

    Presentation v2: phrases alternate between the white primary style and the
    ``accent_colour`` style (classic Shorts look), and every phrase pops in
    (scale ``popin_start_scale``% -> 100% over ``popin_ms``) while fading in
    over ``fade_in_ms`` — both via standard ASS override tags libass burns
    reliably.
    """

    font: str = "DejaVu Sans"
    font_size: int = 64
    primary_colour: str = "&H00FFFFFF"
    accent_colour: str = "&H0000FFFF"  # ASS BGR: yellow — every 2nd phrase
    outline_colour: str = "&H00000000"
    outline: float = 4.0
    bold: bool = True
    alignment: int = 2
    margin_v: int = 260
    fade_in_ms: int = 120
    popin_ms: int = 120
    popin_start_scale: int = 60  # percent of full size at phrase start


def _ass_time(seconds: float) -> str:
    """Format seconds as ASS ``H:MM:SS.cc`` (centiseconds)."""
    cs = round(seconds * 100)
    h, rem = divmod(cs, 360_000)
    m, rem = divmod(rem, 6_000)
    s, c = divmod(rem, 100)
    return f"{h}:{m:02d}:{s:02d}.{c:02d}"


def _escape(text: str) -> str:
    """Escape ASS-special characters in dialogue text."""
    return (
        text.replace("\\", "\\\\")
        .replace("{", "\\{")
        .replace("}", "\\}")
        .replace("\n", "\\N")
    )


def build_ass(
    segments: Sequence[TranscriptSegment],
    *,
    clip_start: float,
    clip_end: float,
    style: SubtitleStyle,
) -> str:
    """Return a complete ASS document for the phrases inside ``[clip_start, clip_end)``.

    Returns ``""`` when no segment overlaps the window (the worker's
    copy-through signal for speechless clips).
    """
    selected = sorted(
        (s for s in segments if s.start < clip_end and s.end > clip_start),
        key=lambda s: s.start,
    )
    if not selected:
        return ""
    bold = -1 if style.bold else 0
    header = (
        "[Script Info]\n"
        "ScriptType: v4.00+\n"
        "PlayResX: 1080\n"
        "PlayResY: 1920\n"
        "\n"
        "[V4+ Styles]\n"
        "Format: Name, Fontname, Fontsize, PrimaryColour, OutlineColour, "
        "Bold, Outline, Alignment, MarginV\n"
        f"Style: Shorts,{style.font},{style.font_size},{style.primary_colour},"
        f"{style.outline_colour},{bold},{style.outline},{style.alignment},{style.margin_v}\n"
        f"Style: ShortsAccent,{style.font},{style.font_size},{style.accent_colour},"
        f"{style.outline_colour},{bold},{style.outline},{style.alignment},{style.margin_v}\n"
        "\n"
        "[Events]\n"
        "Format: Layer, Start, End, Style, Text\n"
    )
    # Pop-in + fade-in override block, prefixed to every phrase. Built from the
    # style AFTER text escaping so the tag braces stay raw (libass parses them).
    animation = (
        f"{{\\fad({style.fade_in_ms},0)"
        f"\\fscx{style.popin_start_scale}\\fscy{style.popin_start_scale}"
        f"\\t(0,{style.popin_ms},\\fscx100\\fscy100)}}"
    )
    events = []
    for index, seg in enumerate(selected):
        start = max(seg.start, clip_start) - clip_start
        end = min(seg.end, clip_end) - clip_start
        name = "Shorts" if index % 2 == 0 else "ShortsAccent"
        events.append(
            f"Dialogue: 0,{_ass_time(start)},{_ass_time(end)},{name},"
            f"{animation}{_escape(seg.text)}"
        )
    return header + "\n".join(events) + "\n"
