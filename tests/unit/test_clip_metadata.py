"""Unit tests for the pure clip-metadata module (prompt / normalize / wrap)."""
from __future__ import annotations

import pytest

from vpipe.contexts.clips.metadata import (
    ClipMeta,
    MetaRules,
    build_metadata_prompt,
    normalize_metadata,
    wrap_title,
)
from vpipe.core.ports.video import ThumbStyle


def _meta(**kw) -> ClipMeta:
    base = {
        "title": "How I Tricked The Internet: Viral Surprise!",
        "description": "Watch how I pulled it off. Subscribe!",
        "hashtags": ["#Shorts", "#Viral"],
    }
    return ClipMeta(**{**base, **kw})


# --- build_metadata_prompt ----------------------------------------------------

def test_prompt_pins_language_and_hard_rules() -> None:
    msgs = build_metadata_prompt(
        movie_title="M", language="ru", emotion="surprise", viral_score=0.9,
        excerpt="что-то происходит", rules=MetaRules(),
    )
    system = msgs[0].content
    assert "'ru'" in system                      # language pinned
    assert "HARD RULES" in system
    assert str(MetaRules().title_max_chars) in system
    assert "что-то происходит" in msgs[1].content
    assert "surprise" in msgs[1].content


def test_prompt_survives_missing_excerpt() -> None:
    msgs = build_metadata_prompt(
        movie_title="M", language="en", emotion="joy", viral_score=0.5,
        excerpt=None, rules=MetaRules(),
    )
    assert "Movie: M" in msgs[1].content


# --- normalize_metadata -------------------------------------------------------

def test_normalize_caps_title_at_word_boundary_with_ellipsis() -> None:
    long_title = "word " * 40
    meta = normalize_metadata(
        _meta(title=long_title), fallback_title="F", rules=MetaRules()
    )
    assert len(meta.title) <= MetaRules().title_max_chars
    assert meta.title.endswith("…")
    assert not meta.title.removesuffix("…").endswith(" ")


def test_normalize_fixes_hashtags() -> None:
    meta = normalize_metadata(
        _meta(hashtags=["viral video", "#Good", "#good", "", "#  ", "tag"]),
        fallback_title="F", rules=MetaRules(),
    )
    # '#' forced, inner spaces stripped, case-insensitive dedupe, empties dropped
    assert meta.hashtags == ["#viralvideo", "#Good", "#tag"]


def test_normalize_caps_hashtag_count() -> None:
    meta = normalize_metadata(
        _meta(hashtags=[f"#t{i}" for i in range(20)]), fallback_title="F", rules=MetaRules()
    )
    assert len(meta.hashtags) == MetaRules().max_hashtags


def test_normalize_guarantees_at_least_one_hashtag() -> None:
    meta = normalize_metadata(_meta(hashtags=["", "  "]), fallback_title="F", rules=MetaRules())
    assert meta.hashtags == ["#shorts"]


def test_normalize_empty_title_falls_back() -> None:
    meta = normalize_metadata(_meta(title="   "), fallback_title="My Movie", rules=MetaRules())
    assert meta.title == "My Movie"


def test_normalize_collapses_whitespace_and_caps_description() -> None:
    meta = normalize_metadata(
        _meta(description="a  b\n\nc " + "x" * 1000), fallback_title="F", rules=MetaRules()
    )
    assert "  " not in meta.description
    assert len(meta.description) <= MetaRules().description_max_chars


def test_prompt_pins_third_person_curator_voice() -> None:
    """User-visible regression: metadata came out in the ORIGINAL AUTHOR's
    first-person voice ('how I tricked...') — the prompt never said we are a
    clips channel. Pin the curator framing and the first-person ban."""
    msgs = build_metadata_prompt(
        movie_title="M", language="en", emotion="joy", viral_score=0.5,
        excerpt="x", rules=MetaRules(),
    )
    system = msgs[0].content
    assert "CLIPS CHANNEL" in system
    assert "NOT the original" in system
    assert "THIRD PERSON" in system
    assert "'I', 'my', 'we'" in system


def test_normalize_appends_credit_line_deterministically() -> None:
    meta = normalize_metadata(
        _meta(), fallback_title="F", rules=MetaRules(),
        credit_title="How I Tricked The Internet",
    )
    assert meta.description.endswith('\n\nClip from: "How I Tricked The Internet"')
    # the body still comes first, untouched
    assert meta.description.startswith("Watch how I pulled it off. Subscribe!")


def test_normalize_credit_line_fits_description_cap() -> None:
    rules = MetaRules()
    meta = normalize_metadata(
        _meta(description="x" * 1000), fallback_title="F", rules=rules,
        credit_title="Some Very Long Original Movie Title",
    )
    assert len(meta.description) <= rules.description_max_chars
    assert meta.description.endswith('Clip from: "Some Very Long Original Movie Title"')


def test_normalize_without_credit_title_appends_nothing() -> None:
    meta = normalize_metadata(_meta(), fallback_title="F", rules=MetaRules())
    assert "Clip from:" not in meta.description


# --- wrap_title ---------------------------------------------------------------

def test_wrap_title_wraps_at_word_boundaries() -> None:
    wrapped = wrap_title("How I Tricked The Whole Internet", style=ThumbStyle())
    lines = wrapped.split("\n")
    assert all(len(line) <= ThumbStyle().max_line_chars for line in lines)
    assert " ".join(lines) == "How I Tricked The Whole Internet"


def test_wrap_title_caps_lines_with_ellipsis() -> None:
    wrapped = wrap_title("word " * 30, style=ThumbStyle())
    lines = wrapped.split("\n")
    assert len(lines) == ThumbStyle().max_lines
    assert lines[-1].endswith("…")


def test_wrap_title_strips_emoji_but_keeps_unicode_text() -> None:
    """DejaVu renders emoji as boxes (verified empirically) — strip them from
    the COVER text; they stay in seo_title for the platforms."""
    wrapped = wrap_title("КАК Я ОБМАНУЛ 🔥 ИНТЕРНЕТ 😱", style=ThumbStyle())
    assert "🔥" not in wrapped and "😱" not in wrapped
    assert "ОБМАНУЛ" in wrapped and "ИНТЕРНЕТ" in wrapped
    assert "  " not in wrapped.replace("\n", " ")


def test_wrap_title_long_word_hard_split() -> None:
    wrapped = wrap_title("Supercalifragilisticexpialidocious", style=ThumbStyle())
    assert all(len(line) <= ThumbStyle().max_line_chars for line in wrapped.split("\n"))


def test_thumb_style_is_frozen_baseline() -> None:
    s = ThumbStyle()
    assert s.font_size == 88 and s.max_lines == 3 and s.margin_top == 160
    with pytest.raises((AttributeError, TypeError)):
        s.font_size = 10  # type: ignore[misc]
