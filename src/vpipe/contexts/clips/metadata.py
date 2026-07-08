"""Pure clip-metadata generation: LLM prompt, deterministic normalization, cover-title wrap.

Mirrors ``movies/analysis.py``'s discipline: the LLM proposes, this module
DISPOSES — every limit (title length, hashtag shape/count, description size)
is enforced deterministically here, so a model can never violate the rules.
Pure: stdlib + pydantic + core types only; no I/O, no providers.
"""
from __future__ import annotations

import re

from pydantic import BaseModel, ConfigDict

from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.video import ThumbStyle

_ELLIPSIS = "…"
_FALLBACK_HASHTAG = "#shorts"

# Emoji / pictographs render as boxes in DejaVu (verified empirically at design
# time): strip them from the COVER text; they stay in seo_title for platforms.
_EMOJI = re.compile(
    "["
    "\U0001f000-\U0001ffff"  # pictographs, emoticons, transport, supplemental
    "☀-➿"          # misc symbols + dingbats
    "⬀-⯿"          # arrows/symbols
    "︀-️"          # variation selectors
    "‍"                 # zero-width joiner
    "]+"
)
_WS = re.compile(r"\s+")


class ClipMeta(BaseModel):
    """The LLM output schema (structured output) AND the normalized result."""

    model_config = ConfigDict(extra="forbid")

    title: str
    description: str
    hashtags: list[str]


class MetaRules(BaseModel):
    """Deterministic metadata limits (fixed baseline; per-channel later)."""

    model_config = ConfigDict(frozen=True)

    title_max_chars: int = 90
    description_max_chars: int = 500
    max_hashtags: int = 10


def build_metadata_prompt(
    *,
    movie_title: str,
    language: str,
    emotion: str | None,
    viral_score: float | None,
    excerpt: str | None,
    rules: MetaRules,
) -> list[LlmMessage]:
    system = (
        f"You write YouTube Shorts metadata IN the language with ISO code '{language}' "
        "(title, description, hashtags all in that language).\n"
        f"HARD RULES: title <= {rules.title_max_chars} chars, a punchy hook, no clickbait "
        "lies; description is 1-3 sentences ending with a call-to-action; "
        f"5-{rules.max_hashtags} hashtags, each starting with '#', no spaces inside a tag."
    )
    context = [f"Movie: {movie_title}"]
    if emotion:
        score = f" (viral score {viral_score:.2f})" if viral_score is not None else ""
        context.append(f"Clip emotion: {emotion}{score}")
    if excerpt:
        context.append(f"Clip transcript excerpt:\n{excerpt}")
    return [
        LlmMessage(role="system", content=system),
        LlmMessage(role="user", content="\n".join(context)),
    ]


def _cap_at_word_boundary(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    cut = text[: limit - 1]
    if " " in cut:
        cut = cut[: cut.rfind(" ")]
    return cut.rstrip() + _ELLIPSIS


def _normalize_hashtag(raw: str) -> str | None:
    tag = _WS.sub("", raw.strip().lstrip("#"))
    return f"#{tag}" if tag else None


def normalize_metadata(meta: ClipMeta, *, fallback_title: str, rules: MetaRules) -> ClipMeta:
    """Deterministic clamp: the returned metadata ALWAYS satisfies the rules."""
    title = _WS.sub(" ", meta.title).strip() or fallback_title
    title = _cap_at_word_boundary(title, rules.title_max_chars)

    description = _WS.sub(" ", meta.description).strip()
    description = _cap_at_word_boundary(description, rules.description_max_chars)

    hashtags: list[str] = []
    seen: set[str] = set()
    for raw in meta.hashtags:
        tag = _normalize_hashtag(raw)
        if tag is None or tag.lower() in seen:
            continue
        seen.add(tag.lower())
        hashtags.append(tag)
        if len(hashtags) >= rules.max_hashtags:
            break
    if not hashtags:
        hashtags = [_FALLBACK_HASHTAG]

    return ClipMeta(title=title, description=description, hashtags=hashtags)


def wrap_title(title: str, *, style: ThumbStyle) -> str:
    """Cover text for drawtext: emoji-stripped, word-wrapped, line/length-capped."""
    clean = _WS.sub(" ", _EMOJI.sub("", title)).strip()
    words: list[str] = []
    for word in clean.split(" "):
        # hard-split words longer than a whole line so wrapping always succeeds
        while len(word) > style.max_line_chars:
            words.append(word[: style.max_line_chars])
            word = word[style.max_line_chars :]
        if word:
            words.append(word)

    lines: list[str] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip()
        if len(candidate) <= style.max_line_chars:
            current = candidate
            continue
        lines.append(current)
        current = word
        if len(lines) == style.max_lines:
            break
    if current and len(lines) < style.max_lines:
        lines.append(current)
    if len(words) and len(lines) == style.max_lines:
        consumed = " ".join(lines)
        if consumed != " ".join(words):
            last = lines[-1]
            lines[-1] = last[: style.max_line_chars - 1].rstrip() + _ELLIPSIS
    return "\n".join(line for line in lines if line)
