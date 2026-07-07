"""Clip-discovery analysis: LLM schema, prompt, token guard, deterministic validation.

Pure module — the MovieAnalysis worker is thin orchestration around these
functions. The LLM returns raw seconds against a prompt that renders every
segment as "[start-end] text"; validate_candidates() arbitrates on our side
(clamp/trim/drop/de-overlap/cap) so no LLM misbehavior can violate ClipRules.
"""
from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Literal

from pydantic import BaseModel, ConfigDict

from vpipe.contexts.movies.integration import CandidateSpan
from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.stt import TranscriptSegment

Emotion = Literal["joy", "surprise", "anger", "sadness", "fear", "tension", "humor", "awe"]


class ClipCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start: float          # raw seconds; bounds prompt-instructed, ENFORCED by validate_candidates
    end: float
    viral_score: float
    emotion: Emotion      # Literal -> enum IS strict-mode enforced by OpenAI
    reason: str           # one line; goes to movie.meta only, never on Clip or the event


class ClipSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dominant_emotion: Emotion
    candidates: list[ClipCandidate]


class ClipRules(BaseModel):
    model_config = ConfigDict(frozen=True)

    min_clip_s: float = 15.0
    max_clip_s: float = 60.0
    max_clips: int = 8


def build_discovery_prompt(
    *, title: str, language: str, duration: float,
    segments: Sequence[TranscriptSegment], rules: ClipRules,
) -> list[LlmMessage]:
    system = (
        "You select the most viral short-form clip candidates from a movie transcript.\n"
        f"Rules: each span must be {rules.min_clip_s:.0f}-{rules.max_clip_s:.0f} seconds long; "
        f"return at most {rules.max_clips} candidates; spans must not overlap; "
        f"spans must lie within [0, {duration:.1f}] seconds; viral_score is in [0, 1]; "
        "reason is one short line. Prefer self-contained, high-emotion moments with a strong hook."
    )
    lines = "\n".join(f"[{s.start:.1f}-{s.end:.1f}] {s.text}" for s in segments)
    user = (
        f"Title: {title}\nLanguage: {language}\nDuration: {duration:.1f}s\n\n"
        f"Transcript:\n{lines}"
    )
    return [LlmMessage(role="system", content=system), LlmMessage(role="user", content=user)]


def estimate_tokens(messages: Sequence[LlmMessage]) -> int:
    return sum(len(m.content) for m in messages) // 4   # chars/4 heuristic; no tiktoken dep


def guard_prompt_size(messages: Sequence[LlmMessage], *, max_input_tokens: int) -> None:
    est = estimate_tokens(messages)
    if est > max_input_tokens:
        raise InvariantViolation(
            f"transcript too large for llm: ~{est} tokens > {max_input_tokens}"
        )


def _excerpt(segments: Sequence[TranscriptSegment], start: float, end: float) -> str:
    return " ".join(s.text for s in segments if s.start < end and s.end > start)


def validate_candidates(
    selection: ClipSelection, *, segments: Sequence[TranscriptSegment],
    movie_duration: float, rules: ClipRules,
) -> list[CandidateSpan]:
    """Deterministic clamp -> trim/drop -> rank -> de-overlap -> cap -> excerpt."""
    cleaned: list[tuple[float, float, float, str]] = []
    for c in selection.candidates:
        if not (math.isfinite(c.start) and math.isfinite(c.end) and math.isfinite(c.viral_score)):
            continue
        start = max(0.0, c.start)
        end = min(movie_duration, c.end)
        if end <= start:
            continue
        if end - start > rules.max_clip_s:
            end = start + rules.max_clip_s          # trim: keep the hook at the start
        if end - start < rules.min_clip_s:
            continue                                 # DROP: never pad with unselected content
        score = min(1.0, max(0.0, c.viral_score))
        # Round AFTER clamping can lift end back above movie_duration by up to
        # 0.5ms (e.g. 582.366621 -> 582.367), tripping the strict downstream
        # guard (clips-side: span.end > movie.duration). Re-clamp post-round so
        # the post-condition end <= movie_duration survives the cosmetic round.
        cleaned.append(
            (round(start, 3), min(round(end, 3), movie_duration), score, c.emotion)
        )

    cleaned.sort(key=lambda t: (-t[2], t[0], t[1]))  # total deterministic order
    kept: list[tuple[float, float, float, str]] = []
    for start, end, score, emotion in cleaned:
        if any(start < k_end and end > k_start for k_start, k_end, _, _ in kept):
            continue                                 # higher score already holds the ground
        kept.append((start, end, score, emotion))
        if len(kept) >= rules.max_clips:
            break

    kept.sort(key=lambda t: t[0])                    # stable event/join order
    return [
        CandidateSpan(start=start, end=end, viral_score=score, emotion=emotion,
                      excerpt=_excerpt(segments, start, end))
        for start, end, score, emotion in kept
    ]
