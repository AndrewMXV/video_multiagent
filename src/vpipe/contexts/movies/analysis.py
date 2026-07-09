"""Clip-discovery analysis: LLM schema, prompt, token guard, deterministic validation.

Pure module — the MovieAnalysis worker is thin orchestration around these
functions. The LLM returns raw seconds against a prompt that renders every
segment as "[start-end] text"; validate_candidates() arbitrates on our side
(clamp/trim/drop/de-overlap/cap) so no LLM misbehavior can violate ClipRules.
"""
from __future__ import annotations

import math
import re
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


class SponsorSpan(BaseModel):
    """A transcript span the model identifies as sponsor/ad content."""

    model_config = ConfigDict(extra="forbid")

    start: float
    end: float
    reason: str           # one line naming the brand/offer; audit-only


class ClipSelection(BaseModel):
    """SPONSOR-FIRST field order is load-bearing (same empirically-proven trick
    as the moderation schema's REASONS-FIRST): the model lists ad spans BEFORE
    selecting candidates, and validate_candidates() then drops any candidate
    overlapping a declared sponsor span — a prompt-only ban was ignored on the
    real Shopify read (probe: 2/8 spans overlapped the ad in both runs)."""

    model_config = ConfigDict(extra="forbid")

    sponsor_spans: list[SponsorSpan]
    dominant_emotion: Emotion
    candidates: list[ClipCandidate]


class ClipRules(BaseModel):
    model_config = ConfigDict(frozen=True)

    min_clip_s: float = 25.0
    max_clip_s: float = 60.0
    max_clips: int = 8


# Prompt-block size, DECOUPLED from min_clip_s: a span is 2-4 consecutive
# blocks, so blocks must be roughly HALF the minimum span. The old scheme
# (block == min_clip_s) made every single block a valid span, and the model
# lazily took ONE block — bare-minimum clips cut at whisper-phrase (not story)
# boundaries. That was the user-visible "clips are too short / cut mid-context".
_BLOCK_S = 12.0

# Sponsor-read detection (deterministic layer). Empirical necessity: the model
# ignored a prompt-only ad ban AND left sponsor_spans empty in 2/2 discovery
# probes, and a dedicated ad-scan call found the Shopify read in only 1/2 runs.
# Sponsor reads are formulaic, so anchor on their CTA language instead:
_AD_ANCHOR = re.compile(
    r"(?i)\b(?:sponsor\w*|promo\s?codes?|use code|coupon|free trial|\d+% off)\b"
)
# "Go to Shopify.com slash mystery" — a spoken domain is the strongest anchor
# and NAMES the brand, letting us expand to every nearby same-brand mention.
_AD_DOMAIN = re.compile(r"(?i)\b([a-z0-9][a-z0-9-]*)\.(?:com|net|org|io|gg)\b")
_BRAND_WINDOW_S = 60.0


def detect_sponsor_spans(
    segments: Sequence[TranscriptSegment],
) -> list[tuple[float, float]]:
    """Deterministically locate sponsor reads by their CTA anchors.

    Every segment matching an ad anchor starts a span; when the anchor names a
    domain, the span expands to cover every mention of that brand within
    ±``_BRAND_WINDOW_S`` (a read introduces the brand well before its CTA —
    the real Shopify read runs 516-554s but only says ".com" at 551s).
    Overlapping/adjacent spans are merged. Returns real segment timestamps.
    """
    raw: list[tuple[float, float]] = []
    for seg in segments:
        domain = _AD_DOMAIN.search(seg.text)
        if not domain and not _AD_ANCHOR.search(seg.text):
            continue
        start, end = seg.start, seg.end
        if domain:
            brand = domain.group(1).lower()
            for s in segments:
                if (
                    abs(s.start - seg.start) <= _BRAND_WINDOW_S
                    and brand in s.text.lower()
                ):
                    start = min(start, s.start)
                    end = max(end, s.end)
        raw.append((start, end))
    raw.sort()
    merged: list[tuple[float, float]] = []
    for start, end in raw:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


_SENTENCE_END = (".", "!", "?", "…")


def _ends_sentence(text: str) -> bool:
    return text.rstrip().endswith(_SENTENCE_END)


def coalesce_segments(
    segments: Sequence[TranscriptSegment], *, min_block_s: float
) -> list[TranscriptSegment]:
    """Merge consecutive STT segments into sentence-aligned blocks.

    Real-run finding: models (reasoning or not) anchor candidate spans to
    INDIVIDUAL transcript lines — and raw whisper segments are 2-6s, so every
    candidate died at the ``min_clip_s`` rule. Feeding the prompt pre-merged
    blocks makes "point at block boundaries" produce a VALID span,
    deterministically, for every model tested.

    A block closes at the first segment PAST ``min_block_s`` whose text ends a
    sentence (user-visible regression: phrase-boundary blocks made published
    clips end mid-sentence). Whisper occasionally yields no punctuation, so a
    block is force-closed at 2x ``min_block_s`` (real transcript: 95% of
    segments are sentence-final, worst punctuation-less stretch 11.1s). Block
    boundaries stay real timestamps; the trailing remainder may be shorter.
    """
    blocks: list[TranscriptSegment] = []
    cur_start: float | None = None
    cur_end = 0.0
    cur_text: list[str] = []
    for s in segments:
        if cur_start is None:
            cur_start, cur_end, cur_text = s.start, s.end, [s.text]
        else:
            cur_end = s.end
            cur_text.append(s.text)
        span = cur_end - cur_start
        if (span >= min_block_s and _ends_sentence(s.text)) or span >= 2 * min_block_s:
            blocks.append(
                TranscriptSegment(start=cur_start, end=cur_end, text=" ".join(cur_text))
            )
            cur_start = None
    if cur_start is not None:
        blocks.append(
            TranscriptSegment(start=cur_start, end=cur_end, text=" ".join(cur_text))
        )
    return blocks


def build_discovery_prompt(
    *, title: str, language: str, duration: float,
    segments: Sequence[TranscriptSegment], rules: ClipRules,
) -> list[LlmMessage]:
    system = (
        "You select the most viral short-form clip candidates from a movie transcript.\n"
        f"HARD RULES: each span MUST be {rules.min_clip_s:.0f}-{rules.max_clip_s:.0f} "
        "seconds long — a span shorter than "
        f"{rules.min_clip_s:.0f}s is INVALID and will be discarded; "
        f"return 4-{rules.max_clips} candidates (fewer ONLY if the video is too "
        "short to support them); spans must not overlap; "
        f"spans must lie within [0, {duration:.1f}] seconds; viral_score is in [0, 1]; "
        "reason is one short line.\n"
        "NEVER select sponsor or ad content: blocks that promote a brand, product "
        "or service, read a sponsor message ('sponsored by', 'thanks to X for "
        "sponsoring'), or give promo codes / discount offers are INVALID — if ANY "
        "part of a span touches sponsor content, the WHOLE span is INVALID. "
        "FIRST fill sponsor_spans with every such ad span you find in the "
        "transcript (empty list if none), THEN pick candidates that never "
        "overlap them.\n"
        f"The transcript below is grouped into blocks of ~{_BLOCK_S:.0f}-"
        f"{_BLOCK_S * 2:.0f}s ending on sentence boundaries. A candidate span is "
        "NEVER a single block: it joins 2-4 CONSECUTIVE blocks (blocks are "
        f"short, so one block alone is ALWAYS below the {rules.min_clip_s:.0f}s "
        "minimum — single-block candidates are INVALID). Aim for 30-55s. The "
        "span tells ONE complete story: it STARTS where the idea or hook begins "
        "(never mid-thought) and ENDS only after the payoff/punchline lands — "
        "use the block boundaries for start/end and NEVER end a span "
        "mid-sentence: if the payoff does not fit within the maximum, end at "
        "the previous block boundary instead."
    )
    blocks = coalesce_segments(segments, min_block_s=_BLOCK_S)
    lines = "\n".join(f"[{s.start:.1f}-{s.end:.1f}] {s.text}" for s in blocks)
    detected = detect_sponsor_spans(segments)
    known_ads = (
        "Known ad spans (already detected, candidates must NEVER overlap them): "
        + ", ".join(f"[{a:.1f}-{b:.1f}]" for a, b in detected) + "\n"
        if detected
        else ""
    )
    user = (
        f"Title: {title}\nLanguage: {language}\nDuration: {duration:.1f}s\n"
        f"{known_ads}\n"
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
    """Deterministic ad-drop -> chain-rescue -> trim/drop -> rank -> de-overlap -> cap."""
    # Ad exclusion is deterministic: the UNION of spans the model declared
    # (SPONSOR-FIRST schema — often left empty) and our own CTA-anchor
    # detection over the raw segments. Any candidate overlapping either is
    # dropped HERE — the prompt-only ban was empirically ignored (real
    # Shopify read: 2/8 spans overlapped the ad in both probe runs).
    ad_spans = [
        (max(0.0, s.start), min(movie_duration, s.end))
        for s in selection.sponsor_spans
        if math.isfinite(s.start) and math.isfinite(s.end) and s.end > s.start
    ] + detect_sponsor_spans(segments)

    # Pass 1: sanity + clamp + ad-drop (BEFORE chaining, so ads break chains).
    sane: list[tuple[float, float, float, str]] = []
    for c in selection.candidates:
        if not (math.isfinite(c.start) and math.isfinite(c.end) and math.isfinite(c.viral_score)):
            continue
        start = max(0.0, c.start)
        end = min(movie_duration, c.end)
        if end <= start:
            continue
        if any(start < ad_end and end > ad_start for ad_start, ad_end in ad_spans):
            continue                                 # touches declared ad content -> DROP
        sane.append((start, end, min(1.0, max(0.0, c.viral_score)), c.emotion))

    # Chain-rescue: live-probe finding — the no-think model nondeterministically
    # returns a WALLPAPER of single 12-16s blocks, every one below min_clip_s,
    # and whole discoveries died with 0 valid spans. Contiguous too-short
    # candidates are one story selected in pieces: merge each chain (NOT
    # padding — every second was model-selected). Valid-length candidates are
    # never absorbed; an isolated short one still drops at the min rule below.
    shorts = sorted(
        (t for t in sane if t[1] - t[0] < rules.min_clip_s), key=lambda t: t[0]
    )
    spans = [t for t in sane if t[1] - t[0] >= rules.min_clip_s]
    chain: list[tuple[float, float, float, str]] = []
    for t in [*shorts, None]:
        if chain and (t is None or t[0] - chain[-1][1] > 0.5):
            best = max(chain, key=lambda x: x[2])
            spans.append((chain[0][0], chain[-1][1], best[2], best[3]))
            chain = []
        if t is not None:
            chain.append(t)

    cleaned: list[tuple[float, float, float, str]] = []
    for start, end, score, emotion in spans:
        if end - start > rules.max_clip_s:
            # Trim keeps the hook at the start, but the cut must land on a
            # SENTENCE end, not at raw start+max (user-visible regression: the
            # model proposes over-long spans and a hard trim chopped published
            # clips mid-phrase at exactly 60.0s). Fallbacks: any segment end
            # within the limit, then the hard cut when no segments cover it.
            limit = start + rules.max_clip_s
            covered = [s.end for s in segments if start < s.end <= limit]
            sentence_ends = [
                s.end for s in segments
                if start < s.end <= limit and _ends_sentence(s.text)
            ]
            end = max(sentence_ends) if sentence_ends else (
                max(covered) if covered else limit
            )
        if end - start < rules.min_clip_s:
            continue                                 # DROP: never pad with unselected content
        # Round AFTER clamping can lift end back above movie_duration by up to
        # 0.5ms (e.g. 582.366621 -> 582.367), tripping the strict downstream
        # guard (clips-side: span.end > movie.duration). Re-clamp post-round so
        # the post-condition end <= movie_duration survives the cosmetic round.
        cleaned.append(
            (round(start, 3), min(round(end, 3), movie_duration), score, emotion)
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
