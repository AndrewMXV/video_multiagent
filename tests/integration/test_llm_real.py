"""Gated test for the real OpenAI LLM adapter (clip-discovery structured output).

Opt-in: requires a live API key AND ``VPIPE_OPENAI=1`` (mirrors
``test_media_real.py``'s OpenAI STT gating -- the same env var now gates BOTH
the STT and LLM real-adapter tests, and the same key serves both). Never runs
in the default ``pytest -q`` suite; asserts schema/bounds only, never exact
LLM content (non-deterministic across model versions/temperature).
"""
from __future__ import annotations

import os

import pytest

from vpipe.contexts.movies.analysis import (
    ClipRules,
    ClipSelection,
    build_discovery_prompt,
    validate_candidates,
)
from vpipe.core.ports.stt import TranscriptSegment
from vpipe.plugins.llm_openai import OpenAiLlmConfig, OpenAiLlmFactory

pytestmark = pytest.mark.asyncio

openai_only = pytest.mark.skipif(
    os.getenv("OPENAI_API_KEY") is None or os.getenv("VPIPE_OPENAI") != "1",
    reason="requires OPENAI_API_KEY and VPIPE_OPENAI=1",
)


@openai_only
async def test_real_openai_selects_valid_spans() -> None:
    segments = [
        TranscriptSegment(start=i * 10.0, end=(i + 1) * 10.0, text=t)
        for i, t in enumerate(
            [
                "We open on a quiet street.",
                "Suddenly a car flips over!",
                "The crowd gasps in shock.",
                "Our hero walks away slowly.",
                "An explosion rocks the block.",
                "Sirens wail in the distance.",
                "A child laughs, breaking the tension.",
                "The mayor gives a speech.",
                "Fireworks light the sky.",
                "Credits roll over applause.",
            ]
        )
    ]
    rules = ClipRules()
    messages = build_discovery_prompt(
        title="Synthetic", language="en", duration=100.0, segments=segments, rules=rules,
    )
    provider = OpenAiLlmFactory().create(OpenAiLlmConfig(api_key=os.environ["OPENAI_API_KEY"]))
    result = await provider.complete_structured(messages, schema=ClipSelection)
    assert result.usage.input_tokens > 0
    spans = validate_candidates(
        result.output, segments=segments, movie_duration=100.0, rules=rules,
    )
    assert len(spans) <= rules.max_clips
    for s in spans:  # schema/bounds only -- never exact content
        assert 0.0 <= s.start < s.end <= 100.0
        assert 0.0 <= s.viral_score <= 1.0
        assert rules.min_clip_s <= (s.end - s.start) <= rules.max_clip_s
