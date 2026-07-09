"""Deterministic offline LlmProvider for local/CI (no network, no cost).

Canned payloads are validated THROUGH the caller's schema type, so schema
drift between a worker's expectations and the fake fails loudly in CI.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import ClassVar, TypeVar

from pydantic import BaseModel, Field, ValidationError

from vpipe.core.errors import LlmOutputError
from vpipe.core.ports.llm import LlmMessage, LlmProvider, LlmUsage, StructuredCompletion
from vpipe.core.ports.plugins import PluginFactory, ProviderKind

TModel = TypeVar("TModel", bound=BaseModel)

# Coherent with the OTHER fakes: FakeVideo duration=90.0 (both spans inside);
# durations 30s/30s >= min_clip_s=25; span 1 [0,30) overlaps both FakeStt
# segments [0,2)+[2,4) so its derived excerpt is the full fake transcript;
# span 2 [30,60) overlaps nothing so its excerpt is "" (e2e asserts that).
_DEFAULT_CANNED: dict[str, dict] = {
    "ModerationVerdict": {
        "violations_hate": "none",
        "violations_adult": "none",
        "violations_violence_or_death": "none",
        "violations_clickbait_lie": "none",
        "violations_scam_or_dangerous": "none",
        "violations_sponsored_ad": "none",
        "approved": True,
    },
    "ClipMeta": {
        "title": "Fake Viral Title: You Won't Believe It",
        "description": "A deterministic fake description of the clip. Subscribe!",
        "hashtags": ["#shorts", "#fake", "#viral"],
    },
    "ClipSelection": {
        "sponsor_spans": [],
        "dominant_emotion": "joy",
        "candidates": [
            {
                "start": 0.0,
                "end": 30.0,
                "viral_score": 0.9,
                "emotion": "joy",
                "reason": "fake: deterministic top candidate",
            },
            {
                "start": 30.0,
                "end": 60.0,
                "viral_score": 0.7,
                "emotion": "surprise",
                "reason": "fake: deterministic second candidate",
            },
        ],
    },
}


class FakeLlmConfig(BaseModel):
    canned: dict[str, dict] = Field(default_factory=dict)  # keyed by schema.__name__


class FakeLlmProvider(LlmProvider):
    def __init__(self, config: FakeLlmConfig) -> None:
        self._canned = {**_DEFAULT_CANNED, **config.canned}

    async def complete_structured(
        self,
        messages: Sequence[LlmMessage],  # noqa: ARG002 - deterministic stub
        *,
        schema: type[TModel],
        max_output_tokens: int | None = None,  # noqa: ARG002
        temperature: float | None = None,  # noqa: ARG002
    ) -> StructuredCompletion[TModel]:
        payload = self._canned.get(schema.__name__)
        if payload is None:
            raise LlmOutputError(
                f"FakeLlm has no canned payload for schema {schema.__name__!r}"
            )
        try:
            output = schema.model_validate(payload)
        except ValidationError as exc:
            raise LlmOutputError(
                f"FakeLlm canned payload invalid for {schema.__name__!r}: {exc}"
            ) from exc
        return StructuredCompletion(output=output, usage=LlmUsage(), model="fake")


class FakeLlmFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.LLM
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = FakeLlmConfig

    def create(self, config: BaseModel) -> object:
        cfg = (
            config
            if isinstance(config, FakeLlmConfig)
            else FakeLlmConfig.model_validate(config)
        )
        return FakeLlmProvider(cfg)
