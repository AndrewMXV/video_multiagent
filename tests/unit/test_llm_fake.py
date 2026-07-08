from __future__ import annotations

import pytest
from pydantic import BaseModel

from vpipe.core.errors import LlmOutputError
from vpipe.core.ports.llm import LlmMessage
from vpipe.core.ports.plugins import ProviderKind
from vpipe.plugins.llm_fake import FakeLlmConfig, FakeLlmFactory, FakeLlmProvider

_MSGS = [LlmMessage(role="user", content="hi")]


class ClipSelection(BaseModel):  # same __name__ as the real schema -> default canned hit
    dominant_emotion: str
    candidates: list[dict]


class _Unknown(BaseModel):
    x: int


@pytest.mark.asyncio
async def test_default_canned_clip_selection_validates_through_schema() -> None:
    p = FakeLlmProvider(FakeLlmConfig())
    sc = await p.complete_structured(_MSGS, schema=ClipSelection)
    assert sc.model == "fake" and sc.usage.input_tokens == 0
    assert len(sc.output.candidates) == 2
    assert sc.output.candidates[0]["start"] == 0.0 and sc.output.candidates[0]["end"] == 16.0
    assert sc.output.candidates[1]["viral_score"] == 0.7


@pytest.mark.asyncio
async def test_unknown_schema_raises_llm_output_error() -> None:
    p = FakeLlmProvider(FakeLlmConfig())
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Unknown)


@pytest.mark.asyncio
async def test_config_canned_override_wins() -> None:
    p = FakeLlmProvider(FakeLlmConfig(canned={"_Unknown": {"x": 7}}))
    sc = await p.complete_structured(_MSGS, schema=_Unknown)
    assert sc.output.x == 7


def test_factory_declares_kind_and_name() -> None:
    assert FakeLlmFactory.kind is ProviderKind.LLM and FakeLlmFactory.name == "fake"
    assert isinstance(FakeLlmFactory().create(FakeLlmConfig()), FakeLlmProvider)


async def test_fake_llm_serves_canned_clip_meta() -> None:
    """The Metadata worker's schema is served by the same canned-dict mechanism."""
    from vpipe.contexts.clips.metadata import ClipMeta

    provider = FakeLlmProvider(FakeLlmConfig())
    sc = await provider.complete_structured(
        [LlmMessage(role="user", content="x")], schema=ClipMeta
    )
    assert sc.output.title and sc.output.description
    assert all(t.startswith("#") for t in sc.output.hashtags)
