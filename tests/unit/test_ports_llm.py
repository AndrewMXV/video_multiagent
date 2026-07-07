"""LLM port: pure ABC + message/usage/completion models."""
from __future__ import annotations

import pytest
from pydantic import BaseModel

from vpipe.core.errors import LlmOutputError, VpipeError
from vpipe.core.ports.llm import LlmMessage, LlmProvider, LlmUsage, StructuredCompletion


class _Out(BaseModel):
    answer: str


def test_message_roles_are_constrained() -> None:
    assert LlmMessage(role="system", content="x").role == "system"
    with pytest.raises(ValueError):
        LlmMessage(role="tool", content="x")  # type: ignore[arg-type]


def test_structured_completion_is_generic_and_forbids_extra() -> None:
    sc = StructuredCompletion[_Out](output=_Out(answer="a"), usage=LlmUsage(), model="fake")
    assert sc.output.answer == "a" and sc.usage.input_tokens == 0
    with pytest.raises(ValueError):
        LlmUsage(bogus=1)  # type: ignore[call-arg]


def test_port_is_abstract_with_one_method() -> None:
    with pytest.raises(TypeError):
        LlmProvider()  # type: ignore[abstract]
    assert LlmProvider.complete_structured.__isabstractmethod__


def test_llm_output_error_is_terminal_vpipe_error() -> None:
    from vpipe.core.errors import RetryableError

    assert issubclass(LlmOutputError, VpipeError)
    assert not issubclass(LlmOutputError, RetryableError)
