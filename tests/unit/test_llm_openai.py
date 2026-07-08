from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import openai
import pytest
from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, LlmOutputError, RetryableError
from vpipe.core.ports.llm import LlmMessage
from vpipe.plugins.llm_openai import OpenAiLlmConfig, OpenAiLlmFactory, OpenAiLlmProvider

pytestmark = pytest.mark.asyncio

_MSGS = [LlmMessage(role="system", content="s"), LlmMessage(role="user", content="u")]


class _Out(BaseModel):
    answer: str


def _provider(**cfg) -> OpenAiLlmProvider:
    return OpenAiLlmProvider(OpenAiLlmConfig(api_key="sk-test", **cfg))


_UNSET = object()


def _completion(parsed=_UNSET, refusal=None, usage=None):
    if parsed is _UNSET:
        parsed = _Out(answer="a")
    if usage is None:
        usage = SimpleNamespace(prompt_tokens=10, completion_tokens=5)
    msg = SimpleNamespace(parsed=parsed, refusal=refusal)
    return SimpleNamespace(
        choices=[SimpleNamespace(message=msg)], usage=usage, model="gpt-4o-mini-2024"
    )


def _mock_request() -> httpx.Request:
    return httpx.Request("POST", "https://api.openai.com/v1/chat/completions")


def _mock_response(status: int) -> httpx.Response:
    return httpx.Response(status, request=_mock_request())


async def test_happy_path_returns_output_usage_model() -> None:
    p = _provider()
    p._client.chat.completions.parse = AsyncMock(return_value=_completion())  # type: ignore[method-assign]
    sc = await p.complete_structured(_MSGS, schema=_Out)
    assert sc.output.answer == "a"
    assert sc.usage.input_tokens == 10 and sc.usage.output_tokens == 5
    assert sc.model == "gpt-4o-mini-2024"
    kwargs = p._client.chat.completions.parse.call_args.kwargs
    assert kwargs["response_format"] is _Out
    assert kwargs["messages"][0] == {"role": "system", "content": "s"}
    assert kwargs["temperature"] == 0.0 and kwargs["max_completion_tokens"] == 1500


@pytest.mark.parametrize(
    "exc",
    [
        openai.RateLimitError("r", response=_mock_response(429), body=None),
        openai.InternalServerError("i", response=_mock_response(500), body=None),
        openai.APITimeoutError(request=_mock_request()),
        openai.APIConnectionError(request=_mock_request()),
    ],
)
async def test_transient_sdk_errors_map_to_retryable(exc: Exception) -> None:
    p = _provider()
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(RetryableError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_bad_request_falls_through_terminal() -> None:
    p = _provider()
    exc = openai.BadRequestError("b", response=_mock_response(400), body=None)
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(openai.BadRequestError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_refusal_and_parsed_none_raise_llm_output_error() -> None:
    p = _provider()
    p._client.chat.completions.parse = AsyncMock(  # type: ignore[method-assign]
        return_value=_completion(parsed=None, refusal="no")
    )
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_length_finish_reason_maps_to_llm_output_error() -> None:
    p = _provider()
    exc = openai.LengthFinishReasonError(completion=SimpleNamespace(choices=[], usage=None))  # type: ignore[arg-type]
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_content_filter_maps_to_llm_output_error() -> None:
    p = _provider()
    exc = openai.ContentFilterFinishReasonError()  # installed SDK: no-arg constructor
    p._client.chat.completions.parse = AsyncMock(side_effect=exc)  # type: ignore[method-assign]
    with pytest.raises(LlmOutputError):
        await p.complete_structured(_MSGS, schema=_Out)


async def test_knob_overrides_pass_through() -> None:
    p = _provider(temperature=0.3, max_output_tokens=999)
    p._client.chat.completions.parse = AsyncMock(return_value=_completion())  # type: ignore[method-assign]
    await p.complete_structured(_MSGS, schema=_Out, temperature=0.9, max_output_tokens=42)
    kwargs = p._client.chat.completions.parse.call_args.kwargs
    assert kwargs["temperature"] == 0.9 and kwargs["max_completion_tokens"] == 42


def test_factory_rejects_empty_api_key() -> None:
    with pytest.raises(InvariantViolation):
        OpenAiLlmFactory().create(OpenAiLlmConfig(api_key=""))


async def test_extra_body_threads_to_parse_call() -> None:
    """Provider-specific knobs (e.g. NVIDIA chat_template_kwargs thinking=false,
    which disables reasoning-token burn) ride extra_body verbatim; None default
    stays None so vanilla OpenAI calls are unchanged."""
    extra = {"chat_template_kwargs": {"thinking": False}}
    p = _provider(extra_body=extra)
    p._client.chat.completions.parse = AsyncMock(return_value=_completion())  # type: ignore[method-assign]
    await p.complete_structured(_MSGS, schema=_Out)
    assert p._client.chat.completions.parse.call_args.kwargs["extra_body"] == extra

    p2 = _provider()
    p2._client.chat.completions.parse = AsyncMock(return_value=_completion())  # type: ignore[method-assign]
    await p2.complete_structured(_MSGS, schema=_Out)
    assert p2._client.chat.completions.parse.call_args.kwargs["extra_body"] is None
