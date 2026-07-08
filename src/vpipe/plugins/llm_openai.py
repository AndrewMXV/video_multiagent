"""OpenAI LLM adapter (gated): chat.completions.parse with a pydantic schema."""
from __future__ import annotations

from collections.abc import Sequence
from typing import ClassVar, TypeVar

import openai
from openai import AsyncOpenAI
from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, LlmOutputError, RetryableError
from vpipe.core.ports.llm import LlmMessage, LlmProvider, LlmUsage, StructuredCompletion
from vpipe.core.ports.plugins import PluginFactory, ProviderKind

TModel = TypeVar("TModel", bound=BaseModel)

_RETRYABLE_EXCEPTIONS = (
    openai.RateLimitError,
    openai.APITimeoutError,
    openai.InternalServerError,
    openai.APIConnectionError,
)


class OpenAiLlmConfig(BaseModel):
    api_key: str
    model: str = "gpt-4o-mini"
    base_url: str | None = None  # vLLM/Ollama story: OpenAI-compatible server = config, not code
    temperature: float = 0.0
    max_output_tokens: int = 1500
    timeout_s: float = 120.0
    sdk_max_retries: int = 2  # worst in-flight ~= 3 x 120s + backoff ~= 7min < handle_timeout 15min
    # Provider-specific request extensions sent verbatim (e.g. NVIDIA NIM
    # {"chat_template_kwargs": {"thinking": false}} to disable reasoning-token
    # burn on *-reasoning models: found necessary on the first real runs, where
    # nondeterministic reasoning length blew ANY max_output_tokens budget).
    extra_body: dict[str, object] | None = None


class OpenAiLlmProvider(LlmProvider):
    def __init__(self, config: OpenAiLlmConfig) -> None:
        self._config = config
        self._client = AsyncOpenAI(
            api_key=config.api_key,
            base_url=config.base_url,
            timeout=config.timeout_s,
            max_retries=config.sdk_max_retries,
        )

    async def complete_structured(
        self,
        messages: Sequence[LlmMessage],
        *,
        schema: type[TModel],
        max_output_tokens: int | None = None,
        temperature: float | None = None,
    ) -> StructuredCompletion[TModel]:
        try:
            completion = await self._client.chat.completions.parse(
                model=self._config.model,
                messages=[{"role": m.role, "content": m.content} for m in messages],
                response_format=schema,
                temperature=self._config.temperature if temperature is None else temperature,
                max_completion_tokens=(
                    max_output_tokens
                    if max_output_tokens is not None
                    else self._config.max_output_tokens
                ),
                extra_body=self._config.extra_body,
            )
        except _RETRYABLE_EXCEPTIONS as exc:
            raise RetryableError(f"openai llm transiently failed: {exc}") from exc
        except (openai.LengthFinishReasonError, openai.ContentFilterFinishReasonError) as exc:
            # OpenAIError subclasses but NOT APIError — must be caught explicitly.
            raise LlmOutputError(f"openai llm terminal output failure: {exc!r}") from exc
        # BadRequestError/AuthenticationError etc. deliberately fall through -> terminal -> DLQ.
        msg = completion.choices[0].message
        if msg.refusal or msg.parsed is None:  # refusal channel does NOT raise in SDK 2.x
            raise LlmOutputError(f"openai llm refused structured output: {msg.refusal!r}")
        u = completion.usage
        usage = LlmUsage(
            input_tokens=u.prompt_tokens if u else 0,
            output_tokens=u.completion_tokens if u else 0,
        )
        return StructuredCompletion(output=msg.parsed, usage=usage, model=completion.model)


class OpenAiLlmFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.LLM
    name: ClassVar[str] = "openai"
    config_model: ClassVar[type[BaseModel]] = OpenAiLlmConfig

    def create(self, config: BaseModel) -> object:
        cfg = (
            config
            if isinstance(config, OpenAiLlmConfig)
            else OpenAiLlmConfig.model_validate(config)
        )
        if not cfg.api_key:
            raise InvariantViolation("openai llm provider selected but api_key is empty")
        return OpenAiLlmProvider(cfg)
