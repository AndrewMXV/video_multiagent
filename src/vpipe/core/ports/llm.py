"""LLM provider port: one structured-completion method, pydantic-model-typed.

The schema parameter is a pydantic model TYPE (not a JSON-schema dict):
OpenAI-compatible adapters hand it to ``chat.completions.parse``; a
non-compatible backend can self-implement (inject ``model_json_schema()``
into the prompt and ``model_validate_json`` the reply). ``usage``/``model``
on the return make per-call spend observable at every call site.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import Literal, TypeVar

from pydantic import BaseModel, ConfigDict

TModel = TypeVar("TModel", bound=BaseModel)


class LlmMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: Literal["system", "user", "assistant"]
    content: str


class LlmUsage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input_tokens: int = 0
    output_tokens: int = 0


class StructuredCompletion[T: BaseModel](BaseModel):
    model_config = ConfigDict(extra="forbid")

    output: T
    usage: LlmUsage
    model: str  # the model that actually served the call ("fake" for the fake)


class LlmProvider(ABC):
    """Completes a chat exchange into an instance of the given pydantic schema."""

    @abstractmethod
    async def complete_structured(
        self,
        messages: Sequence[LlmMessage],
        *,
        schema: type[TModel],
        max_output_tokens: int | None = None,
        temperature: float | None = None,
    ) -> StructuredCompletion[TModel]:
        """Raises RetryableError on transient provider failure; LlmOutputError on
        terminal output failure (refusal, content filter, truncation, invalid
        schema). ``None`` knobs fall back to adapter config defaults."""
