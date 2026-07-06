"""Real SpeechToText adapter over the OpenAI audio-transcription API.

Uploads the local audio file and asks for ``response_format="verbose_json"``
so the response carries per-segment timing, which the port's ``Transcript``
model requires. Transient failures (rate limits, timeouts, connection drops,
5xx) map to :class:`RetryableError` so the ``WorkerRunner`` backs off and
retries; client errors (bad request, auth) propagate as plain, terminal
exceptions.
"""
from __future__ import annotations

from pathlib import Path
from typing import ClassVar

import openai
from openai import AsyncOpenAI
from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, RetryableError
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.stt import SpeechToText, Transcript, TranscriptSegment

_logger = get_logger(__name__)

# Transient provider failures -> RetryableError (the runner backs off + retries).
# BadRequestError/AuthenticationError (and anything else) are NOT here: they are
# terminal and propagate as plain exceptions.
_RETRYABLE_EXCEPTIONS: tuple[type[Exception], ...] = (
    openai.RateLimitError,
    openai.APITimeoutError,
    openai.InternalServerError,
    openai.APIConnectionError,
)


class OpenAiSttConfig(BaseModel):
    """Connection config for the OpenAI audio-transcription API."""

    api_key: str
    model: str = "whisper-1"


class OpenAiSttProvider(SpeechToText):
    """SpeechToText over ``AsyncOpenAI().audio.transcriptions``."""

    def __init__(self, config: OpenAiSttConfig) -> None:
        self._config = config
        self._client = AsyncOpenAI(api_key=config.api_key)

    async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript:
        kwargs: dict[str, str] = {}
        if language is not None:
            kwargs["language"] = language
        try:
            with audio.open("rb") as fh:
                response = await self._client.audio.transcriptions.create(
                    model=self._config.model,
                    file=fh,
                    response_format="verbose_json",
                    **kwargs,
                )
        except _RETRYABLE_EXCEPTIONS as exc:
            raise RetryableError(f"openai transcription transiently failed: {exc}") from exc
        segments = [
            TranscriptSegment(start=s.start, end=s.end, text=s.text)
            for s in (response.segments or [])
        ]
        return Transcript(
            language=response.language or (language or "en"),
            text=response.text,
            segments=segments,
        )


class OpenAiSttFactory(PluginFactory):
    """Registers :class:`OpenAiSttProvider` under ``(STT, 'openai')``."""

    kind: ClassVar[ProviderKind] = ProviderKind.STT
    name: ClassVar[str] = "openai"
    config_model: ClassVar[type[BaseModel]] = OpenAiSttConfig

    def create(self, config: BaseModel) -> object:
        if isinstance(config, OpenAiSttConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = OpenAiSttConfig.model_validate(config)
        else:
            cfg = OpenAiSttConfig.model_validate(config.model_dump())
        if not cfg.api_key:
            raise InvariantViolation("openai stt provider requires a non-empty api_key")
        return OpenAiSttProvider(cfg)
