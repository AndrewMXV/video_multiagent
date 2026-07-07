"""Self-host SpeechToText over faster-whisper (local CPU/GPU inference).

The first REAL self-host model adapter: no API key, no network at inference
time (the model weights download once from the Hugging Face Hub and are cached
under ``~/.cache/huggingface``). Precise segment timestamps come from whisper
itself, which is exactly what the subtitle stage wants.

``faster-whisper`` is an OPTIONAL dependency (``pip install -e ".[whisper]"``);
this module imports it lazily so every build can import the plugin table
without the package installed — selecting the provider without the package is
a configuration error surfaced at resolve-time, not import-time.

Transcription is synchronous and CPU-bound, so it runs in a worker thread
(``asyncio.to_thread``) to keep the runner's heartbeat loop alive. The model
is loaded once per provider instance and reused across tasks.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, ClassVar

from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, RetryableError
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.stt import SpeechToText, Transcript, TranscriptSegment

_logger = get_logger(__name__)


class WhisperLocalSttConfig(BaseModel):
    """Knobs for the local faster-whisper model."""

    model_size: str = "base"  # tiny/base/small/medium/large-v3 or a HF repo id
    device: str = "cpu"
    compute_type: str = "int8"


class WhisperLocalSttProvider(SpeechToText):
    """SpeechToText over a locally-loaded faster-whisper model."""

    def __init__(self, config: WhisperLocalSttConfig) -> None:
        self._config = config
        self._model: Any = None
        self._model_lock = asyncio.Lock()

    async def _load_model(self) -> Any:
        """Load (once) and cache the whisper model; thread-safe for concurrency."""
        if self._model is not None:
            return self._model
        async with self._model_lock:
            if self._model is not None:
                return self._model
            try:
                from faster_whisper import WhisperModel
            except ImportError as exc:  # pragma: no cover - env-specific
                raise InvariantViolation(
                    "stt provider 'whisper_local' selected but faster-whisper is "
                    'not installed — pip install -e ".[whisper]"'
                ) from exc
            try:
                self._model = await asyncio.to_thread(
                    WhisperModel,
                    self._config.model_size,
                    device=self._config.device,
                    compute_type=self._config.compute_type,
                )
            except (OSError, RuntimeError) as exc:
                # First load downloads weights from the HF Hub: a network blip
                # is transient, so let the runner back off and retry.
                raise RetryableError(
                    f"whisper model {self._config.model_size!r} failed to load: {exc}"
                ) from exc
            _logger.info(
                "stt.whisper_local.model_loaded",
                model=self._config.model_size,
                device=self._config.device,
                compute_type=self._config.compute_type,
            )
            return self._model

    async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript:
        model = await self._load_model()

        def _run() -> tuple[list[TranscriptSegment], str]:
            raw_segments, info = model.transcribe(str(audio), language=language)
            segments = [
                TranscriptSegment(start=float(s.start), end=float(s.end), text=s.text.strip())
                for s in raw_segments
            ]
            return segments, getattr(info, "language", None) or language or "en"

        segments, detected_language = await asyncio.to_thread(_run)
        return Transcript(
            language=detected_language,
            text=" ".join(s.text for s in segments),
            segments=segments,
        )


class WhisperLocalSttFactory(PluginFactory):
    """Registers :class:`WhisperLocalSttProvider` under ``(STT, 'whisper_local')``."""

    kind: ClassVar[ProviderKind] = ProviderKind.STT
    name: ClassVar[str] = "whisper_local"
    config_model: ClassVar[type[BaseModel]] = WhisperLocalSttConfig

    def create(self, config: BaseModel) -> object:
        if isinstance(config, WhisperLocalSttConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = WhisperLocalSttConfig.model_validate(config)
        else:
            cfg = WhisperLocalSttConfig.model_validate(config.model_dump())
        return WhisperLocalSttProvider(cfg)
