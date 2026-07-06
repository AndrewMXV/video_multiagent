"""Deterministic offline SpeechToText for local/CI (no network)."""
from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.stt import SpeechToText, Transcript, TranscriptSegment


class _FakeSttConfig(BaseModel):
    pass


class FakeSttProvider(SpeechToText):
    async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript:  # noqa: ARG002
        segments = [
            TranscriptSegment(start=0.0, end=2.0, text="This is a fake transcript."),
            TranscriptSegment(start=2.0, end=4.0, text="It is deterministic for tests."),
        ]
        return Transcript(
            language=language or "en",
            text=" ".join(s.text for s in segments),
            segments=segments,
        )


class FakeSttFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.STT
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = _FakeSttConfig

    def create(self, config: BaseModel) -> object:  # noqa: ARG002
        return FakeSttProvider()
