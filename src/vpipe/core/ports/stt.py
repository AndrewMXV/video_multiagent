"""Speech-to-text port. Adapters transcribe a local audio file into a Transcript."""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from pydantic import BaseModel, ConfigDict


class TranscriptSegment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    start: float
    end: float
    text: str


class Transcript(BaseModel):
    model_config = ConfigDict(extra="forbid")

    language: str
    text: str
    segments: list[TranscriptSegment]


class SpeechToText(ABC):
    @abstractmethod
    async def transcribe(self, audio: Path, *, language: str | None = None) -> Transcript:
        """Transcribe the audio file at ``audio`` into a :class:`Transcript`."""
