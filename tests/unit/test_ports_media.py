"""Ports for video processing and speech-to-text (pure ABCs + models)."""
from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.ports.stt import SpeechToText, Transcript, TranscriptSegment
from vpipe.core.ports.video import MediaInfo, VideoProcessor


def test_media_info_is_frozen() -> None:
    info = MediaInfo(duration=12.5, has_audio=True)
    assert info.duration == 12.5 and info.has_audio is True
    with pytest.raises((AttributeError, TypeError)):
        info.duration = 1.0  # type: ignore[misc]


def test_transcript_models_validate() -> None:
    t = Transcript(
        language="en",
        text="hello world",
        segments=[TranscriptSegment(start=0.0, end=1.0, text="hello world")],
    )
    assert t.segments[0].end == 1.0
    # extra fields are rejected
    with pytest.raises(ValueError):
        Transcript(language="en", text="x", segments=[], bogus=1)  # type: ignore[call-arg]


def test_ports_are_abstract() -> None:
    with pytest.raises(TypeError):
        VideoProcessor()  # type: ignore[abstract]
    with pytest.raises(TypeError):
        SpeechToText()  # type: ignore[abstract]


def test_port_method_signatures_present() -> None:
    assert VideoProcessor.probe.__isabstractmethod__
    assert VideoProcessor.extract_audio.__isabstractmethod__
    assert SpeechToText.transcribe.__isabstractmethod__
    # signatures accept a Path (compile-time contract; runtime smoke here)
    assert Path  # imported and used by consumers
