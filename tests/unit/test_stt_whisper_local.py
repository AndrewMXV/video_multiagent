"""Unit tests for the whisper_local STT adapter (faster-whisper mocked out)."""
from __future__ import annotations

import sys
import types
from pathlib import Path

import pytest

from vpipe.core.ports.stt import Transcript
from vpipe.plugins.stt_whisper_local import (
    WhisperLocalSttConfig,
    WhisperLocalSttFactory,
    WhisperLocalSttProvider,
)


class _FakeSeg:
    def __init__(self, start: float, end: float, text: str) -> None:
        self.start, self.end, self.text = start, end, text


class _FakeInfo:
    language = "en"
    language_probability = 1.0


class _FakeWhisperModel:
    """Stands in for faster_whisper.WhisperModel; records construction args."""

    instances: list[dict] = []

    def __init__(self, model_size: str, *, device: str, compute_type: str) -> None:
        _FakeWhisperModel.instances.append(
            {"model_size": model_size, "device": device, "compute_type": compute_type}
        )

    def transcribe(self, path: str, language: str | None = None):  # noqa: ARG002
        segments = iter(
            [_FakeSeg(0.0, 2.5, " Hello there. "), _FakeSeg(2.5, 5.0, "General Kenobi.")]
        )
        return segments, _FakeInfo()


@pytest.fixture
def fake_faster_whisper(monkeypatch: pytest.MonkeyPatch) -> type[_FakeWhisperModel]:
    _FakeWhisperModel.instances = []
    module = types.SimpleNamespace(WhisperModel=_FakeWhisperModel)
    monkeypatch.setitem(sys.modules, "faster_whisper", module)
    return _FakeWhisperModel


async def test_transcribe_returns_segments_and_language(
    fake_faster_whisper: type[_FakeWhisperModel], tmp_path: Path
) -> None:
    provider = WhisperLocalSttProvider(WhisperLocalSttConfig())
    audio = tmp_path / "a.mp3"
    audio.write_bytes(b"fake")

    transcript = await provider.transcribe(audio)

    assert isinstance(transcript, Transcript)
    assert transcript.language == "en"
    assert [s.text for s in transcript.segments] == ["Hello there.", "General Kenobi."]
    assert transcript.segments[0].start == 0.0 and transcript.segments[1].end == 5.0
    assert transcript.text == "Hello there. General Kenobi."


async def test_model_loaded_once_with_config_knobs(
    fake_faster_whisper: type[_FakeWhisperModel], tmp_path: Path
) -> None:
    provider = WhisperLocalSttProvider(
        WhisperLocalSttConfig(model_size="small", device="cpu", compute_type="int8")
    )
    audio = tmp_path / "a.mp3"
    audio.write_bytes(b"fake")

    await provider.transcribe(audio)
    await provider.transcribe(audio)  # second call must reuse the cached model

    assert fake_faster_whisper.instances == [
        {"model_size": "small", "device": "cpu", "compute_type": "int8"}
    ]


async def test_missing_package_is_a_terminal_config_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from vpipe.core.errors import InvariantViolation

    monkeypatch.setitem(sys.modules, "faster_whisper", None)  # import -> ImportError
    provider = WhisperLocalSttProvider(WhisperLocalSttConfig())
    audio = tmp_path / "a.mp3"
    audio.write_bytes(b"fake")

    with pytest.raises(InvariantViolation):
        await provider.transcribe(audio)


def test_factory_registers_whisper_local(fake_faster_whisper: type[_FakeWhisperModel]) -> None:
    from vpipe.core.ports.plugins import ProviderKind

    factory = WhisperLocalSttFactory()
    assert (factory.kind, factory.name) == (ProviderKind.STT, "whisper_local")
    provider = factory.create({"model_size": "tiny", "device": "cpu", "compute_type": "int8"})
    assert isinstance(provider, WhisperLocalSttProvider)
