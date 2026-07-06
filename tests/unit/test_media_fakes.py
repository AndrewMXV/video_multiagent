from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.ports.plugins import ProviderKind
from vpipe.plugins.stt_fake import FakeSttFactory, FakeSttProvider
from vpipe.plugins.video_fake import FakeVideoFactory, FakeVideoProcessor


@pytest.mark.asyncio
async def test_fake_video_probe_and_extract(tmp_path: Path) -> None:
    v = FakeVideoProcessor()
    info = await v.probe(tmp_path / "in.mp4")
    assert info.has_audio is True and info.duration > 0
    dst = tmp_path / "out.mp3"
    await v.extract_audio(tmp_path / "in.mp4", dst)
    assert dst.exists() and dst.read_bytes()  # non-empty


@pytest.mark.asyncio
async def test_fake_stt_is_deterministic(tmp_path: Path) -> None:
    s = FakeSttProvider()
    a = await s.transcribe(tmp_path / "a.mp3")
    b = await s.transcribe(tmp_path / "a.mp3")
    assert a == b
    assert a.language == "en" and len(a.segments) >= 1 and a.text


def test_factories_declare_kind_and_name() -> None:
    assert FakeVideoFactory.kind is ProviderKind.VIDEO and FakeVideoFactory.name == "fake"
    assert FakeSttFactory.kind is ProviderKind.STT and FakeSttFactory.name == "fake"
    v_factory = FakeVideoFactory()
    v_instance = v_factory.create(FakeVideoFactory.config_model())
    assert isinstance(v_instance, FakeVideoProcessor)
    s_factory = FakeSttFactory()
    s_instance = s_factory.create(FakeSttFactory.config_model())
    assert isinstance(s_instance, FakeSttProvider)
