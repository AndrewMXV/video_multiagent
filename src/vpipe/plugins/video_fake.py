"""Deterministic offline VideoProcessor for local/CI (no ffmpeg)."""
from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.video import MediaInfo, RenderProfile, VideoProcessor

_STUB_DURATION = 90.0
_FAKE_AUDIO = b"FAKE-AUDIO-BYTES"


class _FakeVideoConfig(BaseModel):
    pass


class FakeVideoProcessor(VideoProcessor):
    async def probe(self, path: Path) -> MediaInfo:  # noqa: ARG002 - deterministic stub
        return MediaInfo(duration=_STUB_DURATION, has_audio=True, container="mp4")

    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:  # noqa: ARG002
        dst.write_bytes(_FAKE_AUDIO)  # noqa: ASYNC240

    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:  # noqa: ARG002 - deterministic stub
        dst.write_bytes(f"FAKE-RENDER-{start:.3f}-{end:.3f}".encode())  # noqa: ASYNC240


class FakeVideoFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.VIDEO
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = _FakeVideoConfig

    def create(self, config: BaseModel) -> object:  # noqa: ARG002
        return FakeVideoProcessor()
