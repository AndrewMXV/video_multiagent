"""Deterministic offline VideoProcessor for local/CI (no ffmpeg)."""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.video import (
    AudioStats,
    BrandProfile,
    MediaInfo,
    RenderProfile,
    ThumbStyle,
    VideoProcessor,
)

_STUB_DURATION = 90.0
_FAKE_AUDIO = b"FAKE-AUDIO-BYTES"


class _FakeVideoConfig(BaseModel):
    pass


class FakeVideoProcessor(VideoProcessor):
    async def probe(self, path: Path) -> MediaInfo:  # noqa: ARG002 - deterministic stub
        return MediaInfo(
            duration=_STUB_DURATION, has_audio=True, container="mp4",
            video_codec="h264", audio_codec="aac", width=1080, height=1920,
        )

    async def extract_audio(self, src: Path, dst: Path, *, fmt: str = "mp3") -> None:  # noqa: ARG002
        dst.write_bytes(_FAKE_AUDIO)  # noqa: ASYNC240

    async def render_clip(
        self, src: Path, dst: Path, *, start: float, end: float, profile: RenderProfile
    ) -> None:  # noqa: ARG002 - deterministic stub
        dst.write_bytes(f"FAKE-RENDER-{start:.3f}-{end:.3f}".encode())  # noqa: ASYNC240

    async def burn_subtitles(self, src: Path, dst: Path, *, subtitles: Path) -> None:
        ass_bytes = subtitles.read_bytes()  # noqa: ASYNC240
        src_bytes = src.read_bytes()  # noqa: ASYNC240
        digest = hashlib.sha1(ass_bytes).hexdigest()[:8].encode()
        dst.write_bytes(b"FAKE-SUB-" + digest + b"-" + src_bytes[:16])  # noqa: ASYNC240

    async def overlay_logo(
        self, src: Path, dst: Path, *, logo: Path, profile: BrandProfile
    ) -> None:  # noqa: ARG002 - deterministic stub
        logo_bytes = logo.read_bytes()  # noqa: ASYNC240
        src_bytes = src.read_bytes()  # noqa: ASYNC240
        digest = hashlib.sha1(logo_bytes).hexdigest()[:8].encode()
        dst.write_bytes(b"FAKE-BRAND-" + digest + b"-" + src_bytes[:16])  # noqa: ASYNC240


    async def mix_music(
        self, src: Path, dst: Path, *, music: Path, music_gain_db: float, duck: bool
    ) -> None:  # noqa: ARG002 - deterministic stub
        src_bytes = src.read_bytes()  # noqa: ASYNC240
        digest = hashlib.sha1(music.name.encode()).hexdigest()[:8].encode()
        dst.write_bytes(b"FAKE-MUSIC-" + digest + b"-" + src_bytes[:16])  # noqa: ASYNC240

    async def measure_audio(self, src: Path) -> AudioStats:  # noqa: ARG002 - stub
        # Coherent with a real voiced clip so the QA silence check passes honestly.
        return AudioStats(mean_volume_db=-18.0, max_volume_db=-5.0)

    async def make_thumbnail(
        self, src: Path, dst: Path, *, title_text: Path, style: ThumbStyle
    ) -> None:  # noqa: ARG002 - deterministic stub
        title_bytes = title_text.read_bytes()  # noqa: ASYNC240
        src_bytes = src.read_bytes()  # noqa: ASYNC240
        digest = hashlib.sha1(title_bytes).hexdigest()[:8].encode()
        dst.write_bytes(b"FAKE-THUMB-" + digest + b"-" + src_bytes[:16])  # noqa: ASYNC240


class FakeVideoFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.VIDEO
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = _FakeVideoConfig

    def create(self, config: BaseModel) -> object:  # noqa: ARG002
        return FakeVideoProcessor()
