"""Gated tests for the real VIDEO/STT adapters (ffmpeg + OpenAI).

Both are opt-in: the ffmpeg case additionally requires ``ffmpeg`` on PATH, the
OpenAI case a live API key. Neither runs in the default ``pytest -q`` suite.
"""
from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

pytestmark = pytest.mark.asyncio
_FIX = Path(__file__).parent.parent / "fixtures"

ffmpeg_only = pytest.mark.skipif(
    shutil.which("ffmpeg") is None or os.getenv("VPIPE_FFMPEG") != "1",
    reason="requires ffmpeg on PATH and VPIPE_FFMPEG=1",
)
openai_only = pytest.mark.skipif(
    os.getenv("OPENAI_API_KEY") is None or os.getenv("VPIPE_OPENAI") != "1",
    reason="requires OPENAI_API_KEY and VPIPE_OPENAI=1",
)


@ffmpeg_only
async def test_ffmpeg_probe_and_extract(tmp_path) -> None:
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

    v = FfmpegVideoProcessor()
    info = await v.probe(_FIX / "sample.mp4")
    assert info.duration > 0
    assert info.has_audio is True
    out = tmp_path / "a.mp3"
    await v.extract_audio(_FIX / "sample.mp4", out)
    assert out.exists() and out.stat().st_size > 0


@openai_only
async def test_openai_transcribes_sample(tmp_path) -> None:
    from vpipe.core.config import load_settings
    from vpipe.plugins.stt_openai import OpenAiSttConfig, OpenAiSttFactory

    s = load_settings("docker")
    provider = OpenAiSttFactory().create(
        OpenAiSttConfig(api_key=os.environ["OPENAI_API_KEY"], model=s.stt.openai_model)
    )
    t = await provider.transcribe(_FIX / "sample.mp3")
    assert t.text.strip() and t.segments
