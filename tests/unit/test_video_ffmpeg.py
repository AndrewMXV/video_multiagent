"""Unit tests for the FfmpegVideoProcessor adapter's pure guards.

These do NOT require ffmpeg on PATH: the basename guard in ``burn_subtitles``
raises before any subprocess is spawned, so it is testable offline (unlike
the rest of the adapter, which is exercised by the gated real tests in
``tests/integration/test_media_real.py``).
"""
from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.errors import InvariantViolation
from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("bad_name", ["bad:name.ass", "bad'name.ass"])
async def test_burn_subtitles_rejects_unsafe_ass_basename(
    tmp_path: Path, bad_name: str
) -> None:
    v = FfmpegVideoProcessor()
    subtitles = tmp_path / bad_name
    subtitles.write_text("", encoding="utf-8")
    with pytest.raises(InvariantViolation):
        await v.burn_subtitles(tmp_path / "src.mp4", tmp_path / "dst.mp4", subtitles=subtitles)
