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


@ffmpeg_only
async def test_ffmpeg_render_clip_produces_916_h264(tmp_path) -> None:
    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    out = tmp_path / "short.mp4"
    await v.render_clip(_FIX / "sample.mp4", out, start=0.25, end=1.75, profile=RenderProfile())
    assert out.stat().st_size > 0
    info = await v.probe(out)  # ffprobe the OUTPUT
    assert abs(info.duration - 1.5) < 0.35  # ≈ end - start (container/keyframe tolerance)
    # dimensions via a raw ffprobe stream query:
    import asyncio as _a
    import json as _json
    proc = await _a.create_subprocess_exec(
        "ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", str(out),
        stdout=_a.subprocess.PIPE)
    raw, _ = await proc.communicate()
    streams = _json.loads(raw)["streams"]
    video = next(s for s in streams if s["codec_type"] == "video")
    assert (video["width"], video["height"]) == (1080, 1920)
    assert video["codec_name"] == "h264"


@ffmpeg_only
async def test_ffmpeg_burn_subtitles_preserves_geometry(tmp_path) -> None:
    from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
    from vpipe.core.ports.stt import TranscriptSegment
    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(
        _FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile()
    )
    # Special-char directory (space + apostrophe): the old lavfi-quoting code
    # could not survive an embedded "'" in the path at all (dropped silently by
    # ffmpeg's parser, no shell here to honor the '\'' reopen trick). The fix
    # never puts the directory into the filter string, so this must pass.
    subdir = tmp_path / "it's a dir"
    subdir.mkdir()
    ass = subdir / "c.ass"
    ass.write_text(build_ass(
        [TranscriptSegment(start=0.0, end=1.5, text="HELLO SHORTS")],
        clip_start=0.0, clip_end=1.5, style=SubtitleStyle(),
    ), encoding="utf-8")
    out = tmp_path / "s.mp4"
    await v.burn_subtitles(rendered, out, subtitles=ass)
    assert out.stat().st_size > 0
    info = await v.probe(out)
    assert abs(info.duration - 1.5) < 0.35  # duration preserved
    # geometry preserved (raw ffprobe, mirroring the inc-4 render test)
    import asyncio as _a
    import json as _json
    proc = await _a.create_subprocess_exec(
        "ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", str(out),
        stdout=_a.subprocess.PIPE)
    raw, _ = await proc.communicate()
    streams = _json.loads(raw)["streams"]
    video = next(s for s in streams if s["codec_type"] == "video")
    assert (video["width"], video["height"]) == (1080, 1920)
    assert video["codec_name"] == "h264"


@ffmpeg_only
async def test_ffmpeg_overlay_logo_preserves_geometry(tmp_path) -> None:
    from vpipe.core.ports.video import BrandProfile, RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor
    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(
        _FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile()
    )
    out = tmp_path / "b.mp4"
    await v.overlay_logo(rendered, out, logo=_FIX / "logo.png", profile=BrandProfile())
    assert out.stat().st_size > 0
    info = await v.probe(out)
    assert abs(info.duration - 1.5) < 0.35  # ≈ end - start (container/keyframe tolerance)
    # geometry preserved (raw ffprobe, mirroring the inc-4/inc-5 pattern)
    import asyncio as _a
    import json as _json
    proc = await _a.create_subprocess_exec(
        "ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", str(out),
        stdout=_a.subprocess.PIPE)
    raw, _ = await proc.communicate()
    streams = _json.loads(raw)["streams"]
    video = next(s for s in streams if s["codec_type"] == "video")
    assert (video["width"], video["height"]) == (1080, 1920)
    assert video["codec_name"] == "h264"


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


whisper_only = pytest.mark.skipif(
    os.environ.get("VPIPE_WHISPER") != "1",
    reason="set VPIPE_WHISPER=1 (and pip install -e '.[whisper]') to run the local whisper test",
)


@whisper_only
async def test_whisper_local_transcribes_sample() -> None:
    """Real faster-whisper run: model loads and returns a well-formed Transcript.

    The sample fixture's audio is a synthetic ding (no speech), so the assertion
    is structural: a Transcript comes back with a language and a (possibly
    empty) segments list — the model load + inference path is what's gated here.
    """
    pytest.importorskip("faster_whisper")
    from vpipe.plugins.stt_whisper_local import WhisperLocalSttConfig, WhisperLocalSttProvider

    provider = WhisperLocalSttProvider(
        WhisperLocalSttConfig(model_size="tiny", device="cpu", compute_type="int8")
    )
    transcript = await provider.transcribe(_FIX / "sample.mp4")
    assert isinstance(transcript.language, str) and transcript.language
    assert isinstance(transcript.segments, list)


@ffmpeg_only
async def test_ffmpeg_make_thumbnail_multiline_unicode(tmp_path) -> None:
    from vpipe.core.ports.video import RenderProfile, ThumbStyle
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(
        _FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile()
    )
    title = tmp_path / "title.txt"
    title.write_text("КАК Я ОБМАНУЛ\nВЕСЬ ИНТЕРНЕТ", encoding="utf-8")
    out = tmp_path / "thumb.jpg"
    await v.make_thumbnail(rendered, out, title_text=title, style=ThumbStyle())
    assert out.stat().st_size > 10_000  # a real photographic JPEG, not a stub
    info_argv = [
        "ffprobe", "-v", "error", "-show_entries", "stream=width,height,codec_name",
        "-of", "json", str(out),
    ]
    import asyncio as _a
    import json as _json
    proc = await _a.create_subprocess_exec(*info_argv, stdout=_a.subprocess.PIPE)
    raw, _ = await proc.communicate()
    stream = _json.loads(raw)["streams"][0]
    assert (stream["width"], stream["height"]) == (1080, 1920)
    assert stream["codec_name"] == "mjpeg"


@ffmpeg_only
async def test_ffmpeg_measure_audio_and_probe_geometry(tmp_path) -> None:
    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(
        _FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile()
    )
    info = await v.probe(rendered)
    assert (info.width, info.height) == (1080, 1920)
    stats = await v.measure_audio(rendered)
    # the sample's ding is quiet but present: plausible negative dB, max >= mean
    assert -90.0 < stats.mean_volume_db < 0.0
    assert stats.max_volume_db >= stats.mean_volume_db


@ffmpeg_only
async def test_ffmpeg_render_with_mirror_and_sharpen_differs(tmp_path) -> None:
    """Increment 10: the post-processing tail changes the pixels (mirror) while
    geometry/codec stay the Shorts baseline; toggles off -> the plain graph."""
    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

    v = FfmpegVideoProcessor()
    plain = tmp_path / "plain.mp4"
    post = tmp_path / "post.mp4"
    await v.render_clip(
        _FIX / "sample.mp4", plain, start=0.25, end=1.75,
        profile=RenderProfile(mirror=False, sharpen=False),
    )
    await v.render_clip(
        _FIX / "sample.mp4", post, start=0.25, end=1.75, profile=RenderProfile()
    )
    info = await v.probe(post)
    assert (info.width, info.height) == (1080, 1920)
    assert info.video_codec == "h264"
    assert plain.read_bytes() != post.read_bytes()  # mirrored+sharpened pixels


@ffmpeg_only
async def test_ffmpeg_mix_music_ducks_and_covers_the_clip(tmp_path) -> None:
    """Real sidechain mix: output keeps duration/geometry, audio present, and a
    SHORT track loops across the whole clip (aloop/stream_loop path)."""
    import asyncio as _a

    from vpipe.core.ports.video import RenderProfile
    from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

    v = FfmpegVideoProcessor()
    rendered = tmp_path / "r.mp4"
    await v.render_clip(
        _FIX / "sample.mp4", rendered, start=0.25, end=1.75, profile=RenderProfile()
    )
    # 0.4s synthetic track — must loop to cover the ~1.5s clip
    music = tmp_path / "beat.m4a"
    proc = await _a.create_subprocess_exec(
        "ffmpeg", "-y", "-loglevel", "error",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=0.4",
        "-c:a", "aac", str(music),
        stdout=_a.subprocess.PIPE, stderr=_a.subprocess.PIPE,
    )
    await proc.communicate()
    assert proc.returncode == 0

    out = tmp_path / "mixed.mp4"
    await v.mix_music(rendered, out, music=music, music_gain_db=-12.0, duck=True)
    info = await v.probe(out)
    assert info.has_audio is True
    assert abs(info.duration - 1.5) < 0.4        # music loop never extends the clip
    assert (info.width, info.height) == (1080, 1920)
    stats = await v.measure_audio(out)
    assert stats.max_volume_db > -60.0           # audibly non-silent mix
