from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.video import RenderProfile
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


@pytest.mark.asyncio
async def test_fake_render_clip_writes_distinct_bytes(tmp_path: Path) -> None:
    v = FakeVideoProcessor()
    a, b = tmp_path / "a.mp4", tmp_path / "b.mp4"
    await v.render_clip(tmp_path / "src.mp4", a, start=0.0, end=16.0, profile=RenderProfile())
    await v.render_clip(tmp_path / "src.mp4", b, start=30.0, end=48.0, profile=RenderProfile())
    assert a.read_bytes() and b.read_bytes()
    assert a.read_bytes() != b.read_bytes()  # content varies by (start, end)


@pytest.mark.asyncio
async def test_fake_burn_subtitles_derives_from_src_and_ass(tmp_path: Path) -> None:
    import hashlib
    v = FakeVideoProcessor()
    src = tmp_path / "in.mp4"
    src.write_bytes(b"RENDERED-CLIP-BYTES-0123456789")
    ass = tmp_path / "c.ass"
    ass.write_text("[Script Info]\nDialogue: hi")
    out = tmp_path / "out.mp4"
    await v.burn_subtitles(src, out, subtitles=ass)
    expected = (
        b"FAKE-SUB-"
        + hashlib.sha1(ass.read_bytes()).hexdigest()[:8].encode()
        + b"-" + src.read_bytes()[:16]
    )
    assert out.read_bytes() == expected
    # different ASS -> different bytes
    ass.write_text("[Script Info]\nDialogue: other")
    await v.burn_subtitles(src, out, subtitles=ass)
    assert out.read_bytes() != expected


@pytest.mark.asyncio
async def test_fake_overlay_logo_derives_from_src_and_logo(tmp_path: Path) -> None:
    import hashlib

    from vpipe.core.ports.video import BrandProfile
    v = FakeVideoProcessor()
    src = tmp_path / "in.mp4"
    src.write_bytes(b"SUBTITLED-CLIP-BYTES-0123456789")
    logo = tmp_path / "logo.png"
    logo.write_bytes(b"\x89PNG-fake-logo-A")
    out = tmp_path / "out.mp4"
    await v.overlay_logo(src, out, logo=logo, profile=BrandProfile())
    expected = (
        b"FAKE-BRAND-"
        + hashlib.sha1(logo.read_bytes()).hexdigest()[:8].encode()
        + b"-" + src.read_bytes()[:16]
    )
    assert out.read_bytes() == expected
    # a different logo -> different bytes
    logo.write_bytes(b"\x89PNG-fake-logo-B")
    await v.overlay_logo(src, out, logo=logo, profile=BrandProfile())
    assert out.read_bytes() != expected


def test_brand_profile_defaults() -> None:
    from vpipe.core.ports.video import BrandProfile
    p = BrandProfile()
    assert (p.logo_key, p.logo_width_px, p.margin_px, p.opacity) == (
        "assets/logo.png", 200, 48, 0.7,
    )
    with pytest.raises((AttributeError, TypeError)):
        p.opacity = 0.1  # type: ignore[misc]


def test_render_profile_defaults_are_shorts_baseline() -> None:
    p = RenderProfile()
    assert (p.width, p.height, p.video_codec, p.crf) == (1080, 1920, "libx264", 23)
    # increment 10 post-processing is ON by default (user decision)
    assert (p.mirror, p.sharpen) == (True, True)
    with pytest.raises((AttributeError, TypeError)):
        p.width = 720  # type: ignore[misc]


@pytest.mark.asyncio
async def test_fake_mix_music_derives_from_track_and_src(tmp_path: Path) -> None:
    import hashlib
    v = FakeVideoProcessor()
    src = tmp_path / "src.mp4"
    src.write_bytes(b"FAKE-BRANDED-INPUT-BYTES")
    music = tmp_path / "beat.mp3"
    music.write_bytes(b"MP3")
    out = tmp_path / "out.mp4"
    await v.mix_music(src, out, music=music, music_gain_db=-12.0, duck=True)
    digest = hashlib.sha1(b"beat.mp3").hexdigest()[:8].encode()
    assert out.read_bytes() == b"FAKE-MUSIC-" + digest + b"-" + src.read_bytes()[:16]


def test_factories_declare_kind_and_name() -> None:
    assert FakeVideoFactory.kind is ProviderKind.VIDEO and FakeVideoFactory.name == "fake"
    assert FakeSttFactory.kind is ProviderKind.STT and FakeSttFactory.name == "fake"
    v_factory = FakeVideoFactory()
    v_instance = v_factory.create(FakeVideoFactory.config_model())
    assert isinstance(v_instance, FakeVideoProcessor)
    s_factory = FakeSttFactory()
    s_instance = s_factory.create(FakeSttFactory.config_model())
    assert isinstance(s_instance, FakeSttProvider)


async def test_fake_make_thumbnail_derives_from_title_and_src(tmp_path: Path) -> None:
    import hashlib

    from vpipe.core.ports.video import ThumbStyle

    v = FakeVideoProcessor()
    src = tmp_path / "in.mp4"
    src.write_bytes(b"BRANDED-CLIP-BYTES-0123456789")
    title = tmp_path / "title.txt"
    title.write_text("LINE ONE\nLINE TWO", encoding="utf-8")
    out = tmp_path / "thumb.jpg"
    await v.make_thumbnail(src, out, title_text=title, style=ThumbStyle())
    expected = (
        b"FAKE-THUMB-"
        + hashlib.sha1(title.read_bytes()).hexdigest()[:8].encode()
        + b"-" + src.read_bytes()[:16]
    )
    assert out.read_bytes() == expected
    title.write_text("OTHER", encoding="utf-8")
    await v.make_thumbnail(src, out, title_text=title, style=ThumbStyle())
    assert out.read_bytes() != expected


async def test_fake_probe_reports_shorts_geometry(tmp_path: Path) -> None:
    v = FakeVideoProcessor()
    info = await v.probe(tmp_path / "any.mp4")
    assert (info.width, info.height) == (1080, 1920)


async def test_fake_measure_audio_is_voiced(tmp_path: Path) -> None:
    from vpipe.core.ports.video import AudioStats

    v = FakeVideoProcessor()
    stats = await v.measure_audio(tmp_path / "any.mp4")
    assert isinstance(stats, AudioStats)
    assert stats.mean_volume_db == -18.0 and stats.max_volume_db == -5.0
