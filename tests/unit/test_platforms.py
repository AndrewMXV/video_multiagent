"""Unit tests for multi-platform resolution + publisher registry (increment 13)."""
from __future__ import annotations

from vpipe.composition.platforms import build_publishers, resolve_platforms
from vpipe.core.config import PlatformSettings, Settings
from vpipe.plugins.publisher_dryrun import DryRunPublisher


def test_default_synthesizes_single_youtube_from_legacy_sections() -> None:
    s = Settings()  # no platforms configured
    s.publisher.provider = "fake"
    s.scheduler.daily_cap = 4
    platforms = resolve_platforms(s)
    assert [p.name for p in platforms] == ["youtube"]
    assert platforms[0].provider == "fake" and platforms[0].daily_cap == 4


def test_explicit_platforms_filter_disabled() -> None:
    s = Settings()
    s.platforms = [
        PlatformSettings(name="youtube", provider="fake"),
        PlatformSettings(name="tiktok", provider="dryrun", enabled=False),
        PlatformSettings(name="preview", provider="dryrun"),
    ]
    assert [p.name for p in resolve_platforms(s)] == ["youtube", "preview"]


async def test_build_publishers_maps_names_to_adapters() -> None:
    s = Settings()
    s.platforms = [
        PlatformSettings(name="youtube", provider="fake"),
        PlatformSettings(name="preview", provider="dryrun"),
    ]
    pubs = build_publishers(s)
    assert set(pubs) == {"youtube", "preview"}
    assert isinstance(pubs["preview"], DryRunPublisher)


async def test_dryrun_publisher_is_deterministic_and_offline(tmp_path) -> None:
    pub = DryRunPublisher(platform="preview")
    video = tmp_path / "v.mp4"
    video.write_bytes(b"x")
    r1 = await pub.upload_video(video, title="T", description="d", tags=[],
                               privacy="private", language="en")
    r2 = await pub.upload_video(video, title="T", description="d", tags=[],
                               privacy="private", language="en")
    assert r1.video_id == r2.video_id                 # deterministic (retry-safe)
    assert r1.upload_status == "uploaded"
    assert "preview.example" in r1.url
