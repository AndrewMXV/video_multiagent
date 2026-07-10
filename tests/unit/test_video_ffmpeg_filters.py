"""Unit tests for the ffmpeg render-filter construction (pure strings, no ffmpeg)."""
from __future__ import annotations

from vpipe.core.ports.video import RenderProfile
from vpipe.plugins.video_ffmpeg import FfmpegVideoProcessor

_filter = FfmpegVideoProcessor._render_filter


def test_defaults_apply_mirror_and_sharpen_after_the_compose() -> None:
    graph = _filter(RenderProfile())
    assert "overlay=(W-w)/2:(H-h)/2" in graph
    # post-processing appended AFTER the blur-pad compose, in order
    tail = graph.split("overlay=(W-w)/2:(H-h)/2", 1)[1]
    assert tail.startswith(",hflip")
    assert "unsharp=" in tail and "eq=contrast=" in tail


def test_mirror_off_drops_hflip_only() -> None:
    graph = _filter(RenderProfile(mirror=False))
    assert "hflip" not in graph
    assert "unsharp=" in graph


def test_sharpen_off_drops_unsharp_eq_only() -> None:
    graph = _filter(RenderProfile(sharpen=False))
    assert "hflip" in graph
    assert "unsharp=" not in graph and "eq=contrast=" not in graph


def test_both_off_restores_the_pre_increment_10_graph() -> None:
    graph = _filter(RenderProfile(mirror=False, sharpen=False))
    assert graph.endswith("overlay=(W-w)/2:(H-h)/2")
