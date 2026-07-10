"""Unit tests for the pure deterministic music-track picker."""
from __future__ import annotations

from vpipe.contexts.clips.music import pick_music_track

_TRACKS = ["assets/music/c.mp3", "assets/music/a.mp3", "assets/music/b.m4a"]


def test_empty_library_returns_none() -> None:
    assert pick_music_track("clip-1", []) is None


def test_pick_is_deterministic_for_a_clip() -> None:
    first = pick_music_track("clip-1", _TRACKS)
    assert all(pick_music_track("clip-1", _TRACKS) == first for _ in range(10))


def test_pick_ignores_listing_order() -> None:
    assert pick_music_track("clip-1", _TRACKS) == pick_music_track(
        "clip-1", list(reversed(_TRACKS))
    )


def test_picks_spread_across_the_library() -> None:
    picks = {pick_music_track(f"clip-{i}", _TRACKS) for i in range(50)}
    assert picks == set(_TRACKS)          # 50 clips over 3 tracks hit them all


def test_single_track_always_wins() -> None:
    assert pick_music_track("anything", ["assets/music/only.mp3"]) == "assets/music/only.mp3"
