"""Pure music-track selection for the branding stage.

Deterministic by design (user decision, increment 10): a worker RETRY must
pick the SAME track (idempotent output bytes), while different clips of one
movie spread across the library. Pure: stdlib only.
"""
from __future__ import annotations

import hashlib
from collections.abc import Sequence


def pick_music_track(clip_id: str, tracks: Sequence[str]) -> str | None:
    """Return the track key for this clip, or ``None`` when there are none.

    The pick hashes ``clip_id`` over the SORTED track list, so it is stable
    under storage listing order and under retries.
    """
    if not tracks:
        return None
    ordered = sorted(tracks)
    digest = hashlib.sha1(clip_id.encode("utf-8")).digest()
    return ordered[int.from_bytes(digest[:4], "big") % len(ordered)]
