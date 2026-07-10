"""E2E: the music bed reaches the branded artifact through the WHOLE stack.

Companion to the no-logo slice: no logo is seeded (pass-through there) but ONE
music track IS, so the Branding worker lists ``assets/music/``, picks the track
deterministically from each clip id, and the fake VIDEO port stamps its
``FAKE-MUSIC-<track-digest>-`` marker over the subtitled bytes. Proves the
increment-10 wiring end to end: config default (music on) -> composition ->
worker -> storage listing (tenant-scoped) -> mix -> ``.branded.mp4``.
"""
from __future__ import annotations

import hashlib

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.workflow import WorkflowStatus

_TRACK_DIGEST = hashlib.sha1(b"beat.mp3").hexdigest()[:8].encode()


async def test_branding_mixes_seeded_music_into_the_final(slice_env):
    env = slice_env
    await env.put_source_object("media", "library/with-music.mp4", b"FAKE-VIDEO")
    # ONE no-copyright track; with a single track every clip picks it.
    await env.put_source_object("media", "assets/music/beat.mp3", b"FAKE-MP3")

    movie_id = await env.register_movie(
        source_path="library/with-music.mp4", title="With Music"
    )
    state = await env.pump(f"movie:{movie_id}", max_iterations=30)
    assert state.status is WorkflowStatus.COMPLETED, state

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    prefix = env.render_prefix(await env.get_movie(movie_id))
    assert len(clips) == 2 and all(c.status is ClipStatus.APPROVED for c in clips)

    for clip in clips:
        sub_bytes = await env.get_object("media", f"{prefix}/{clip.id}.sub.mp4")
        branded = await env.get_object("media", f"{prefix}/{clip.id}.branded.mp4")
        # music pass applied over the (logo-less) subtitled bytes
        assert branded == b"FAKE-MUSIC-" + _TRACK_DIGEST + b"-" + sub_bytes[:16]

    assert await env.dead_tasks() == []
