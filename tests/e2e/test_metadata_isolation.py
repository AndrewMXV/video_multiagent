"""E2E: a terminal metadata failure on ONE clip is isolated to that clip.

Per-branch isolation, one stage past ``test_branding_isolation``. Both clips
reach BRANDED (logo seeded -> overlay path), the branding join completes and
the metadata fan-out dispatches one ``metadata`` task per clip. We fail clip
A's thumbnail render with a plain ``RuntimeError`` (TERMINAL, not retryable):
its ONE metadata task dead-letters on the first attempt (the LLM call for A is
paid once and never again). Clip B still reaches READY with persisted SEO
metadata and its ``.thumb.jpg``. The metadata join never completes, so the
workflow stays RUNNING (partial success), proven per-clip.

Discriminator: the worker feeds ``make_thumbnail`` the BRANDED artifact. Clip
A's branded bytes embed its burn-path subtitled prefix (``-FAKE-SUB``); clip
B's embed its copy-through prefix (``-FAKE-RENDER``). Keying on ``FAKE-SUB``
selects exactly clip A; the patch DELEGATES to the real fake for clip B.
"""
from __future__ import annotations

from pathlib import Path

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus
from vpipe.plugins.video_fake import FakeVideoProcessor

_LOGO_BYTES = (Path(__file__).parent.parent / "fixtures" / "logo.png").read_bytes()


async def test_terminal_metadata_failure_is_isolated_to_one_clip(slice_env, monkeypatch):
    env = slice_env
    await env.put_source_object("media", "library/meta-isolation.mp4", b"FAKE-VIDEO")
    await env.put_source_object("media", "assets/logo.png", _LOGO_BYTES)

    original = FakeVideoProcessor.make_thumbnail

    async def flaky_thumbnail(self, src, dst, *, title_text, style):
        if b"FAKE-SUB" in src.read_bytes():  # clip A's branded artifact
            raise RuntimeError("injected terminal thumbnail failure for clip A")
        await original(self, src, dst, title_text=title_text, style=style)

    monkeypatch.setattr(FakeVideoProcessor, "make_thumbnail", flaky_thumbnail)

    movie_id = await env.register_movie(
        source_path="library/meta-isolation.mp4", title="Metadata Isolation"
    )
    workflow_id = f"movie:{movie_id}"
    state = await env.pump(workflow_id, max_iterations=30)

    # The metadata join expected two clip.ready events but only ever gets one,
    # so the workflow can NEVER complete -- it stays RUNNING (partial success).
    assert state.status is WorkflowStatus.RUNNING, state

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    prefix = env.render_prefix(await env.get_movie(movie_id))
    assert len(clips) == 2
    clip_a, clip_b = clips

    # Clip B is fully READY: SEO metadata persisted + thumbnail object present.
    assert clip_b.status is ClipStatus.READY
    assert clip_b.seo_title and clip_b.hashtags
    assert clip_b.thumb_key == f"{prefix}/{clip_b.id}.thumb.jpg"
    assert await env.get_object("media", clip_b.thumb_key)

    # Clip A stays BRANDED: no metadata columns, no thumbnail object written.
    assert clip_a.status is ClipStatus.BRANDED
    assert clip_a.seo_title is None and clip_a.thumb_key is None
    thumb_keys = [k for k in env.render_object_keys() if k.endswith(".thumb.jpg")]
    assert thumb_keys == [f"{clip_b.id}.thumb.jpg"]

    # Exactly ONE metadata task dead-lettered (clip A's) on its FIRST attempt;
    # clip B's metadata task succeeded.
    metadata_tasks = await env.tasks_for("metadata")
    assert len(metadata_tasks) == 2
    dead = [t for t in metadata_tasks if t.status is TaskStatus.DEAD]
    succeeded = [t for t in metadata_tasks if t.status is TaskStatus.SUCCEEDED]
    assert len(dead) == 1 and dead[0].attempt == 0
    assert len(succeeded) == 1
    # no OTHER worker was collaterally dead-lettered
    assert [t.status for t in await env.dead_tasks()] == [TaskStatus.DEAD]
