"""E2E: a terminal branding failure on ONE clip is isolated to that clip.

Per-branch isolation, a mirror of ``test_render_isolation`` one stage later. Both
clips render and subtitle fine, so the subtitle join completes and the branding
fan-out dispatches one ``branding`` task per clip. The logo IS seeded, so BOTH clips
take the OVERLAY path and both invoke the VIDEO port's ``overlay_logo`` -- so the
patched function must DELEGATE to the real overlay for clip B (any hard fallback would
wrongly DLQ clip B's legitimate branding). We fail only clip A's overlay with a plain
``RuntimeError`` (a TERMINAL failure, NOT a ``RetryableError``), which dead-letters clip
A's ONE branding task on its very first attempt (the platform-wide DLQ contract:
``nack(retry_in=None)`` fires immediately, never re-paying the same terminal failure).
It does NOT poison its sibling: clip B still reaches BRANDED with its ``.branded.mp4``
object. The branding join therefore never reaches its expected count, so the workflow
stays RUNNING (partial success), proven per-clip.

Injection: monkeypatch ``FakeVideoProcessor.overlay_logo`` (the class, so it takes
effect even though the resolver has cached the instance), keyed on the subtitled ``src``
bytes. Clip A is the only BURN-path clip, so its ``.sub.mp4`` (this worker's ``src``)
starts with ``b"FAKE-SUB-"``; clip B's copy-through ``.sub.mp4`` is
``b"FAKE-RENDER-30.000-60.000"``. That is the robust discriminator -- do NOT key on
``b"0.000-30.000"``: the burn fake keeps only ``src_bytes[:16] == b"FAKE-RENDER-0.00"``,
so that substring never survives into clip A's subtitled bytes.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus
from vpipe.plugins.video_fake import FakeVideoProcessor

# The committed logo fixture, seeded so BOTH clips take the overlay path.
_LOGO_BYTES = (Path(__file__).parent.parent / "fixtures" / "logo.png").read_bytes()


async def test_terminal_branding_failure_is_isolated_to_one_clip(slice_env, monkeypatch):
    env = slice_env
    await env.put_source_object("media", "library/brand-isolation.mp4", b"FAKE-VIDEO")
    # Seed the logo so BOTH clips take the overlay path (and both invoke overlay_logo).
    await env.put_source_object("media", "assets/logo.png", _LOGO_BYTES)

    # Terminal overlay failure for clip A only. Clip A is the burn-path clip, so its
    # subtitled bytes (this worker's src) start with b"FAKE-SUB-"; clip B's copy-through
    # .sub.mp4 is b"FAKE-RENDER-30.000-60.000", so we DELEGATE to the real overlay for it.
    original = FakeVideoProcessor.overlay_logo

    async def flaky_overlay(self, src, dst, *, logo, profile):
        if b"FAKE-SUB-" in src.read_bytes():  # clip A's subtitled render
            raise RuntimeError("injected terminal overlay failure for clip A")
        await original(self, src, dst, logo=logo, profile=profile)  # clip B brands correctly

    monkeypatch.setattr(FakeVideoProcessor, "overlay_logo", flaky_overlay)

    movie_id = await env.register_movie(
        source_path="library/brand-isolation.mp4", title="Branding Isolation"
    )
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=30)

    # The branding join expected two clip.branded events but only ever gets one (clip
    # B's), so the workflow can NEVER complete -- it stays RUNNING (partial success).
    assert state.status is WorkflowStatus.RUNNING, state

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    prefix = env.render_prefix(await env.get_movie(movie_id))
    assert len(clips) == 2
    clip_a, clip_b = clips
    assert (clip_a.start_time, clip_b.start_time) == (0.0, 30.0)

    # Both clips subtitled (the subtitle stage was never touched): their .sub.mp4
    # objects both exist.
    assert clip_a.subtitled_key == f"{prefix}/{clip_a.id}.sub.mp4"
    assert clip_b.subtitled_key == f"{prefix}/{clip_b.id}.sub.mp4"

    # Clip B branded cleanly (overlay path): BRANDED, with a .branded.mp4 object that is
    # the fake overlay of the logo onto its subtitled bytes -- derived independently.
    assert clip_b.status is ClipStatus.BRANDED
    assert clip_b.branded_bucket == "media"
    assert clip_b.branded_key == f"{prefix}/{clip_b.id}.branded.mp4"
    sub_b = await env.get_object("media", f"{prefix}/{clip_b.id}.sub.mp4")
    logo_digest = hashlib.sha1(_LOGO_BYTES).hexdigest()[:8].encode()
    assert (
        await env.get_object("media", f"{prefix}/{clip_b.id}.branded.mp4")
        == b"FAKE-BRAND-" + logo_digest + b"-" + sub_b[:16]
    )

    # Clip A (overlay failed) never got past the failed overlay: it stays SUBTITLED with
    # its subtitled ref intact, no branded ref, and NO .branded.mp4 object was written
    # for it (the overlay raised before storage.put). Its .sub.mp4 is untouched.
    assert clip_a.status is ClipStatus.SUBTITLED
    assert clip_a.branded_key is None
    assert clip_a.branded_bucket is None
    branded_keys = [k for k in env.render_object_keys() if k.endswith(".branded.mp4")]
    assert branded_keys == [f"{clip_b.id}.branded.mp4"]

    # Exactly one branding task dead-lettered -- clip A's -- on its FIRST attempt
    # (terminal errors DLQ immediately, one paid attempt), while clip B's branding task
    # SUCCEEDED. The failure is contained to the one clip.
    branding_tasks = await env.tasks_for("branding")
    assert len(branding_tasks) == 2
    dead = [t for t in branding_tasks if t.status is TaskStatus.DEAD]
    succeeded = [t for t in branding_tasks if t.status is TaskStatus.SUCCEEDED]
    assert len(dead) == 1, branding_tasks
    assert len(succeeded) == 1, branding_tasks
    assert dead[0].entity_id == str(clip_a.id)
    assert dead[0].attempt == 0  # one attempt: terminal errors do not retry
    assert dead[0].last_error is not None
    assert "injected terminal overlay failure" in dead[0].last_error
    assert succeeded[0].entity_id == str(clip_b.id)

    # The only dead task in the whole run is that one branding task.
    all_dead = await env.dead_tasks()
    assert [t.id for t in all_dead] == [dead[0].id]
