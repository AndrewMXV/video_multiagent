"""E2E: a terminal subtitle-burn failure on ONE clip is isolated to that clip.

Mirror of ``test_render_isolation`` one stage later. Both clips render fine, so
the render join completes and the subtitle fan-out dispatches one ``subtitle``
task per clip. Clip A [0.0, 16.0) OVERLAPS the fake transcript's speech, so its
worker takes the BURN path and calls the VIDEO port's ``burn_subtitles`` -- which
we monkeypatch to raise a plain ``RuntimeError`` (a TERMINAL failure, NOT a
``RetryableError``). That dead-letters clip A's ONE subtitle task on its very
first attempt (the platform-wide DLQ contract: ``nack(retry_in=None)`` fires
immediately, never re-paying the same terminal failure). It does NOT poison its
sibling: clip B [30.0, 48.0) has no speech overlap, so it takes the COPY-THROUGH
path (``burn_subtitles`` is never invoked for it) and reaches SUBTITLED with its
``.sub.mp4`` object. The subtitle join therefore never reaches its expected count,
so the workflow stays RUNNING (partial success), proven per-clip.

Injection: monkeypatch ``FakeVideoProcessor.burn_subtitles`` (the class, so it
takes effect even though the resolver has cached the instance), keyed on the
rendered ``src`` bytes so only clip A's burn is failed. Clip B never reaches this
code path at all, so it is unaffected by the patch by construction.
"""
from __future__ import annotations

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus
from vpipe.plugins.video_fake import FakeVideoProcessor


async def test_terminal_subtitle_failure_is_isolated_to_one_clip(slice_env, monkeypatch):
    env = slice_env
    await env.put_source_object("media", "library/sub-isolation.mp4", b"FAKE-VIDEO")

    # Terminal burn failure for clip A only. Clip A is the burn-path clip: its
    # render bytes are FAKE-RENDER-0.000-16.000, so we key on that span. Clip B is
    # copy-through and never invokes burn_subtitles, so it can never trip this.
    async def flaky_burn(self, src, dst, *, subtitles):
        if b"0.000-16.000" in src.read_bytes():  # clip A's render
            raise RuntimeError("injected terminal subtitle-burn failure for clip A")
        raise AssertionError("burn_subtitles must only run for the burn-path clip A")

    monkeypatch.setattr(FakeVideoProcessor, "burn_subtitles", flaky_burn)

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "Subtitle Isolation",
            "source_path": "library/sub-isolation.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=30)

    # The subtitle join expected two clip.subtitled events but only ever gets one
    # (clip B's), so the workflow can NEVER complete -- it stays RUNNING.
    assert state.status is WorkflowStatus.RUNNING, state

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    prefix = env.render_prefix(await env.get_movie(movie_id))
    assert len(clips) == 2
    clip_a, clip_b = clips
    assert (clip_a.start_time, clip_b.start_time) == (0.0, 30.0)

    # Both clips rendered (the render stage was never touched): their clean render
    # objects both exist, carrying their distinct canned bytes.
    assert clip_a.render_key == f"{prefix}/{clip_a.id}.mp4"
    assert clip_b.render_key == f"{prefix}/{clip_b.id}.mp4"
    assert await env.get_object("media", f"{prefix}/{clip_a.id}.mp4") == b"FAKE-RENDER-0.000-16.000"
    render_b = await env.get_object("media", f"{prefix}/{clip_b.id}.mp4")
    assert render_b == b"FAKE-RENDER-30.000-48.000"

    # Clip B (copy-through) subtitled cleanly: SUBTITLED, with a .sub.mp4 object
    # that is the render bytes verbatim (no VIDEO port involved).
    assert clip_b.status is ClipStatus.SUBTITLED
    assert clip_b.subtitled_bucket == "media"
    assert clip_b.subtitled_key == f"{prefix}/{clip_b.id}.sub.mp4"
    assert (
        await env.get_object("media", f"{prefix}/{clip_b.id}.sub.mp4")
        == b"FAKE-RENDER-30.000-48.000"
    )

    # Clip A (burn path) never got past the failed burn: it stays RENDERED with its
    # render ref intact, no subtitled ref, and NO .sub.mp4 object was written for it
    # (the burn raised before storage.put). Its render object is untouched.
    assert clip_a.status is ClipStatus.RENDERED
    assert clip_a.subtitled_key is None
    assert clip_a.subtitled_bucket is None
    sub_keys = [k for k in env.render_object_keys() if k.endswith(".sub.mp4")]
    assert sub_keys == [f"{clip_b.id}.sub.mp4"]

    # Exactly one subtitle task dead-lettered -- clip A's -- on its FIRST attempt
    # (terminal errors DLQ immediately, one paid attempt), while clip B's subtitle
    # task SUCCEEDED. The failure is contained to the one clip.
    subtitle_tasks = await env.tasks_for("subtitle")
    assert len(subtitle_tasks) == 2
    dead = [t for t in subtitle_tasks if t.status is TaskStatus.DEAD]
    succeeded = [t for t in subtitle_tasks if t.status is TaskStatus.SUCCEEDED]
    assert len(dead) == 1, subtitle_tasks
    assert len(succeeded) == 1, subtitle_tasks
    assert dead[0].entity_id == str(clip_a.id)
    assert dead[0].attempt == 0  # one attempt: terminal errors do not retry
    assert dead[0].last_error is not None
    assert "injected terminal subtitle-burn failure" in dead[0].last_error
    assert succeeded[0].entity_id == str(clip_b.id)

    # The only dead task in the whole run is that one subtitle task.
    all_dead = await env.dead_tasks()
    assert [t.id for t in all_dead] == [dead[0].id]
