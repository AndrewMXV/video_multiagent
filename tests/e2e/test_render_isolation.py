"""E2E: a terminal render failure on ONE clip is isolated to that clip.

Spec decision #5 (DEAD-render posture): the VideoCutter renders each discovered
clip as its own fan-out branch/task. A TERMINAL failure (a plain ``RuntimeError``
from the VIDEO provider -- NOT a ``RetryableError``) dead-letters that ONE task
on its very first attempt (the platform-wide DLQ contract: ``nack(retry_in=None)``
fires immediately, never re-paying the same terminal failure up to
``max_retries``). It does NOT poison its sibling: the other clip still renders to
a real object. The render join therefore never reaches its expected count, so the
workflow stays RUNNING (never COMPLETED) -- exactly the "partial success" posture,
proven per-clip.

Injection: monkeypatch ``FakeVideoProcessor.render_clip`` (the class, so it takes
effect even though the resolver has already cached the instance) to raise for
clip A only, keyed on its ``start`` (0.0). Clip B (start 30.0) renders normally.
"""
from __future__ import annotations

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus
from vpipe.plugins.video_fake import FakeVideoProcessor


async def test_terminal_render_failure_is_isolated_to_one_clip(slice_env, monkeypatch):
    env = slice_env
    await env.put_source_object("media", "library/isolation.mp4", b"FAKE-VIDEO")

    # Terminal failure for clip A (the [0.0, 16.0) span) only; clip B renders fine.
    original = FakeVideoProcessor.render_clip

    async def flaky_render(self, src, dst, *, start, end, profile):
        if start == 0.0:  # clip A
            raise RuntimeError("injected terminal render failure for clip A")
        await original(self, src, dst, start=start, end=end, profile=profile)

    monkeypatch.setattr(FakeVideoProcessor, "render_clip", flaky_render)

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "Isolation",
            "source_path": "library/isolation.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=30)

    # The render join expected two clip.rendered events but only ever gets one, so
    # the workflow can NEVER complete -- it stays RUNNING (partial success).
    assert state.status is WorkflowStatus.RUNNING, state

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    prefix = env.render_prefix(await env.get_movie(movie_id))
    assert len(clips) == 2
    clip_a, clip_b = clips

    # Clip B rendered to a real object carrying its distinct canned bytes.
    assert clip_b.status is ClipStatus.RENDERED
    assert clip_b.render_bucket == "media"
    assert clip_b.render_key == f"{prefix}/{clip_b.id}.mp4"
    assert (
        await env.get_object("media", f"{prefix}/{clip_b.id}.mp4")
        == b"FAKE-RENDER-30.000-48.000"
    )

    # Clip A never rendered: it stays DISCOVERED with no render ref, and no object
    # was written for it (only clip B's render exists in storage).
    assert clip_a.status is ClipStatus.DISCOVERED
    assert clip_a.render_key is None
    assert clip_a.render_bucket is None
    assert env.render_object_keys() == [f"{clip_b.id}.mp4"]

    # Exactly one video_cutter task dead-lettered -- clip A's -- on its FIRST
    # attempt (terminal errors DLQ immediately, one paid attempt), while clip B's
    # task SUCCEEDED. The failure is contained to the one clip.
    cutter_tasks = await env.tasks_for("video_cutter")
    assert len(cutter_tasks) == 2
    dead = [t for t in cutter_tasks if t.status is TaskStatus.DEAD]
    succeeded = [t for t in cutter_tasks if t.status is TaskStatus.SUCCEEDED]
    assert len(dead) == 1, cutter_tasks
    assert len(succeeded) == 1, cutter_tasks
    assert dead[0].entity_id == str(clip_a.id)
    assert dead[0].attempt == 0  # one attempt: terminal errors do not retry
    assert dead[0].last_error is not None
    assert "injected terminal render failure" in dead[0].last_error

    # The only dead task in the whole run is that one render task.
    all_dead = await env.dead_tasks()
    assert [t.id for t in all_dead] == [dead[0].id]
