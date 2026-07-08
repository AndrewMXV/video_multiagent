"""E2E: branding completes (copy-through) when the tenant has no logo asset.

Companion to the branded-path slice, but the logo is deliberately NOT seeded. The
Branding worker probes ``storage.exists("assets/logo.png")``, finds nothing, and
republishes each subtitled clip's bytes verbatim at the ``.branded.mp4`` key WITHOUT
resolving the VIDEO port. Both clips still reach BRANDED and the workflow still
completes at the branding join -- proving the missing-logo copy-through path end to
end, with the same ``{"clip_ids": [...]}`` result shape.
"""
from __future__ import annotations

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus


async def test_branding_copy_through_when_no_logo(slice_env):
    env = slice_env
    # Seed ONLY the source object -- deliberately NO assets/logo.png, so branding
    # takes the copy-through path for every clip.
    await env.put_source_object("media", "library/no-logo.mp4", b"FAKE-VIDEO")

    movie_id = await env.register_movie(source_path="library/no-logo.mp4", title="No Logo")
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=30)

    # VIDEO-less branding still completes the workflow at the branding join, and the
    # result shape is unchanged: still exactly the two clip ids.
    assert state.status is WorkflowStatus.COMPLETED, state
    assert len(state.result["clip_ids"]) == 2

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    prefix = env.render_prefix(await env.get_movie(movie_id))
    assert len(clips) == 2
    # Both clips passed branding via copy-through and continued to APPROVED.
    assert all(c.status is ClipStatus.APPROVED for c in clips)

    # Each .branded.mp4 is byte-for-byte the clip's .sub.mp4 -- the worker republished
    # the subtitled bytes unchanged, never invoking the VIDEO port. (This holds for both
    # the burn-path clip A and the copy-through clip B.)
    for clip in clips:
        sub_bytes = await env.get_object("media", f"{prefix}/{clip.id}.sub.mp4")
        branded_bytes = await env.get_object("media", f"{prefix}/{clip.id}.branded.mp4")
        assert branded_bytes == sub_bytes
        assert clip.branded_bucket == "media"
        assert clip.branded_key == f"{prefix}/{clip.id}.branded.mp4"

    # Both branding tasks SUCCEEDED (copy-through acks cleanly, no DLQ).
    branding_tasks = await env.tasks_for("branding")
    assert len(branding_tasks) == 2
    assert all(t.status is TaskStatus.SUCCEEDED for t in branding_tasks), branding_tasks
    assert await env.dead_tasks() == []
