"""E2E: a QA rejection is an OUTCOME — the workflow still COMPLETES.

THE key semantic of increment 8: ``clip.checked`` fires for BOTH verdicts, so
the QA join never starves. Clip A's audio is made silent (a technical check
failure -> REJECTED with reasons, the paid moderation call short-circuited);
clip B passes -> APPROVED. The workflow COMPLETES with the honest funnel
(2 discovered -> 1 approved), unlike the DEAD postures where a branch starves
the join and the workflow stays RUNNING.

Injection: patch ``FakeVideoProcessor.measure_audio`` to return silence for
clip A's branded artifact only (keyed on the burn-path marker ``FAKE-SUB`` in
the src bytes — clip A is the only burn-path clip; clip B's chain is
copy-through all the way, so its bytes carry ``FAKE-RENDER``).
"""
from __future__ import annotations

from pathlib import Path

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.video import AudioStats
from vpipe.core.ports.workflow import WorkflowStatus
from vpipe.plugins.video_fake import FakeVideoProcessor

_LOGO_BYTES = (Path(__file__).parent.parent / "fixtures" / "logo.png").read_bytes()


async def test_qa_rejection_completes_workflow_with_honest_funnel(slice_env, monkeypatch):
    env = slice_env
    await env.put_source_object("media", "library/qa-reject.mp4", b"FAKE-VIDEO")
    await env.put_source_object("media", "assets/logo.png", _LOGO_BYTES)

    original = FakeVideoProcessor.measure_audio

    async def selective_silence(self, src):
        if b"FAKE-SUB" in Path(src).read_bytes():  # noqa: ASYNC240 - tiny fake file
            return AudioStats(mean_volume_db=-72.0, max_volume_db=-60.0)
        return await original(self, src)

    monkeypatch.setattr(FakeVideoProcessor, "measure_audio", selective_silence)

    movie_id = await env.register_movie(
        source_path="library/qa-reject.mp4", title="QA Rejection"
    )
    workflow_id = f"movie:{movie_id}"
    state = await env.pump(workflow_id, max_iterations=40)

    # THE point: a rejection advances the join — the workflow COMPLETES.
    assert state.status is WorkflowStatus.COMPLETED, state

    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    assert len(clips) == 2
    clip_a, clip_b = clips

    assert clip_a.status is ClipStatus.REJECTED
    assert any("audio_silence" in r for r in clip_a.qa_reasons)
    assert clip_b.status is ClipStatus.APPROVED
    assert clip_b.qa_reasons == []

    # Both qa tasks SUCCEEDED (a verdict is an outcome, not an error) — no DLQ.
    qa_tasks = await env.tasks_for("qa")
    assert len(qa_tasks) == 2
    assert all(t.status is TaskStatus.SUCCEEDED for t in qa_tasks), qa_tasks
    assert await env.dead_tasks() == []

    # The audit trail carries one verdict per clip.
    events = await env.compliance_events()
    kinds = sorted(e.event_type for e in events)
    assert kinds == ["qa.approved", "qa.rejected"]
    rejected = next(e for e in events if e.event_type == "qa.rejected")
    assert rejected.entity_id == str(clip_a.id)
    assert any(not c["passed"] and c["name"] == "audio_silence"
               for c in rejected.details["checks"])
