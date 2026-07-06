"""Crash between commit and ack must be a no-op on redelivery (processed_tasks dedup)."""
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus


async def test_crash_between_commit_and_ack_is_idempotent(slice_env, monkeypatch):
    env = slice_env
    # Seed the source object so the pipeline can run start-to-finish before the
    # injected crash (library_scanner/transcription storage.get the source).
    await env.put_source_object("media", "library/crash-test.mp4", b"FAKE-VIDEO")
    # Fail queue.ack exactly once, for the clip_discovery task, AFTER the runner has
    # already committed clips + outbox + processed-marker but BEFORE the ack lands.
    env.inject_ack_crash(monkeypatch, worker="clip_discovery")

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "Crash Test",
            "source_path": "library/crash-test.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=60)

    assert env.crash_fired(), "expected the injected clip_discovery ack crash to fire"
    assert state.status is WorkflowStatus.COMPLETED, state

    # Redelivery hit the dedup path -> EXACTLY two clips, never four.
    clips = await env.list_clips(movie_id)
    assert len(clips) == 2

    # The redelivered clip_discovery task is acked on the dedup path -> all SUCCEEDED.
    statuses = await env.task_statuses()
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses
