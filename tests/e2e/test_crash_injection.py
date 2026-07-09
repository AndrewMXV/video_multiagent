"""Crash between commit and ack must be a no-op on redelivery (processed_tasks dedup)."""
from vpipe.contexts.clips.domain import ClipStatus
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

    # Redelivery hit the dedup path -> EXACTLY two clips, never four, and the
    # FakeLlm-derived enrichment is intact (proves the dedup replay never
    # re-derives/duplicates the enriched spans either).
    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    assert len(clips) == 2
    assert [(c.start_time, c.end_time) for c in clips] == [(0.0, 30.0), (30.0, 60.0)]
    assert clips[0].viral_score == 0.9 and clips[0].emotion == "joy"
    assert clips[1].viral_score == 0.7 and clips[1].emotion == "surprise"

    # The clip_discovery redelivery dedup did not stall the render join, the subtitle
    # fan-out it feeds, OR the branding fan-out beyond that: both clips flowed all the
    # way to APPROVED (render -> subtitle -> branding -> metadata -> qa).
    assert all(c.status is ClipStatus.APPROVED for c in clips)

    # render_object_keys() returns .mp4 (clean render + .sub/.branded siblings)
    # AND .thumb.jpg names; split by suffix to assert exactly-once per stage.
    all_keys = env.render_object_keys()
    branded_keys = [k for k in all_keys if k.endswith(".branded.mp4")]
    sub_keys = [k for k in all_keys if k.endswith(".sub.mp4")]
    render_keys = [
        k for k in all_keys
        if k.endswith(".mp4")
        and not k.endswith(".sub.mp4") and not k.endswith(".branded.mp4")
    ]

    # The render fan-out produced EXACTLY two render objects -- one per clip, never
    # a duplicate render on any redelivery.
    assert render_keys == sorted(f"{c.id}.mp4" for c in clips)
    assert len(render_keys) == 2

    # Exactly-once subtitling too: EXACTLY one .sub.mp4 per clip, never a duplicate
    # burn on any redelivery of a subtitle task.
    assert sub_keys == sorted(f"{c.id}.sub.mp4" for c in clips)
    assert len(sub_keys) == 2

    # Exactly-once branding: EXACTLY one .branded.mp4 per clip, never a duplicate
    # overlay/copy-through on any redelivery of a branding task.
    assert branded_keys == sorted(f"{c.id}.branded.mp4" for c in clips)
    assert len(branded_keys) == 2
    # exactly ONE thumbnail per clip: no duplicate metadata run on redelivery
    thumb_keys = [k for k in all_keys if k.endswith(".thumb.jpg")]
    assert thumb_keys == sorted(f"{c.id}.thumb.jpg" for c in clips)
    assert len(thumb_keys) == 2
    # exactly ONE compliance verdict per clip: no duplicate QA on redelivery
    compliance = await env.compliance_events()
    assert len(compliance) == 2
    assert all(c.event_type == "qa.approved" for c in compliance)

    # The redelivered clip_discovery task is acked on the dedup path -> all SUCCEEDED.
    statuses = await env.task_statuses()
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses
