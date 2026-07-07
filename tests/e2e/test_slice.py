"""End-to-end vertical slice: POST /movies -> pump -> ANALYZED movie + 2 DISCOVERED clips."""
from vpipe.contexts.clips.domain import ClipStatus
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus


async def test_slice_movie_to_clips_end_to_end(slice_env):
    env = slice_env

    # Seed the source object so library_scanner/transcription can storage.get it
    # (the FAKE video/stt providers ignore the bytes, but the object must exist).
    await env.put_source_object("media", "library/the-pump.mp4", b"FAKE-VIDEO")

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "The Pump",
            "source_path": "library/the-pump.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    state = await env.pump(workflow_id, max_iterations=30)

    # workflow reached the terminal Complete with the two clip ids (D4 join)
    assert state.status is WorkflowStatus.COMPLETED, state
    assert len(state.result["clip_ids"]) == 2

    # movie advanced REGISTERED -> SCANNED -> TRANSCRIBED -> ANALYZED
    movie = await env.get_movie(movie_id)
    assert movie is not None
    assert movie.status is MovieStatus.ANALYZED

    # the transcription stage ran: a TranscriptRecord + transcript object exist
    assert await env.transcript_record_exists(movie_id)
    assert await env.get_object("media", f"transcripts/{movie_id}.json")

    # exactly two clips discovered, carrying the FakeLlm-derived enrichment end
    # to end (viral_score/emotion/transcript survive LLM -> validate_candidates
    # -> DiscoverClips -> Clip persistence, unmangled).
    clips = sorted(await env.list_clips(movie_id), key=lambda c: c.start_time)
    assert len(clips) == 2
    assert all(c.status is ClipStatus.DISCOVERED for c in clips)
    assert [(c.start_time, c.end_time) for c in clips] == [(0.0, 16.0), (30.0, 48.0)]
    assert clips[0].viral_score == 0.9 and clips[0].emotion == "joy"
    assert clips[0].transcript == "This is a fake transcript. It is deterministic for tests."
    assert clips[1].viral_score == 0.7 and clips[1].emotion == "surprise"
    assert clips[1].transcript is None  # no overlapping segments -> excerpt "" -> None

    # movie.analyzed v2 observability landed on the aggregate (movie.meta).
    assert movie.meta["analysis"]["reasons"]

    # every dispatched task succeeded (commit-before-ack, no DLQ)
    statuses = await env.task_statuses()
    assert len(statuses) >= 4  # library_scanner, transcription, movie_analysis, clip_discovery
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses

    # D3: exactly ONE correlation_id threads every outbox row of the run
    # (movie.added, movie.scanned, transcript.generated, movie.analyzed, 2x clip.discovered).
    correlations = await env.outbox_correlations()
    assert len(correlations) == 1, correlations
