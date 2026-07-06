"""End-to-end vertical slice: POST /movies -> pump -> ANALYZED movie + 2 DISCOVERED clips."""
from vpipe.contexts.clips.domain import ClipStatus
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus


async def test_slice_movie_to_clips_end_to_end(slice_env):
    env = slice_env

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

    # movie advanced REGISTERED -> SCANNED -> ANALYZED
    movie = await env.get_movie(movie_id)
    assert movie is not None
    assert movie.status is MovieStatus.ANALYZED

    # exactly two clips discovered (spans [10,25] and [60,78] from the stub analysis)
    clips = await env.list_clips(movie_id)
    assert len(clips) == 2
    assert all(c.status is ClipStatus.DISCOVERED for c in clips)

    # every dispatched task succeeded (commit-before-ack, no DLQ)
    statuses = await env.task_statuses()
    assert len(statuses) >= 3  # library_scanner, movie_analysis, clip_discovery
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses

    # D3: exactly ONE correlation_id threads every outbox row of the run
    # (movie.added, movie.scanned, movie.analyzed, 2x clip.discovered).
    correlations = await env.outbox_correlations()
    assert len(correlations) == 1, correlations
