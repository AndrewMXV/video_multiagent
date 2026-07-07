"""End-to-end vertical slice: POST /movies -> pump -> ANALYZED movie + 2 DISCOVERED clips."""
import hashlib

from vpipe.contexts.clips.domain import ClipStatus
from vpipe.contexts.clips.subtitles import SubtitleStyle, build_ass
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.ports.stt import TranscriptSegment
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus

# The FakeSttProvider's canned transcript (see plugins/stt_fake.py): two phrases
# in [0.0, 4.0). Reconstructed here so the test derives the expected burned-in
# subtitle bytes INDEPENDENTLY of the worker, rather than trusting its output.
_FAKE_SEGMENTS = [
    TranscriptSegment(start=0.0, end=2.0, text="This is a fake transcript."),
    TranscriptSegment(start=2.0, end=4.0, text="It is deterministic for tests."),
]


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

    # workflow reached the terminal Complete with the two clip ids. Completion now
    # happens at the RENDER join (the fan_out_from_join stage), not at discovery --
    # the result shape is unchanged: still exactly the two clip ids.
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
    # The render join fed the subtitle fan-out, which carried both clips all the
    # way to SUBTITLED (RENDERED -> SUBTITLED), the pipeline's new terminal state.
    assert all(c.status is ClipStatus.SUBTITLED for c in clips)
    assert [(c.start_time, c.end_time) for c in clips] == [(0.0, 16.0), (30.0, 48.0)]
    assert clips[0].viral_score == 0.9 and clips[0].emotion == "joy"
    assert clips[0].transcript == "This is a fake transcript. It is deterministic for tests."
    assert clips[1].viral_score == 0.7 and clips[1].emotion == "surprise"
    assert clips[1].transcript is None  # no overlapping segments -> excerpt "" -> None

    # Each clip's span was really rendered to a real object in tenant-scoped
    # storage: the VideoCutter uploaded renders/{clip_id}.mp4 to the media bucket
    # carrying FakeVideoProcessor's distinct per-span canned bytes, and the clip
    # aggregate records that exact object key.
    for clip in clips:
        key = f"renders/{clip.id}.mp4"
        assert clip.render_bucket == "media"
        assert clip.render_key == key
        expected = f"FAKE-RENDER-{clip.start_time:.3f}-{clip.end_time:.3f}".encode()
        assert await env.get_object("media", key) == expected
    obj0 = await env.get_object("media", f"renders/{clips[0].id}.mp4")
    obj1 = await env.get_object("media", f"renders/{clips[1].id}.mp4")
    assert obj0 == b"FAKE-RENDER-0.000-16.000"
    assert obj1 == b"FAKE-RENDER-30.000-48.000"

    # Subtitles landed end to end, both branches of the subtitle worker proven:
    #
    #   Clip A [0.0, 16.0) OVERLAPS the fake transcript's speech in [0.0, 4.0), so
    #   it took the BURN path: the worker built a styled ASS doc for the window and
    #   the (fake) VIDEO port burned it onto the render. FakeVideoProcessor encodes
    #   that as "FAKE-SUB-" + sha1(ass)[:8] + "-" + <render bytes>[:16]; we derive
    #   the same ASS here (build_ass over the reconstructed segments) so the object
    #   is checked against an INDEPENDENT computation, not the worker's own output.
    ass_a = build_ass(_FAKE_SEGMENTS, clip_start=0.0, clip_end=16.0, style=SubtitleStyle())
    assert ass_a, "clip A overlaps speech -> a non-empty ASS doc (burn path)"
    digest_a = hashlib.sha1(ass_a.encode()).hexdigest()[:8].encode()
    expected_sub_a = b"FAKE-SUB-" + digest_a + b"-" + obj0[:16]
    assert await env.get_object("media", f"renders/{clips[0].id}.sub.mp4") == expected_sub_a
    assert clips[0].subtitled_bucket == "media"
    assert clips[0].subtitled_key == f"renders/{clips[0].id}.sub.mp4"

    #   Clip B [30.0, 48.0) has NO speech overlap, so build_ass returns "" and the
    #   worker takes the COPY-THROUGH path: it republishes the render bytes verbatim
    #   at the .sub.mp4 key, never invoking the VIDEO port. The subtitled object is
    #   therefore byte-for-byte the render object.
    ass_b = build_ass(_FAKE_SEGMENTS, clip_start=30.0, clip_end=48.0, style=SubtitleStyle())
    assert ass_b == "", "clip B has no speech overlap -> empty ASS (copy-through)"
    assert await env.get_object("media", f"renders/{clips[1].id}.sub.mp4") == obj1
    assert clips[1].subtitled_bucket == "media"
    assert clips[1].subtitled_key == f"renders/{clips[1].id}.sub.mp4"

    # Copy-through vs burn are genuinely different objects (the clean render is NOT
    # what the burn path produced), so the byte asserts above are load-bearing.
    assert expected_sub_a != obj0

    # movie.analyzed v2 observability landed on the aggregate (movie.meta).
    assert movie.meta["analysis"]["reasons"]

    # every dispatched task succeeded (commit-before-ack, no DLQ). The SUCCEEDED
    # set now includes the TWO video_cutter render tasks (one per discovered clip).
    statuses = await env.task_statuses()
    # library_scanner, transcription, movie_analysis, clip_discovery,
    # 2x video_cutter (render fan-out), 2x subtitle (subtitle fan-out) = 8.
    assert len(statuses) >= 8
    assert all(s is TaskStatus.SUCCEEDED for s in statuses), statuses
    cutter_tasks = await env.tasks_for("video_cutter")
    assert len(cutter_tasks) == 2
    assert all(t.status is TaskStatus.SUCCEEDED for t in cutter_tasks), cutter_tasks
    # The subtitle fan-out dispatched one task per rendered clip, and both SUCCEEDED
    # (the burn path AND the copy-through path each ack cleanly).
    subtitle_tasks = await env.tasks_for("subtitle")
    assert len(subtitle_tasks) == 2
    assert all(t.status is TaskStatus.SUCCEEDED for t in subtitle_tasks), subtitle_tasks

    # D3: exactly ONE correlation_id threads every outbox row of the run
    # (movie.added, movie.scanned, transcript.generated, movie.analyzed,
    # 2x clip.discovered, 2x clip.rendered, 2x clip.subtitled).
    correlations = await env.outbox_correlations()
    assert len(correlations) == 1, correlations
