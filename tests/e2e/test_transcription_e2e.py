"""End-to-end proof that the transcription stage runs and persists tenant-scoped output.

Seeds a source object (the FAKE video/stt providers don't read its bytes, but
``LibraryScanner``/``Transcription`` call ``storage.get`` on it, so it MUST exist),
registers a movie, drives the pump, and asserts the movie reached ANALYZED via
TRANSCRIBED with the transcript object + ``TranscriptRecord`` present and scoped to
the owning tenant only.
"""
import json

import pytest

pytestmark = pytest.mark.asyncio


async def test_slice_produces_transcript(slice_env) -> None:
    # seed a source object so LibraryScanner/Transcription can read it (fakes don't read content)
    await slice_env.put_source_object("media", "movies/sample.mp4", b"FAKE-VIDEO")
    movie_id = await slice_env.register_movie(source_path="movies/sample.mp4", language="en")
    state = await slice_env.pump(f"movie:{movie_id}")
    assert state.status.value == "completed"
    # movie went through TRANSCRIBED
    assert (await slice_env.get_movie(movie_id)).status.value == "analyzed"
    # transcript object present + parseable
    raw = await slice_env.get_object("media", f"transcripts/{movie_id}.json")
    doc = json.loads(raw)
    assert doc["language"] == "en" and doc["segments"]
    # DB record present
    assert await slice_env.transcript_record_exists(movie_id)


async def test_transcript_is_tenant_isolated(slice_env) -> None:
    await slice_env.put_source_object("media", "movies/s.mp4", b"X")
    movie_id = await slice_env.register_movie(source_path="movies/s.mp4", language="en")
    await slice_env.pump(f"movie:{movie_id}")
    assert await slice_env.transcript_record_exists(movie_id)  # owner tenant
    assert not await slice_env.transcript_record_exists(
        movie_id, other_tenant=True
    )  # other tenant sees nothing
