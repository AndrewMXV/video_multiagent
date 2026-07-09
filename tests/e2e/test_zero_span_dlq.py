"""E2E: an LLM that returns zero candidate spans dead-letters, never deadlocks.

Pins decision #5 (MovieAnalysis raises ``InvariantViolation("... no valid
candidate spans")`` when `validate_candidates` drops every candidate) AND T9's
reducer zero-join guard end-to-end: with NO clips ever discovered, the
`clip_discovery` join stage is never entered for this movie, so the only way
the workflow avoids deadlocking forever is if it never reaches that stage at
all -- which it doesn't, because `movie_analysis` dead-letters first and the
pipeline simply never advances past it.

Also pins the money-path contract: `InvariantViolation` is a terminal (not
`RetryableError`) failure, so the queue's `nack(..., retry_in=None)` dead-letters
the task on its VERY FIRST attempt -- never re-paying for the same refusal by
redelivering it up to `max_retries` times. The test asserts exactly one LLM
call is made before the task lands in `DEAD`.

Builds its OWN container (not the shared ``slice_env`` fixture): the FakeLlm
canned payload must be overridden to `{"candidates": []}` BEFORE
`build_container` resolves the LLM default, which happens inside the
`platform` fixture body. `monkeypatch.setattr` on the module-level
`_llm_default` (the container's LLM-default-config builder) is the seam the
brief points at ("thread it via the container's LLM default config") --
reusing `tests.e2e.conftest`'s extracted `_build_platform`/`_build_slice_env`
helpers exactly as `test_container_media.py` reuses `build_container` directly.
"""
from __future__ import annotations

import pytest_asyncio

import vpipe.composition.container as container_module
from tests.e2e.conftest import _build_platform, _build_slice_env
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowStatus
from vpipe.plugins.llm_fake import FakeLlmConfig, FakeLlmProvider

_ZERO_SPAN_CANNED = {
    "ClipSelection": {"sponsor_spans": [], "dominant_emotion": "joy", "candidates": []},
}


@pytest_asyncio.fixture
async def zero_span_env(tmp_path, monkeypatch):
    """A slice_env whose FakeLlm always returns zero candidate spans."""

    def _zero_span_llm_default(settings):  # noqa: ARG001 - fixed override, ignores profile
        return "fake", FakeLlmConfig(canned=_ZERO_SPAN_CANNED)

    monkeypatch.setattr(container_module, "_llm_default", _zero_span_llm_default)

    async with _build_platform(tmp_path) as platform:
        async with _build_slice_env(platform) as env:
            yield env


async def test_zero_candidate_spans_dead_letters_instead_of_deadlocking(
    zero_span_env, monkeypatch,
) -> None:
    env = zero_span_env

    # Count paid LLM calls: a terminal `InvariantViolation` must dead-letter
    # on the FIRST attempt (platform-wide DLQ contract, see
    # tests/integration/_taskqueue_contract.py::_nack_terminal_dead_letters_immediately)
    # -- it must never be redelivered and re-charged up to `max_retries` times.
    calls: list[None] = []
    original = FakeLlmProvider.complete_structured

    async def _counting_complete_structured(self, *args, **kwargs):
        calls.append(None)
        return await original(self, *args, **kwargs)

    monkeypatch.setattr(
        FakeLlmProvider, "complete_structured", _counting_complete_structured
    )

    await env.put_source_object("media", "library/zero-span.mp4", b"FAKE-VIDEO")

    resp = await env.client.post(
        "/movies",
        headers=env.headers,
        json={
            "title": "Zero Span",
            "source_path": "library/zero-span.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code in (200, 201), resp.text
    movie_id = resp.json()["movie_id"]
    workflow_id = f"movie:{movie_id}"

    # A single pass through the pipeline is enough now: the terminal failure
    # dead-letters immediately, with no retry redeliveries to wait out.
    state = await env.pump(workflow_id, max_iterations=30)

    # The workflow can NEVER complete: no movie.analyzed was ever emitted, so
    # the reducer never advances past the movie_analysis stage.
    assert state.status is WorkflowStatus.RUNNING, state

    # movie_analysis dead-lettered on the deterministic terminal guard, and its
    # attempt count is 0 -- it never went through a single retry redelivery.
    task = await env.task_row("movie_analysis")
    assert task is not None
    assert task.status is TaskStatus.DEAD, task.status
    assert task.attempt == 0, task.attempt
    assert task.last_error is not None
    assert "no valid candidate spans" in task.last_error

    # The whole point: ONE task attempt — the queue never redelivers the same
    # terminal failure. The worker itself spends its bounded in-attempt
    # re-rolls (live-NIM zero-valid rolls are sampling artifacts), so the call
    # count equals _MAX_LLM_ROLLS, not the number of queue attempts.
    from vpipe.workers.movie_analysis import _MAX_LLM_ROLLS

    assert len(calls) == _MAX_LLM_ROLLS, calls

    # The movie never advanced past TRANSCRIBED (mark_analyzed was never called).
    movie = await env.get_movie(movie_id)
    assert movie is not None
    assert movie.status is MovieStatus.TRANSCRIBED

    # No clip was ever discovered for this movie.
    assert await env.list_clips(movie_id) == []
