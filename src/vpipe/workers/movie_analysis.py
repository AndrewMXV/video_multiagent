"""MovieAnalysis worker: transcript -> LLM clip selection -> enriched candidate spans.

Downloads the persisted transcript object from tenant-scoped storage, builds an
LLM discovery prompt from it (T10's pure `analysis` module), asks the LLM port
for a structured `ClipSelection`, and deterministically validates/clamps the
candidates on our side before marking the movie ANALYZED.

Idempotent: a movie that is not TRANSCRIBED (already ANALYZED, or a losing
redelivery race) is skipped BEFORE any provider is resolved -- a redelivery
never re-pays the LLM API. Transient provider failures (`RetryableError`)
propagate so the `WorkerRunner` can back off and retry; terminal LLM failures
(`LlmOutputError`) propagate so the runner dead-letters instead of re-paying
for the same refusal/truncation.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.contexts.movies.analysis import (
    ClipRules,
    ClipSelection,
    build_discovery_prompt,
    guard_prompt_size,
    validate_candidates,
)
from vpipe.contexts.movies.domain import MovieStatus
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import MovieId
from vpipe.core.ports.llm import LlmProvider
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef
from vpipe.core.ports.stt import Transcript
from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult

# Bounded re-rolls within ONE task attempt when a roll validates to zero spans
# (live NIM nondeterminism); every roll is a paid LLM call, so keep it small.
_MAX_LLM_ROLLS = 3


class MovieAnalysis(Worker):
    """Reload the movie, ask the LLM for clip candidates, and mark it analyzed."""

    task_type: ClassVar[str] = "movie_analysis"

    def __init__(self, *, rules: ClipRules | None = None, max_input_tokens: int = 100_000) -> None:
        self._rules = rules or ClipRules()
        self._max_input_tokens = max_input_tokens

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        movie_id = MovieId(task.entity_id)
        movie = await ctx.uow.movies.get(movie_id)
        if movie is None:
            raise InvariantViolation(f"movie_analysis: movie {movie_id} not found")
        if movie.status != MovieStatus.TRANSCRIBED:
            # Idempotent skip BEFORE any provider resolution: a post-commit
            # redelivery (or a movie not yet transcribed) never re-pays the LLM.
            ctx.logger.info(
                "movie_analysis.skip_already_done",
                movie_id=str(movie_id), status=movie.status.value,
            )
            return WorkerResult()

        record = await ctx.uow.transcripts.get_for_movie(movie.id)
        if record is None:
            raise InvariantViolation(f"movie_analysis: no transcript record for movie {movie_id}")
        if movie.duration is None or movie.duration <= 0:
            raise InvariantViolation(f"movie_analysis: movie {movie_id} has no duration")

        storage = ctx.resolver.resolve(ProviderKind.STORAGE)
        raw = bytearray()
        async for chunk in storage.get(ObjectRef(bucket=record.bucket, key=record.key)):
            raw.extend(chunk)
        transcript = Transcript.model_validate_json(bytes(raw))

        messages = build_discovery_prompt(
            title=movie.title, language=transcript.language,
            duration=movie.duration, segments=transcript.segments, rules=self._rules,
        )
        guard_prompt_size(messages, max_input_tokens=self._max_input_tokens)

        llm: LlmProvider = ctx.resolver.resolve(ProviderKind.LLM)
        # Live-probe finding: the no-think model NONDETERMINISTICALLY collapses
        # to a single (or unusable) candidate on some rolls — 2/3 identical
        # requests yielded spans, 1/3 yielded none. A zero-valid roll is a
        # sampling artifact, not a property of the movie, so re-roll a bounded
        # number of times INSIDE the attempt before going terminal (with the
        # deterministic fake every roll is identical, so CI still sees the
        # zero-span DLQ path unchanged).
        for roll in range(_MAX_LLM_ROLLS):
            result = await llm.complete_structured(messages, schema=ClipSelection)
            ctx.logger.info(
                "movie_analysis.llm_usage",
                provider=result.model, model=result.model,
                input_tokens=result.usage.input_tokens,
                output_tokens=result.usage.output_tokens,
            )
            spans = validate_candidates(
                result.output, segments=transcript.segments,
                movie_duration=movie.duration, rules=self._rules,
            )
            dropped = len(result.output.candidates) - len(spans)
            if dropped:
                ctx.logger.info("movie_analysis.candidates_dropped", count=dropped)
            if spans:
                break
            ctx.logger.warning(
                "movie_analysis.zero_valid_spans",
                movie_id=str(movie_id), roll=roll + 1, max_rolls=_MAX_LLM_ROLLS,
            )
        if not spans:
            raise InvariantViolation("movie_analysis: no valid candidate spans")

        movie.meta = {
            **movie.meta,
            "analysis": {
                "model": result.model,
                "input_tokens": result.usage.input_tokens,
                "output_tokens": result.usage.output_tokens,
                "reasons": [c.reason for c in result.output.candidates],
            },
        }
        movie.mark_analyzed({
            "scene_count": len(spans),
            "dominant_emotion": result.output.dominant_emotion,
            "candidate_spans": spans,
            "language": transcript.language,
        })
        await ctx.uow.movies.update(movie)
        ctx.logger.info(
            "movie.analyzed", movie_id=str(movie_id), scene_count=len(spans),
        )
        # MovieAnalyzed payload includes movie_id + candidate_spans (via make_meta).
        return WorkerResult(events=movie.pull_events())
