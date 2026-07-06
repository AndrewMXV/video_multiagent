"""Template for new workers — copy this file when adding a worker.

MANDATORY IDEMPOTENCY TEST BLOCK
--------------------------------
Every worker MUST ship a unit test proving that running `handle` twice for the
same task produces the same effect exactly once (no duplicate rows, no
duplicate events). The generic `WorkerRunner` guarantees at-most-once *effect*
via the `processed_tasks` dedup marker plus commit-before-ack, but the worker
itself MUST also be safe under redelivery: reload authoritative state via
`task.entity_type`/`task.entity_id` and skip work already reflected in it.

    async def test_<worker>_is_idempotent_under_redelivery():
        worker = MyWorker()
        await worker.handle(task, ctx)          # first delivery
        result2 = await worker.handle(task, ctx)  # redelivery of the SAME task
        assert result2.events == []             # no duplicate side effects

Guidelines:
  * `handle` is PURE: reload state via the repos, call ports, return events +
    followups. Never commit / ack / dedup here — the runner owns that.
  * Read only non-authoritative hints from `task.payload`; never derive
    authoritative state from it.
  * Every emitted event payload MUST include `movie_id` so the workflow engine
    can route by `f"movie:{movie_id}"` (D2). The domain aggregates do this when
    they record their events via make_meta.
  * Raise `RetryableError` for transient failures (the runner backs off);
    any other exception dead-letters after `max_retries`.
"""
from __future__ import annotations

from typing import ClassVar

from vpipe.core.ports.task_queue import LeasedTask
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class TemplateWorker(Worker):
    """Replace with your worker. Not registered in the composition root."""

    task_type: ClassVar[str] = "template"

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        raise NotImplementedError("copy _template.py and implement handle()")
