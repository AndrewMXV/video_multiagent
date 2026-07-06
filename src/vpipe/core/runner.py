"""WorkerRunner and RetryPolicy: the single orchestration point for all workers.

The runner -- not the worker -- owns claim -> dedup-check -> bind-correlation ->
handle -> stage(outbox + followups + marker) -> commit -> ack, plus retry/DLQ.
COMMIT ALWAYS PRECEDES ACK. This is the seam that turns three at-least-once
hops into effectively-exactly-once effects for every one of the 18 workers.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

import structlog

from vpipe.core.clock import Clock
from vpipe.core.context import bind_correlation
from vpipe.core.errors import RetryableError
from vpipe.core.observability import bind_context
from vpipe.core.ports.plugins import ProviderResolver
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import Worker, WorkerContext

_EXP_LIMIT = 63  # guard 2**attempt against float overflow for pathological inputs
_JITTER_MOD = 997  # prime modulus for deterministic, bounded jitter


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with a hard cap and deterministic (rng-free) jitter.

    ``backoff(attempt) = min(base * 2**attempt + jitter(attempt), cap)`` where the
    jitter is a fixed fraction of ``base`` derived from ``attempt``. Because the
    doubling step always exceeds the jitter band, the result is monotonic
    non-decreasing and never exceeds ``cap``.
    """

    base: timedelta
    cap: timedelta

    def backoff(self, attempt: int) -> timedelta:
        base_s = self.base.total_seconds()
        cap_s = self.cap.total_seconds()
        raw = base_s * float(2 ** min(attempt, _EXP_LIMIT))
        jitter = base_s * (((attempt * 2654435761) % _JITTER_MOD) / _JITTER_MOD)
        return timedelta(seconds=min(raw + jitter, cap_s))


class WorkerRunner:
    """Drives a single Worker over a TaskQueue with commit-before-ack semantics.

    Owns the full lifecycle so workers stay pure:
      dequeue -> dedup-check -> bind-correlation -> handle
      -> stage(events + followups + marker) -> commit -> ack. On failure it rolls
    back and nacks; RetryableError with attempts remaining is requeued with
    backoff, everything else dead-letters.
    """

    def __init__(
        self,
        worker: Worker,
        queue: TaskQueue,
        uow_factory: Callable[[TenantContext], UnitOfWork],
        resolver: ProviderResolver,
        clock: Clock,
        retry: RetryPolicy,
        logger: structlog.BoundLogger,
        *,
        lease: timedelta = timedelta(seconds=60),
    ) -> None:
        self._worker = worker
        self._queue = queue
        self._uow_factory = uow_factory
        self._resolver = resolver
        self._clock = clock
        self._retry = retry
        self._logger = logger
        self._lease = lease

    async def run_once(self) -> bool:
        """Dequeue and process at most one task. Returns False if the queue is empty."""
        leased = await self._queue.dequeue(self._worker.task_type, lease=self._lease)
        if not leased:
            return False
        await self._process(leased[0])
        return True

    async def run_forever(self, poll: timedelta) -> None:
        """Poll the queue forever, sleeping ``poll`` between empty dequeues."""
        while True:
            did_work = await self.run_once()
            if not did_work:
                await asyncio.sleep(poll.total_seconds())

    async def _process(self, leased: LeasedTask) -> None:
        tenant = TenantContext(tenant_id=leased.tenant_id)  # type: ignore[arg-type]
        # D3: bind the run correlation from the leased task BEFORE handle so any
        # event the worker records via make_meta inherits the same correlation_id,
        # and every log line for this task is threaded to the run.
        bind_correlation(leased.correlation_id)
        bind_context(
            correlation_id=leased.correlation_id,
            tenant_id=leased.tenant_id,
            task_id=leased.id,
            worker=leased.worker,
        )
        log = self._logger.bind(
            task_id=str(leased.id),
            worker=leased.worker,
            workflow_id=leased.workflow_id,
            tenant_id=str(leased.tenant_id),
            correlation_id=str(leased.correlation_id),
        )
        uow = self._uow_factory(tenant)
        async with uow:
            # Dedup: a redelivered task whose effects already landed is a no-op ack.
            if await uow.processed_tasks.seen(leased.idempotency_key):
                log.info("task.duplicate.skipped")
                await uow.commit()
                await self._queue.ack(leased.id, leased.lease_token)
                return

            ctx = WorkerContext(
                logger=log,
                tenant=tenant,
                uow=uow,
                resolver=self._resolver,
                clock=self._clock,
            )
            try:
                result = await self._worker.handle(leased, ctx)
            except RetryableError as exc:
                await uow.rollback()
                await self._fail(leased, str(exc), retryable=True, log=log)
                return
            except Exception as exc:  # noqa: BLE001 - runner is the fault boundary
                await uow.rollback()
                await self._fail(leased, repr(exc), retryable=False, log=log)
                return

            # Stage state + events + followups + dedup marker into ONE transaction.
            for event, meta in result.events:
                uow.add_event(event, meta)
            for followup in result.followups:
                await self._queue.enqueue(followup, uow=uow)
            await uow.processed_tasks.mark(leased.idempotency_key)

            await uow.commit()  # atomic: state + outbox + followups + marker
            await self._queue.ack(leased.id, leased.lease_token)  # AFTER commit, never before
            log.info("task.succeeded")

    async def _fail(
        self,
        leased: LeasedTask,
        error: str,
        retryable: bool,
        log: structlog.BoundLogger,
    ) -> None:
        """Nack the task: requeue with backoff if retryable and attempts remain, else DLQ."""
        if retryable and leased.attempt < leased.max_retries:
            retry_in: timedelta | None = self._retry.backoff(leased.attempt)
            log.warning(
                "task.retry",
                attempt=leased.attempt,
                retry_in_s=retry_in.total_seconds(),
                error=error,
            )
        else:
            retry_in = None
            log.error("task.dead_lettered", attempt=leased.attempt, error=error)
        await self._queue.nack(
            leased.id, leased.lease_token, error=error, retry_in=retry_in
        )
