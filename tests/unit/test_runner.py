"""Unit tests for the worker base and the WorkerRunner orchestration.

Uses in-process fakes (FakeQueue / FakeUoW / spy worker) so no DB or bus is
touched. Proves commit-before-ack ordering, dedup skip, retry, and DLQ.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import ClassVar
from uuid import uuid4

import pytest

from vpipe.core.clock import FixedClock
from vpipe.core.errors import RetryableError
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ports.plugins import ProviderKind, ProviderResolver
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import Worker, WorkerContext, WorkerResult


class _SpyEvent(DomainEvent):
    event_type: ClassVar[str] = "spy.happened"
    value: int


def _meta() -> EventMeta:
    return EventMeta(
        event_type="spy.happened",
        occurred_at=datetime.now(UTC),
        tenant_id=uuid4(),
        correlation_id=uuid4(),
        producer="test",
    )


def _spec() -> TaskSpec:
    return TaskSpec(tenant_id=uuid4(), worker="next", entity_type="movie", entity_id="e1")


def test_worker_result_has_empty_defaults() -> None:
    result = WorkerResult()
    assert result.events == []
    assert result.followups == []


def test_worker_result_carries_events_and_followups() -> None:
    event, meta, spec = _SpyEvent(value=7), _meta(), _spec()
    result = WorkerResult(events=[(event, meta)], followups=[spec])
    assert result.events[0][0].value == 7          # subclass fields preserved
    assert result.events[0][1] is meta
    assert result.followups[0] is spec


def test_worker_result_forbids_extra_fields() -> None:
    with pytest.raises(ValueError):  # pydantic ValidationError subclasses ValueError
        WorkerResult(bogus=1)


def test_worker_cannot_be_instantiated_without_handle() -> None:
    with pytest.raises(TypeError):
        Worker()  # type: ignore[abstract]


async def test_worker_subclass_handles_and_returns_result() -> None:
    class _W(Worker):
        task_type = "spy"

        async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
            return WorkerResult(events=[(_SpyEvent(value=1), _meta())])

    leased = LeasedTask(
        id=uuid4(), tenant_id=uuid4(), worker="spy", entity_type="movie",
        entity_id="e1", workflow_id="movie:x", payload={}, attempt=0,
        max_retries=5, idempotency_key="k", lease_token=uuid4(),
        lease_expires_at=datetime.now(UTC), correlation_id=uuid4(),
    )
    result = await _W().handle(leased, ctx=None)  # type: ignore[arg-type]
    assert len(result.events) == 1


def _policy() -> RetryPolicy:
    return RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=30))


def test_backoff_never_exceeds_cap() -> None:
    policy = _policy()
    for attempt in range(0, 20):
        assert policy.backoff(attempt) <= timedelta(seconds=30)


def test_backoff_saturates_exactly_to_cap() -> None:
    assert _policy().backoff(50) == timedelta(seconds=30)


def test_backoff_is_monotonic_non_decreasing() -> None:
    policy = _policy()
    previous = timedelta(0)
    for attempt in range(0, 20):
        current = policy.backoff(attempt)
        assert current >= previous
        previous = current


def test_backoff_grows_before_saturation() -> None:
    policy = RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=100_000))
    assert policy.backoff(3) > policy.backoff(0)


def test_backoff_is_deterministic() -> None:
    policy = _policy()
    assert policy.backoff(4) == policy.backoff(4)


# --------------------------- fakes (pure DI, no infra) ---------------------------

class FakeLogger:
    """Structlog-shaped no-op logger; bind() returns self."""

    def bind(self, **_kw: object) -> FakeLogger:
        return self

    def info(self, *a: object, **k: object) -> None: ...
    def warning(self, *a: object, **k: object) -> None: ...
    def error(self, *a: object, **k: object) -> None: ...


class FakeResolver(ProviderResolver):
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        return object()


class FakeProcessedTasks:
    def __init__(self, calls: list[str], seen_keys: set[str] | None = None) -> None:
        self._calls = calls
        self._seen = set(seen_keys or ())
        self.marked: list[str] = []

    async def seen(self, idempotency_key: str) -> bool:
        return idempotency_key in self._seen

    async def mark(self, idempotency_key: str) -> None:
        self._calls.append("mark")
        self.marked.append(idempotency_key)
        self._seen.add(idempotency_key)


class FakeUoW:
    def __init__(self, calls: list[str], tenant: TenantContext,
                 processed: FakeProcessedTasks) -> None:
        self._calls = calls
        self.tenant = tenant
        self.movies = None
        self.clips = None
        self.processed_tasks = processed
        self.events: list[tuple[object, object]] = []
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> FakeUoW:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        self._calls.append("commit")
        self.committed = True

    async def rollback(self) -> None:
        self._calls.append("rollback")
        self.rolled_back = True

    def add_event(self, event: object, meta: object) -> None:
        self._calls.append("add_event")
        self.events.append((event, meta))


class FakeQueue(TaskQueue):
    def __init__(self, calls: list[str], leased: list[LeasedTask] | None = None) -> None:
        self._calls = calls
        self._leased = list(leased or ())
        self.enqueued: list[TaskSpec] = []
        self.acked: list[tuple] = []
        self.nacked: list[dict] = []
        self.deferred: list[dict] = []

    async def enqueue(self, spec: TaskSpec, *, uow: object | None = None) -> object:
        self._calls.append("enqueue")
        self.enqueued.append(spec)
        return uuid4()

    async def dequeue(self, worker: str, *, lease: timedelta,
                      max_tasks: int = 1) -> list[LeasedTask]:
        if not self._leased:
            return []
        return [self._leased.pop(0)]

    async def ack(self, task_id: object, lease_token: object) -> None:
        self._calls.append("ack")
        self.acked.append((task_id, lease_token))

    async def nack(self, task_id: object, lease_token: object, *,
                   error: str, retry_in: timedelta | None) -> None:
        self._calls.append("nack")
        self.nacked.append(
            {"task_id": task_id, "lease_token": lease_token,
             "error": error, "retry_in": retry_in}
        )

    async def defer(self, task_id: object, lease_token: object, *,
                    until, reason: str) -> None:
        self._calls.append("defer")
        self.deferred.append(
            {"task_id": task_id, "lease_token": lease_token,
             "until": until, "reason": reason}
        )


class SpyWorker(Worker):
    task_type = "spy"

    def __init__(self, result: WorkerResult | None = None,
                 exc: Exception | None = None) -> None:
        self._result = result
        self._exc = exc
        self.calls = 0

    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        self.calls += 1
        if self._exc is not None:
            raise self._exc
        return self._result if self._result is not None else WorkerResult()


def _leased(attempt: int = 0, max_retries: int = 5, idem: str = "idem-1") -> LeasedTask:
    return LeasedTask(
        id=uuid4(), tenant_id=uuid4(), worker="spy", entity_type="movie",
        entity_id=str(uuid4()), workflow_id="movie:x", payload={}, attempt=attempt,
        max_retries=max_retries, idempotency_key=idem, lease_token=uuid4(),
        lease_expires_at=datetime.now(UTC) + timedelta(seconds=60),
        correlation_id=uuid4(),
    )


def _runner(worker: Worker, queue: FakeQueue, uow: FakeUoW) -> WorkerRunner:
    return WorkerRunner(
        worker=worker, queue=queue, uow_factory=lambda _t: uow,
        resolver=FakeResolver(), clock=FixedClock(datetime.now(UTC)),
        retry=RetryPolicy(timedelta(seconds=1), timedelta(seconds=30)),
        logger=FakeLogger(),
    )


# --------------------------------- behavior ------------------------------------

async def test_run_once_returns_false_when_queue_empty() -> None:
    calls: list[str] = []
    queue = FakeQueue(calls, leased=[])
    uow = FakeUoW(calls, TenantContext(tenant_id=uuid4()), FakeProcessedTasks(calls))
    assert await _runner(SpyWorker(), queue, uow).run_once() is False


async def test_success_commits_before_ack_and_stages_all_effects() -> None:
    calls: list[str] = []
    event, meta, followup = _SpyEvent(value=9), _meta(), _spec()
    worker = SpyWorker(result=WorkerResult(events=[(event, meta)], followups=[followup]))
    leased = _leased()
    queue = FakeQueue(calls, leased=[leased])
    processed = FakeProcessedTasks(calls)
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id), processed)

    assert await _runner(worker, queue, uow).run_once() is True

    assert worker.calls == 1
    assert uow.events == [(event, meta)]
    assert queue.enqueued == [followup]
    assert processed.marked == [leased.idempotency_key]
    assert queue.acked == [(leased.id, leased.lease_token)]
    assert queue.nacked == []
    # THE load-bearing invariant: commit strictly precedes ack.
    assert calls.index("commit") < calls.index("ack")


async def test_duplicate_idempotency_key_skips_handle_and_acks() -> None:
    calls: list[str] = []
    worker = SpyWorker()
    leased = _leased(idem="dupe")
    queue = FakeQueue(calls, leased=[leased])
    processed = FakeProcessedTasks(calls, seen_keys={"dupe"})
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id), processed)

    await _runner(worker, queue, uow).run_once()

    assert worker.calls == 0                                   # handle NOT called
    assert processed.marked == []
    assert queue.acked == [(leased.id, leased.lease_token)]    # task acked
    assert queue.nacked == []
    assert calls.index("commit") < calls.index("ack")


async def test_retryable_error_rolls_back_and_nacks_with_backoff_no_ack() -> None:
    calls: list[str] = []
    worker = SpyWorker(exc=RetryableError("boom"))
    leased = _leased(attempt=1, max_retries=5)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert uow.rolled_back is True
    assert uow.committed is False
    assert queue.acked == []                                   # NO ack on failure
    assert len(queue.nacked) == 1
    nack = queue.nacked[0]
    assert nack["error"] == "boom"
    assert nack["retry_in"] == RetryPolicy(
        timedelta(seconds=1), timedelta(seconds=30)).backoff(1)


async def test_retryable_error_at_max_attempts_dead_letters() -> None:
    calls: list[str] = []
    worker = SpyWorker(exc=RetryableError("dead"))
    leased = _leased(attempt=5, max_retries=5)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert queue.acked == []
    assert queue.nacked[0]["retry_in"] is None                 # DLQ, not requeue


async def test_non_retryable_error_nacks_without_retry() -> None:
    calls: list[str] = []
    worker = SpyWorker(exc=ValueError("nope"))
    leased = _leased(attempt=0)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert uow.rolled_back is True
    assert queue.acked == []
    assert queue.nacked[0]["retry_in"] is None
    assert "ValueError" in queue.nacked[0]["error"]


async def test_defer_task_parks_via_defer_not_nack() -> None:
    """A DeferTask rolls back and DEFERS the same task — never nacks (no attempt
    bump, no DLQ) and never acks. This is the quota-reset wait path."""
    from vpipe.core.errors import DeferTask

    until = datetime(2026, 7, 11, 7, 0, tzinfo=UTC)
    calls: list[str] = []
    worker = SpyWorker(exc=DeferTask(until, "quota exhausted"))
    leased = _leased(attempt=0)
    queue = FakeQueue(calls, leased=[leased])
    uow = FakeUoW(calls, TenantContext(tenant_id=leased.tenant_id),
                  FakeProcessedTasks(calls))

    await _runner(worker, queue, uow).run_once()

    assert uow.rolled_back is True
    assert queue.acked == [] and queue.nacked == []            # neither ack nor nack
    assert len(queue.deferred) == 1
    d = queue.deferred[0]
    assert d["task_id"] == leased.id and d["until"] == until
    assert "quota exhausted" in d["reason"]
