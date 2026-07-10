"""Heartbeat/timeout/fencing behavior of WorkerRunner (real tiny intervals).

Separate from ``test_runner.py`` because these tests exercise real wall-clock
sleeps (small intervals) to drive the background heartbeat task, rather than a
``FixedClock``. Fakes are re-declared locally (extended with ``extend_lease``
recording/raising and ``ack`` raising) so this file stays self-contained.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.ports.plugins import ProviderKind, ProviderResolver
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext
from vpipe.core.worker import WorkerResult

pytestmark = pytest.mark.asyncio


class _SlowWorker:            # sleeps long enough for several beats
    task_type = "w"

    async def handle(self, task, ctx):  # noqa: ANN001
        await asyncio.sleep(0.2)
        return WorkerResult()


# --------------------------- fakes (pure DI, no infra) ---------------------------

class FakeLogger:
    """Structlog-shaped no-op logger; bind() returns self."""

    def bind(self, **_kw: object) -> FakeLogger:
        return self

    def debug(self, *a: object, **k: object) -> None: ...
    def info(self, *a: object, **k: object) -> None: ...
    def warning(self, *a: object, **k: object) -> None: ...
    def error(self, *a: object, **k: object) -> None: ...


class FakeResolver(ProviderResolver):
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        return object()


class FakeProcessedTasks:
    def __init__(self, seen_keys: set[str] | None = None) -> None:
        self._seen = set(seen_keys or ())
        self.marked: list[str] = []

    async def seen(self, idempotency_key: str) -> bool:
        return idempotency_key in self._seen

    async def mark(self, idempotency_key: str) -> None:
        self.marked.append(idempotency_key)
        self._seen.add(idempotency_key)


class FakeUoW:
    def __init__(self, tenant: TenantContext, processed: FakeProcessedTasks) -> None:
        self.tenant = tenant
        self.processed_tasks = processed
        self.events: list[tuple[object, object]] = []
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> FakeUoW:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True

    def add_event(self, event: object, meta: object) -> None:
        self.events.append((event, meta))


class FakeQueue(TaskQueue):
    def __init__(
        self,
        leased: list[LeasedTask],
        *,
        extend_raises: Exception | None = None,
        extend_raises_once: bool = False,
        ack_raises: Exception | None = None,
        nack_raises: Exception | None = None,
    ) -> None:
        self._leased = list(leased)
        self.enqueued: list[TaskSpec] = []
        self.acked: list[tuple] = []
        self.nacked: list[dict] = []
        self.nack_calls = 0
        self.extend_calls: list[tuple] = []
        self.extends_after_ack = False
        self._extend_raises = extend_raises
        self._extend_raises_once = extend_raises_once
        self._ack_raises = ack_raises
        self._nack_raises = nack_raises

    async def enqueue(self, spec: TaskSpec, *, uow: object | None = None) -> object:
        self.enqueued.append(spec)
        return uuid4()

    async def dequeue(self, worker: str, *, lease: timedelta,
                      max_tasks: int = 1) -> list[LeasedTask]:
        if not self._leased:
            return []
        return [self._leased.pop(0)]

    async def ack(self, task_id: object, lease_token: object) -> None:
        if self._ack_raises is not None:
            raise self._ack_raises
        self.acked.append((task_id, lease_token))

    async def nack(self, task_id: object, lease_token: object, *,
                   error: str, retry_in: timedelta | None) -> None:
        self.nack_calls += 1
        if self._nack_raises is not None:
            raise self._nack_raises
        self.nacked.append(
            {"task_id": task_id, "lease_token": lease_token,
             "error": error, "retry_in": retry_in}
        )

    async def defer(self, task_id: object, lease_token: object, *,
                    until, reason: str) -> None:
        self.deferred = getattr(self, "deferred", [])
        self.deferred.append({"task_id": task_id, "until": until, "reason": reason})

    async def extend_lease(self, task_id: object, lease_token: object,
                           by: timedelta) -> None:
        if self.acked:
            self.extends_after_ack = True
        self.extend_calls.append((task_id, lease_token, by))
        if self._extend_raises is not None:
            exc = self._extend_raises
            if self._extend_raises_once:
                self._extend_raises = None  # only the first call raises
            raise exc


def _leased(idem: str = "idem-1") -> LeasedTask:
    return LeasedTask(
        id=uuid4(), tenant_id=uuid4(), worker="w", entity_type="movie",
        entity_id=str(uuid4()), workflow_id="movie:x", payload={}, attempt=0,
        max_retries=5, idempotency_key=idem, lease_token=uuid4(),
        lease_expires_at=datetime.now(UTC) + timedelta(seconds=60),
        correlation_id=uuid4(),
    )


@dataclass
class _Env:
    runner: WorkerRunner
    queue: FakeQueue
    uow: FakeUoW
    leased_token: Any


@pytest.fixture
def runner_env():
    def _make(
        *,
        worker: object,
        lease: timedelta = timedelta(seconds=60),
        heartbeat_every: timedelta | None = None,
        handle_timeout: timedelta = timedelta(minutes=15),
        extend_raises: Exception | None = None,
        extend_raises_once: bool = False,
        ack_raises: Exception | None = None,
        nack_raises: Exception | None = None,
        already_processed: bool = False,
    ) -> _Env:
        leased = _leased()
        queue = FakeQueue(
            [leased],
            extend_raises=extend_raises,
            extend_raises_once=extend_raises_once,
            ack_raises=ack_raises,
            nack_raises=nack_raises,
        )
        processed = FakeProcessedTasks(
            seen_keys={leased.idempotency_key} if already_processed else None
        )
        uow = FakeUoW(TenantContext(tenant_id=leased.tenant_id), processed)
        runner = WorkerRunner(
            worker=worker,
            queue=queue,
            uow_factory=lambda _t: uow,
            resolver=FakeResolver(),
            clock=FixedClock(datetime.now(UTC)),
            retry=RetryPolicy(timedelta(seconds=1), timedelta(seconds=30)),
            logger=FakeLogger(),
            lease=lease,
            heartbeat_every=heartbeat_every,
            handle_timeout=handle_timeout,
        )
        return _Env(runner=runner, queue=queue, uow=uow, leased_token=leased.lease_token)

    return _make


# --------------------------------- behavior ------------------------------------

async def test_heartbeat_extends_lease_while_handle_runs(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), lease=timedelta(milliseconds=100),
                     heartbeat_every=timedelta(milliseconds=30))
    await env.runner.run_once()
    assert env.queue.extend_calls, "expected at least one lease extension"
    task_id, token, by = env.queue.extend_calls[0]
    assert token == env.leased_token and by == timedelta(milliseconds=100)
    assert env.queue.acked                       # commit-then-ack still happened
    assert not env.queue.extends_after_ack       # no beats after completion


async def test_lost_lease_stops_beating_but_handle_completes(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), lease=timedelta(milliseconds=100),
                     heartbeat_every=timedelta(milliseconds=30),
                     extend_raises=InvariantViolation("stale"))
    await env.runner.run_once()                  # must NOT raise (fenced-ack wrapper)
    assert env.uow.committed                     # effects still committed
    assert len(env.queue.extend_calls) == 1      # stopped after the first failure


async def test_ack_fenced_after_lost_lease_does_not_crash_run_once(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), ack_raises=InvariantViolation("stale"))
    await env.runner.run_once()                  # pre-existing bug: this used to propagate
    assert env.uow.committed


async def test_fenced_nack_is_caught_and_loop_survives(runner_env) -> None:
    """A stale-token nack after a terminal failure must be logged, not crash the loop."""
    class _Fails:
        task_type = "w"

        async def handle(self, task, ctx):  # noqa: ANN001
            raise RuntimeError("boom")

    env = runner_env(worker=_Fails(), nack_raises=InvariantViolation("stale"))
    await env.runner.run_once()                  # must NOT raise (fenced-nack wrapper)
    assert env.queue.nack_calls == 1
    assert env.queue.nacked == []                 # raised before recording, per fake contract


async def test_transient_extend_error_keeps_beating(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), lease=timedelta(milliseconds=100),
                     heartbeat_every=timedelta(milliseconds=30),
                     extend_raises=RuntimeError("blip"), extend_raises_once=True)
    await env.runner.run_once()
    assert len(env.queue.extend_calls) >= 2      # beat again after the blip


async def test_handle_timeout_nacks_retryable(runner_env) -> None:
    class _Hung:
        task_type = "w"

        async def handle(self, task, ctx):  # noqa: ANN001
            await asyncio.sleep(10)

    env = runner_env(worker=_Hung(), handle_timeout=timedelta(milliseconds=50))
    await env.runner.run_once()
    assert env.queue.nacked and env.queue.nacked[0]["retry_in"] is not None
    assert not env.queue.acked


async def test_no_heartbeat_on_dedup_fast_path(runner_env) -> None:
    env = runner_env(worker=_SlowWorker(), already_processed=True,
                     heartbeat_every=timedelta(milliseconds=10))
    await env.runner.run_once()
    assert env.queue.extend_calls == []
