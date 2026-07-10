"""Reusable, adapter-agnostic contract suite for any TaskQueue implementation.

Underscore-prefixed so pytest does not collect it directly. Concrete adapter
test modules import `taskqueue_contract_tests` and drive it with a `make_queue`
factory that returns a *fresh* (queue, clock) pair each call.
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from uuid import uuid4

import pytest

from vpipe.core.clock import FixedClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec

MakeQueue = Callable[[], Awaitable[tuple[TaskQueue, FixedClock]]]


async def _enqueue_dequeue_ack(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(tenant_id=tenant, worker="scanner", entity_type="movie", entity_id="m1")

    task_id = await queue.enqueue(spec)

    leased = await queue.dequeue("scanner", lease=timedelta(seconds=60))
    assert len(leased) == 1
    task: LeasedTask = leased[0]
    assert task.id == task_id
    assert task.worker == "scanner"
    assert task.entity_id == "m1"
    assert task.attempt == 0
    assert task.lease_token is not None

    # Already leased -> a second dequeue sees nothing.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []
    # Different worker routing key -> nothing.
    assert await queue.dequeue("other", lease=timedelta(seconds=60)) == []

    await queue.ack(task.id, task.lease_token)
    # Terminal SUCCEEDED -> never dispatched again.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def _duplicate_idempotency_key_is_noop(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(
        tenant_id=tenant, worker="scanner", entity_type="movie",
        entity_id="m1", idempotency_key="dup-key",
    )

    first = await queue.enqueue(spec)
    second = await queue.enqueue(spec)  # same (tenant, idempotency_key)
    assert first == second

    leased = await queue.dequeue("scanner", lease=timedelta(seconds=60))
    assert len(leased) == 1  # exactly one row materialised
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def _ack_with_wrong_token_is_rejected(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(tenant_id=tenant, worker="scanner", entity_type="movie", entity_id="m1")
    await queue.enqueue(spec)
    task = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]

    with pytest.raises(InvariantViolation):
        await queue.ack(task.id, uuid4())  # fencing: stale/forged token


async def _expired_lease_is_reclaimed(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(tenant_id=tenant, worker="scanner", entity_type="movie", entity_id="m1")
    task_id = await queue.enqueue(spec)

    first = (await queue.dequeue("scanner", lease=timedelta(seconds=30)))[0]
    # Lease still live -> not re-dispatched.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=30)) == []

    clock.advance(timedelta(seconds=31))  # lease expires
    second = (await queue.dequeue("scanner", lease=timedelta(seconds=30)))[0]
    assert second.id == task_id
    assert second.attempt == first.attempt + 1          # reclaim bumps the attempt
    assert second.lease_token != first.lease_token      # fresh fencing token

    # The stale first token can no longer ack the (now re-leased) task.
    with pytest.raises(InvariantViolation):
        await queue.ack(first.id, first.lease_token)


async def _nack_terminal_dead_letters_immediately(make_queue: MakeQueue) -> None:
    """retry_in=None is the TERMINAL signal: dead-letter on the very first

    attempt, regardless of max_retries. This is what makes a non-retryable
    failure (e.g. a terminal LLM refusal) cost exactly one paid call instead
    of silently burning through `max_retries` redeliveries first.
    """
    queue, clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(
        tenant_id=tenant, worker="scanner", entity_type="movie",
        entity_id="m1", max_retries=5,
    )
    await queue.enqueue(spec)

    first = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]
    assert first.attempt == 0
    # Terminal failure: retry_in=None dead-letters immediately -- attempt 0,
    # nowhere near max_retries (5).
    await queue.nack(first.id, first.lease_token, error="fatal", retry_in=None)

    clock.advance(timedelta(seconds=600))
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def _nack_retryable_retries_then_dead_letters_at_exhaustion(make_queue: MakeQueue) -> None:
    """Retryable failures (retry_in set) requeue with backoff; the runner only

    switches to retry_in=None once attempt >= max_retries, at which point the
    queue dead-letters. This mirrors WorkerRunner._fail's exhaustion path.
    """
    queue, clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(
        tenant_id=tenant, worker="scanner", entity_type="movie",
        entity_id="m1", max_retries=1,
    )
    await queue.enqueue(spec)

    first = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]
    assert first.attempt == 0
    # Retryable failure: requeue with a delay.
    await queue.nack(first.id, first.lease_token, error="boom", retry_in=timedelta(seconds=5))

    # Not yet available -> no dispatch until the delay elapses.
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []
    clock.advance(timedelta(seconds=6))

    second = (await queue.dequeue("scanner", lease=timedelta(seconds=60)))[0]
    assert second.attempt == 1  # nack bumped the attempt
    # Runner has exhausted retries (attempt 1 >= max_retries 1) so it now
    # passes retry_in=None -> dead-letter, never retried again.
    await queue.nack(second.id, second.lease_token, error="fatal", retry_in=None)

    clock.advance(timedelta(seconds=600))
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def _defer_parks_without_counting_a_failure(make_queue: MakeQueue) -> None:
    """defer() re-queues the SAME task at ``until`` with attempt UNCHANGED and
    never dead-letters — the primitive behind quota-reset waits (increment 11).
    A backoff-nack would bump attempt and eventually DLQ; defer must not."""
    queue, clock = await make_queue()
    tenant = new_tenant_id()
    spec = TaskSpec(
        tenant_id=tenant, worker="publishing", entity_type="clip",
        entity_id="c1", max_retries=1,
    )
    await queue.enqueue(spec)

    first = (await queue.dequeue("publishing", lease=timedelta(seconds=60)))[0]
    assert first.attempt == 0
    until = clock.now() + timedelta(hours=8)
    await queue.defer(first.id, first.lease_token, until=until, reason="quota reset")

    # Parked: not available before `until`, even long past any backoff window.
    clock.advance(timedelta(hours=1))
    assert await queue.dequeue("publishing", lease=timedelta(seconds=60)) == []

    # Available again at `until`, and attempt is STILL 0 — no retry budget spent,
    # so a second defer (or a real failure) still has the full budget.
    clock.advance(timedelta(hours=8))
    second = (await queue.dequeue("publishing", lease=timedelta(seconds=60)))[0]
    assert second.id == first.id
    assert second.attempt == 0


async def _defer_wrong_token_rejected(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = new_tenant_id()
    await queue.enqueue(
        TaskSpec(tenant_id=tenant, worker="publishing", entity_type="clip", entity_id="c1")
    )
    leased = (await queue.dequeue("publishing", lease=timedelta(seconds=60)))[0]
    with pytest.raises(InvariantViolation):
        await queue.defer(
            leased.id, uuid4(), until=_clock.now() + timedelta(hours=1), reason="x",
        )


async def _extend_lease_prolongs_lease(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    clock.advance(timedelta(seconds=20))
    await queue.extend_lease(leased.id, leased.lease_token, by=timedelta(seconds=30))
    clock.advance(timedelta(seconds=15))          # past original t=35, inside extended t=50
    assert await queue.dequeue("w", lease=timedelta(seconds=30)) == []
    clock.advance(timedelta(seconds=20))          # past extended expiry (t=55)
    [reclaimed] = await queue.dequeue("w", lease=timedelta(seconds=30))
    assert reclaimed.id == leased.id and reclaimed.attempt == leased.attempt + 1
    assert reclaimed.lease_token != leased.lease_token


async def _extend_lease_wrong_token_rejected(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    with pytest.raises(InvariantViolation):
        await queue.extend_lease(leased.id, uuid4(), by=timedelta(seconds=60))
    clock.advance(timedelta(seconds=31))          # original expiry unchanged -> reclaimable
    [reclaimed] = await queue.dequeue("w", lease=timedelta(seconds=30))
    assert reclaimed.id == leased.id


async def _extend_lease_after_reclaim_rejected(make_queue: MakeQueue) -> None:
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [first] = await queue.dequeue("w", lease=timedelta(seconds=30))
    clock.advance(timedelta(seconds=31))
    [second] = await queue.dequeue("w", lease=timedelta(seconds=30))  # reclaims, new token
    assert second.lease_token != first.lease_token
    with pytest.raises(InvariantViolation):
        await queue.extend_lease(first.id, first.lease_token, by=timedelta(seconds=60))


async def _extend_lease_on_terminal_task_rejected(make_queue: MakeQueue) -> None:
    queue, _clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    await queue.ack(leased.id, leased.lease_token)
    with pytest.raises(InvariantViolation):
        await queue.extend_lease(leased.id, leased.lease_token, by=timedelta(seconds=60))


async def _extend_lease_expired_but_unreclaimed_succeeds(make_queue: MakeQueue) -> None:
    # Reclamation is lazy (inside dequeue): a lease is live until reclaimed.
    queue, clock = await make_queue()
    tenant = uuid4()
    await queue.enqueue(TaskSpec(tenant_id=tenant, worker="w", entity_type="movie", entity_id="m1"))
    [leased] = await queue.dequeue("w", lease=timedelta(seconds=30))
    clock.advance(timedelta(seconds=45))          # expired, but NO intervening dequeue
    await queue.extend_lease(leased.id, leased.lease_token, by=timedelta(seconds=30))
    assert await queue.dequeue("w", lease=timedelta(seconds=30)) == []  # live again


async def taskqueue_contract_tests(make_queue: MakeQueue) -> None:
    """Run every TaskQueue contract scenario, each against a fresh queue."""
    await _enqueue_dequeue_ack(make_queue)
    await _duplicate_idempotency_key_is_noop(make_queue)
    await _ack_with_wrong_token_is_rejected(make_queue)
    await _expired_lease_is_reclaimed(make_queue)
    await _nack_terminal_dead_letters_immediately(make_queue)
    await _nack_retryable_retries_then_dead_letters_at_exhaustion(make_queue)
    await _defer_parks_without_counting_a_failure(make_queue)
    await _defer_wrong_token_rejected(make_queue)
    await _extend_lease_prolongs_lease(make_queue)
    await _extend_lease_wrong_token_rejected(make_queue)
    await _extend_lease_after_reclaim_rejected(make_queue)
    await _extend_lease_on_terminal_task_rejected(make_queue)
    await _extend_lease_expired_but_unreclaimed_succeeds(make_queue)
