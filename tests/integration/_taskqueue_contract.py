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


async def _nack_retries_then_dead_letters(make_queue: MakeQueue) -> None:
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
    # attempt (1) >= max_retries (1) and retry_in is None -> dead-letter, never retried.
    await queue.nack(second.id, second.lease_token, error="fatal", retry_in=None)

    clock.advance(timedelta(seconds=600))
    assert await queue.dequeue("scanner", lease=timedelta(seconds=60)) == []


async def taskqueue_contract_tests(make_queue: MakeQueue) -> None:
    """Run every TaskQueue contract scenario, each against a fresh queue."""
    await _enqueue_dequeue_ack(make_queue)
    await _duplicate_idempotency_key_is_noop(make_queue)
    await _ack_with_wrong_token_is_rejected(make_queue)
    await _expired_lease_is_reclaimed(make_queue)
    await _nack_retries_then_dead_letters(make_queue)
