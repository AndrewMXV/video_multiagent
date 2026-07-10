"""Unit tests for T4 ports: EventBus/TaskQueue ABCs and TaskSpec/LeasedTask models."""
from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from vpipe.core.ports.event_bus import EventBus, EventHandler, Subscription
from vpipe.core.ports.task_queue import LeasedTask, TaskQueue, TaskSpec, TaskStatus


def test_task_status_values() -> None:
    assert TaskStatus.PENDING == "pending"
    assert TaskStatus.LEASED == "leased"
    assert TaskStatus.SUCCEEDED == "succeeded"
    assert TaskStatus.FAILED == "failed"
    assert TaskStatus.DEAD == "dead"
    assert {s.value for s in TaskStatus} == {
        "pending",
        "leased",
        "succeeded",
        "failed",
        "dead",
    }


def test_taskspec_requires_tenant_and_defaults_hold() -> None:
    spec = TaskSpec(
        tenant_id=uuid4(),
        worker="library_scanner",
        entity_type="movie",
        entity_id="abc",
    )
    assert spec.workflow_id is None
    assert spec.payload == {}
    assert spec.priority == 0
    assert spec.max_retries == 5
    assert spec.available_at is None
    assert spec.idempotency_key is None
    assert spec.correlation_id is None  # D3: nullable default; engine sets it on dispatch


def test_taskspec_accepts_and_mutates_correlation_id() -> None:
    cid = uuid4()
    spec = TaskSpec(
        tenant_id=uuid4(),
        worker="w",
        entity_type="movie",
        entity_id="1",
        correlation_id=cid,
    )
    assert spec.correlation_id == cid
    # the engine mutates it post-construction (D3: DispatchTask sets it from state)
    new = uuid4()
    spec.correlation_id = new
    assert spec.correlation_id == new


def test_taskspec_payload_default_is_not_shared() -> None:
    a = TaskSpec(tenant_id=uuid4(), worker="w", entity_type="movie", entity_id="1")
    b = TaskSpec(tenant_id=uuid4(), worker="w", entity_type="movie", entity_id="2")
    a.payload["k"] = "v"
    assert b.payload == {}


def test_taskspec_missing_tenant_id_raises() -> None:
    with pytest.raises(ValidationError):
        TaskSpec(worker="w", entity_type="movie", entity_id="1")  # type: ignore[call-arg]


def test_taskspec_forbids_extra_fields() -> None:
    with pytest.raises(ValidationError):
        TaskSpec(
            tenant_id=uuid4(),
            worker="w",
            entity_type="movie",
            entity_id="1",
            bogus="x",  # type: ignore[call-arg]
        )


def test_leasedtask_roundtrip() -> None:
    original = LeasedTask(
        id=uuid4(),
        tenant_id=uuid4(),
        worker="clip_discovery",
        entity_type="movie",
        entity_id="movie-1",
        workflow_id="movie:xyz",
        payload={"candidate_spans": [[10.0, 25.0]]},
        attempt=1,
        max_retries=5,
        idempotency_key="idem-1",
        correlation_id=uuid4(),
        lease_token=uuid4(),
        lease_expires_at=datetime(2026, 7, 5, 12, 0, tzinfo=UTC),
    )
    dumped = original.model_dump()
    restored = LeasedTask.model_validate(dumped)
    assert restored == original


def test_leasedtask_requires_correlation_id() -> None:
    with pytest.raises(ValidationError):
        LeasedTask(
            id=uuid4(),
            tenant_id=uuid4(),
            worker="clip_discovery",
            entity_type="movie",
            entity_id="movie-1",
            workflow_id=None,
            payload={},
            attempt=1,
            max_retries=5,
            idempotency_key="idem-1",
            lease_token=uuid4(),
            lease_expires_at=datetime(2026, 7, 5, 12, 0, tzinfo=UTC),
        )  # type: ignore[call-arg]


def test_eventbus_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError):
        EventBus()  # type: ignore[abstract]


def test_taskqueue_cannot_be_instantiated() -> None:
    with pytest.raises(TypeError):
        TaskQueue()  # type: ignore[abstract]


def test_eventhandler_and_subscription_are_importable() -> None:
    # Type aliases / protocols must be importable for adapters (T14/T19).
    assert EventHandler is not None
    assert isinstance(Subscription, type)


async def test_eventbus_start_close_defaults_are_noops() -> None:
    class _Bus(EventBus):
        async def publish(self, event, *, meta) -> None:  # noqa: ANN001
            return None

        async def subscribe(self, event_type, handler, *, group="default"):  # noqa: ANN001
            raise NotImplementedError

    bus = _Bus()
    assert await bus.start() is None
    assert await bus.close() is None


async def test_taskqueue_extend_lease_default_raises_not_implemented() -> None:
    from datetime import timedelta as _td

    class _Queue(TaskQueue):
        async def enqueue(self, spec, *, uow=None):  # noqa: ANN001
            return uuid4()

        async def dequeue(self, worker, *, lease, max_tasks=1):  # noqa: ANN001
            return []

        async def ack(self, task_id, lease_token) -> None:  # noqa: ANN001
            return None

        async def nack(self, task_id, lease_token, *, error, retry_in) -> None:  # noqa: ANN001
            return None

        async def defer(self, task_id, lease_token, *, until, reason) -> None:  # noqa: ANN001
            return None

    q = _Queue()
    with pytest.raises(NotImplementedError):
        await q.extend_lease(uuid4(), uuid4(), _td(seconds=30))
