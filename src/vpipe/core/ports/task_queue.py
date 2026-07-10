"""TaskQueue port: durable, leased unit-of-work dispatch that drives workers.

``lease_token`` is a *fencing token*: an ack/nack originating from an
expired-and-reclaimed lease must fail, which prevents double-completion.
``enqueue`` may join the caller's :class:`UnitOfWork` transaction so that
follow-up tasks and aggregate state changes commit atomically. ``correlation_id``
threads one run's id across the task hop (D3): the engine stamps it on dispatch,
the runner rebinds it from the leased row before ``worker.handle``.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

if TYPE_CHECKING:  # pragma: no cover - typing-only, avoids a runtime import cycle
    from vpipe.core.ports.repository import UnitOfWork


class TaskStatus(StrEnum):
    """Lifecycle states of a durable task row."""

    PENDING = "pending"
    LEASED = "leased"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DEAD = "dead"


class TaskSpec(BaseModel):
    """Enqueue request. ``entity_*`` are references only; the worker reloads
    authoritative state. ``payload`` carries small non-authoritative hints.

    ``correlation_id`` is the run-correlation propagation vehicle (D3). It is
    nullable so a reducer/use-case can construct the spec without it; the engine
    sets it on ``DispatchTask`` (``spec.correlation_id = state["correlation_id"]``)
    and direct enqueues pass ``current_correlation()``.
    """

    model_config = ConfigDict(extra="forbid")

    tenant_id: UUID
    worker: str
    entity_type: str
    entity_id: str
    workflow_id: str | None = None
    payload: dict = Field(default_factory=dict)
    priority: int = 0
    max_retries: int = 5
    available_at: datetime | None = None
    idempotency_key: str | None = None
    correlation_id: UUID | None = None


class LeasedTask(BaseModel):
    """A task claimed by a worker under a fencing ``lease_token``.

    ``correlation_id`` is always concrete on a leased row (the queue fills it at
    enqueue time) so the runner can ``bind_correlation(leased.correlation_id)``.
    """

    model_config = ConfigDict(extra="forbid")

    id: UUID
    tenant_id: UUID
    worker: str
    entity_type: str
    entity_id: str
    workflow_id: str | None
    payload: dict
    attempt: int
    max_retries: int
    idempotency_key: str
    correlation_id: UUID
    lease_token: UUID
    lease_expires_at: datetime


class TaskQueue(ABC):
    """Port for enqueueing, leasing, and completing durable tasks."""

    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, uow: UnitOfWork | None = None) -> UUID:
        """Insert a task (deduped on ``(tenant, idempotency_key)``). When ``uow``
        is given, join its transaction so the write is atomic with state."""
        raise NotImplementedError

    @abstractmethod
    async def dequeue(
        self, worker: str, *, lease: timedelta, max_tasks: int = 1
    ) -> list[LeasedTask]:
        """Atomically claim up to ``max_tasks`` runnable tasks for ``worker``,
        reclaiming expired leases first."""
        raise NotImplementedError

    @abstractmethod
    async def ack(self, task_id: UUID, lease_token: UUID) -> None:
        """Mark the task SUCCEEDED. Fails if ``lease_token`` is not the live one."""
        raise NotImplementedError

    @abstractmethod
    async def nack(
        self,
        task_id: UUID,
        lease_token: UUID,
        *,
        error: str,
        retry_in: timedelta | None,
    ) -> None:
        """Requeue after ``retry_in`` (bumping attempt), or dead-letter
        IMMEDIATELY when ``retry_in`` is None — the caller decides terminality;
        a terminal failure costs exactly one attempt. Fencing-checked."""
        raise NotImplementedError

    @abstractmethod
    async def defer(
        self,
        task_id: UUID,
        lease_token: UUID,
        *,
        until: datetime,
        reason: str,
    ) -> None:
        """Park the task until ``until`` WITHOUT counting it as a failure.

        Unlike ``nack``, this leaves ``attempt`` UNCHANGED and never
        dead-letters: the task returns to PENDING with ``available_at = until``.
        For deliberate "not now, come back later" waits (e.g. the daily API
        quota reset), where a backoff-nack would exhaust ``max_retries`` and
        burn the entity's idempotency key. Fencing-checked like ``nack``.
        """
        raise NotImplementedError

    async def extend_lease(self, task_id: UUID, lease_token: UUID, by: timedelta) -> None:
        """Extend a live lease. Optional capability; deferred by default."""
        raise NotImplementedError
