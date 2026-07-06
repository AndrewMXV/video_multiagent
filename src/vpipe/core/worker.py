"""Worker abstraction: pure (task, ctx) -> WorkerResult units of work.

A Worker reloads authoritative state through the tenant-scoped UnitOfWork,
calls provider ports, and returns domain events plus follow-up tasks. It never
commits, acks, or dedupes -- the WorkerRunner owns that lifecycle. Keeping
workers pure is what lets one runner enforce exactly-once effects for all 18.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import ClassVar

import structlog
from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.clock import Clock
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.ports.plugins import ProviderResolver
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.ports.task_queue import LeasedTask, TaskSpec
from vpipe.core.tenancy import TenantContext


@dataclass
class WorkerContext:
    """Per-task dependencies handed to a worker. Read-only from the worker."""

    logger: structlog.BoundLogger
    tenant: TenantContext
    uow: UnitOfWork
    resolver: ProviderResolver
    clock: Clock


class WorkerResult(BaseModel):
    """The pure output of a worker: events to publish + follow-up tasks.

    ``events`` are staged to the transactional outbox by the runner; ``followups``
    are enqueued in the same transaction as the state change.
    """

    model_config = ConfigDict(extra="forbid")

    events: list[tuple[DomainEvent, EventMeta]] = Field(default_factory=list)
    followups: list[TaskSpec] = Field(default_factory=list)


class Worker(ABC):
    """A pure unit of work. Must be idempotent: it may be redelivered."""

    task_type: ClassVar[str]

    @abstractmethod
    async def handle(self, task: LeasedTask, ctx: WorkerContext) -> WorkerResult:
        """Process one leased task.

        Reload authoritative state via ``task.entity_type``/``task.entity_id``.
        No self-mutation of the task, no direct commit, no ack.
        """
        raise NotImplementedError
