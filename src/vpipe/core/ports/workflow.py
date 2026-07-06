"""WorkflowEngine port: control-plane lifecycle surface (never processes media).

Modeled 1:1 on Temporal's ``WorkflowHandle`` so a future Temporal adapter is a
pass-through. The advance-on-result mechanism is deliberately NOT on the port:
the state-machine adapter subscribes to result events and runs a generic
reducer internally.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.ports.task_queue import TaskSpec

__all__ = [
    "WorkflowStatus",
    "WorkflowState",
    "DispatchTask",
    "Complete",
    "Fail",
    "Command",
    "Reducer",
    "WorkflowEngine",
]


class WorkflowStatus(StrEnum):
    """Lifecycle status of a workflow instance. Terminal states are all but RUNNING."""

    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"
    TERMINATED = "terminated"


class WorkflowState(BaseModel):
    """Read model of a workflow instance returned by :meth:`WorkflowEngine.get_state`."""

    model_config = ConfigDict(extra="forbid")

    workflow_id: str
    tenant_id: UUID
    status: WorkflowStatus
    current_step: str | None = None
    state: dict = Field(default_factory=dict)  # reducer state: branch counters, pending-set
    result: dict | None = None
    error: str | None = None


class DispatchTask(BaseModel):
    """Command asking the engine to enqueue ``spec`` (in the advance transaction)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["dispatch"] = "dispatch"
    spec: TaskSpec


class Complete(BaseModel):
    """Command moving the workflow to COMPLETED with ``result``."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["complete"] = "complete"
    result: dict = Field(default_factory=dict)


class Fail(BaseModel):
    """Command moving the workflow to FAILED with ``error``."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["fail"] = "fail"
    error: str


Command = Annotated[DispatchTask | Complete | Fail, Field(discriminator="kind")]

# (state, event_type, payload) -> commands. A LIST return is fan-out capable.
Reducer = Callable[[dict, str, dict], list[Command]]


class WorkflowEngine(ABC):
    """Control-plane lifecycle port. Adapters: StateMachineWorkflowEngine (now),
    TemporalWorkflowEngine / CeleryWorkflowEngine (future, behind this seam)."""

    def register(self, name: str, reducer: Reducer) -> None:
        """Register a named reducer. Concrete engines override to store it.

        Base is a no-op so pure-query adapters need not implement it.
        """
        raise NotImplementedError

    @abstractmethod
    async def start(
        self,
        workflow: str,
        input: dict,
        *,
        workflow_id: str,
        tenant_id: UUID,
        idempotency_key: str | None = None,
    ) -> str:
        """Idempotently start ``workflow`` under ``workflow_id``; returns workflow_id."""

    @abstractmethod
    async def get_state(self, workflow_id: str) -> WorkflowState:
        """Return the current state (folds Temporal query/describe)."""

    @abstractmethod
    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None:
        """Cancel a running workflow."""
