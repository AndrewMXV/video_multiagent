"""SQLite/Postgres state-machine WorkflowEngine adapter.

Control-plane only: this engine NEVER touches media. It owns the
`workflow_instances` table (idempotent start via PK workflow_id, optimistic
`version`) and the `processed_advances` dedup table. A single `on_event` path
starts the workflow on the pipeline trigger event and advances it on result
events, running the registered reducer inside a `SELECT ... FOR UPDATE`
transaction and dispatching follow-up tasks on the SAME session so state + tasks
commit atomically.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy import Integer, String, Uuid
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.core.clock import Clock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.observability import get_logger
from vpipe.core.pipeline import PipelineConfig
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.ports.workflow import (
    Command,
    Reducer,
    WorkflowEngine,
    WorkflowState,
    WorkflowStatus,
)
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin

_TERMINAL: frozenset[str] = frozenset({
    WorkflowStatus.COMPLETED.value,
    WorkflowStatus.FAILED.value,
    WorkflowStatus.CANCELED.value,
    WorkflowStatus.TERMINATED.value,
})


class WorkflowInstanceORM(Base, TenantMixin, TimestampMixin):
    """One row per workflow; `workflow_id` PK gives idempotent start."""

    __tablename__ = "workflow_instances"

    workflow_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    definition: Mapped[str] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(32), default=WorkflowStatus.RUNNING.value)
    current_step: Mapped[str | None] = mapped_column(String(255), nullable=True)
    state: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    version: Mapped[int] = mapped_column(Integer, default=0)
    result: Mapped[dict | None] = mapped_column(PortableJSON, nullable=True)
    error: Mapped[str | None] = mapped_column(String(1024), nullable=True)


class ProcessedAdvanceORM(Base):
    """Dedup marker: an advance is applied at most once per causation event."""

    __tablename__ = "processed_advances"

    workflow_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    causation_event_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)


@dataclass(slots=True)
class _SessionBridge:
    """Minimal UoW-shaped shim so ``TaskQueue.enqueue`` joins our transaction.

    ``SqliteTaskQueue.enqueue`` reads ``uow.session`` when a uow is supplied and
    does not commit; passing this bridge lets the dispatched task INSERT land in
    the same transaction as the instance update and the dedup marker.
    """

    session: AsyncSession


class StateMachineWorkflowEngine(WorkflowEngine):
    """Durable state-machine WorkflowEngine over `workflow_instances`."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        queue: TaskQueue,
        clock: Clock,
        logger=None,
    ) -> None:
        self._session_factory = session_factory
        self._queue = queue
        self._clock = clock
        self._logger = logger or get_logger(__name__)
        self._reducers: dict[str, Reducer] = {}
        self._pipelines: dict[str, PipelineConfig] = {}
        self._triggers: dict[str, PipelineConfig] = {}

    def register(self, pipeline: PipelineConfig | str, reducer: Reducer) -> None:
        """D1: store the pipeline (for its trigger_event) and its reducer.

        Accepts a ``PipelineConfig`` — the D1 path used by T20 wiring, which
        enables start-on-trigger — OR a bare workflow *name* (the legacy /
        explicit-start path, e.g. T23's concurrent-double-delivery test that
        calls ``start()`` itself and never relies on auto-start). A name-form
        registration wires NO trigger, so ``on_event`` only advances an already
        existing instance for it.
        """
        if isinstance(pipeline, PipelineConfig):
            self._pipelines[pipeline.name] = pipeline
            self._reducers[pipeline.name] = reducer
            self._triggers[pipeline.trigger_event] = pipeline
        else:
            self._reducers[pipeline] = reducer

    async def start(
        self,
        workflow: str,
        input: dict,
        *,
        workflow_id: str,
        tenant_id: uuid.UUID,
        idempotency_key: str | None = None,
    ) -> str:
        if workflow not in self._reducers:
            raise InvariantViolation(f"unknown workflow {workflow!r}")
        try:
            async with self._session_factory() as session:
                async with session.begin():
                    session.add(
                        WorkflowInstanceORM(
                            workflow_id=workflow_id,
                            tenant_id=tenant_id,
                            definition=workflow,
                            status=WorkflowStatus.RUNNING.value,
                            current_step=None,
                            state=dict(input or {}),
                            version=0,
                            result=None,
                            error=None,
                        )
                    )
        except IntegrityError:
            # PK(workflow_id) already present -> start is idempotent (D1).
            self._logger.info("workflow.start.idempotent", workflow_id=workflow_id)
        return workflow_id

    async def get_state(self, workflow_id: str) -> WorkflowState:
        async with self._session_factory() as session:
            inst = await session.get(WorkflowInstanceORM, workflow_id)
        if inst is None:
            raise InvariantViolation(f"workflow {workflow_id!r} not found")
        return self._to_state(inst)

    async def cancel(self, workflow_id: str, *, reason: str | None = None) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                inst = await session.get(
                    WorkflowInstanceORM, workflow_id, with_for_update=True
                )
                if inst is None:
                    raise InvariantViolation(f"workflow {workflow_id!r} not found")
                if inst.status in _TERMINAL:
                    self._logger.info(
                        "workflow.cancel.noop", workflow_id=workflow_id, status=inst.status
                    )
                    return
                inst.status = WorkflowStatus.CANCELED.value
                inst.error = reason
                inst.version += 1

    async def on_event(self, meta: EventMeta, event: DomainEvent) -> None:
        payload = event.model_dump(mode="json")
        # D2: route EVERY workflow event by the movie, never by meta.aggregate_id
        # (which is the clip id for clip.discovered).
        movie_id = payload.get("movie_id")
        if movie_id is None:
            self._logger.warning(
                "workflow.event.no_movie_id", event_type=meta.event_type
            )
            return
        workflow_id = f"movie:{movie_id}"
        log = self._logger.bind(
            workflow_id=workflow_id,
            event_type=meta.event_type,
            causation_event_id=str(meta.event_id),
            correlation_id=str(meta.correlation_id),
        )

        # D1: if this is a pipeline trigger, idempotently start the instance,
        # seeding the reducer state (incl. the run correlation_id, D3).
        pipeline = self._triggers.get(meta.event_type)
        if pipeline is not None:
            seed = {
                "tenant_id": str(meta.tenant_id),
                "entity_type": "movie",
                "entity_id": str(movie_id),
                "workflow_id": workflow_id,
                "correlation_id": str(meta.correlation_id),
            }
            await self.start(
                pipeline.name,
                seed,
                workflow_id=workflow_id,
                tenant_id=meta.tenant_id,
                idempotency_key=str(meta.event_id),
            )

        async with self._session_factory() as session:
            try:
                async with session.begin():
                    inst = await session.get(
                        WorkflowInstanceORM, workflow_id, with_for_update=True
                    )
                    if inst is None:
                        log.warning("workflow.event.no_instance")
                        return
                    if inst.status in _TERMINAL:
                        log.info("workflow.event.terminal", status=inst.status)
                        return

                    # Dedup on (workflow_id, causation_event_id): serialized by the
                    # row lock above, so the second delivery sees the marker.
                    marker = await session.get(
                        ProcessedAdvanceORM, (workflow_id, meta.event_id)
                    )
                    if marker is not None:
                        log.info("workflow.event.duplicate")
                        return

                    reducer = self._reducers.get(inst.definition)
                    if reducer is None:
                        raise InvariantViolation(
                            f"no reducer registered for {inst.definition!r}"
                        )

                    state = dict(inst.state or {})
                    commands = reducer(state, meta.event_type, payload)

                    # Always mark the causation event as processed to keep redelivery
                    # a strict no-op, even for events the reducer ignores.
                    session.add(
                        ProcessedAdvanceORM(
                            workflow_id=workflow_id, causation_event_id=meta.event_id
                        )
                    )

                    # Write the (possibly mutated-in-place) reducer state back BEFORE
                    # the no-command early return. A count-join stage (D4) mutates
                    # `state` (e.g. appends to `_join_ids`) and returns `[]` on every
                    # collecting event until the expected count is reached; if we
                    # returned early without persisting `state` here, that
                    # accumulation would be silently discarded on commit while the
                    # dedup marker above is still written -- so redelivery would
                    # skip the event as a duplicate and the lost progress could
                    # never be recovered, permanently stalling the join. Persisting
                    # unconditionally (both branches, same transaction) closes that
                    # gap; only the command-path bumps `version` below, unchanged.
                    inst.state = state
                    if not commands:
                        log.info("workflow.event.ignored")
                        return

                    correlation_id = state.get("correlation_id")
                    for cmd in commands:
                        await self._apply(cmd, inst, session, correlation_id)
                    inst.version += 1
                    log.info(
                        "workflow.advanced",
                        version=inst.version,
                        status=inst.status,
                        current_step=inst.current_step,
                    )
            except IntegrityError:
                # Concurrent-duplicate backstop: the `marker is None` pre-check
                # above is only a fast path -- two concurrent deliveries of the
                # SAME event can both pass it before either commits, and the
                # loser hits this ProcessedAdvance composite-PK conflict at
                # commit instead; treat it the same as the pre-check hit, a
                # dedup no-op.
                await session.rollback()
                log.info("workflow.event.duplicate_race")
                return

    async def _apply(
        self,
        cmd: Command,
        inst: WorkflowInstanceORM,
        session: AsyncSession,
        correlation_id: str | None,
    ) -> None:
        if cmd.kind == "dispatch":
            # D3: stamp the run correlation onto the dispatched task so the
            # worker (via WorkerRunner.bind_correlation) emits events under it.
            if correlation_id is not None:
                cmd.spec.correlation_id = uuid.UUID(str(correlation_id))
            await self._queue.enqueue(cmd.spec, uow=_SessionBridge(session=session))
            inst.current_step = cmd.spec.worker
        elif cmd.kind == "complete":
            inst.status = WorkflowStatus.COMPLETED.value
            inst.result = dict(cmd.result)
            inst.current_step = None
        elif cmd.kind == "fail":
            inst.status = WorkflowStatus.FAILED.value
            inst.error = cmd.error
        else:  # pragma: no cover - discriminated union is exhaustive
            raise InvariantViolation(f"unknown command kind {cmd.kind!r}")

    def _to_state(self, inst: WorkflowInstanceORM) -> WorkflowState:
        return WorkflowState(
            workflow_id=inst.workflow_id,
            tenant_id=inst.tenant_id,
            status=WorkflowStatus(inst.status),
            current_step=inst.current_step,
            state=dict(inst.state or {}),
            result=inst.result,
            error=inst.error,
        )
