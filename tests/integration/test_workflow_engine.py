"""Integration tests for the SQLite-backed StateMachineWorkflowEngine."""
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select

from vpipe.core.clock import SystemClock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.pipeline import PipelineConfig, PipelineStage, build_reducer
from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import Complete, DispatchTask, WorkflowStatus
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.task_store import SqliteTaskQueue, TaskORM  # noqa: F401 (registers TaskORM)
from vpipe.persistence.workflow_store import (
    StateMachineWorkflowEngine,
    WorkflowInstanceORM,
)


# --- test integration events (extra=forbid enforced by DomainEvent) ---
class StartEvt(DomainEvent):
    event_type = "start.evt"
    movie_id: str


class Stage1Done(DomainEvent):
    event_type = "stage1.done"
    movie_id: str


class Stage2Done(DomainEvent):
    event_type = "stage2.done"
    movie_id: str


# --- events for the count-join regression test (real build_reducer, D4) ---
class JoinTriggerEvt(DomainEvent):
    event_type = "join.start"
    movie_id: str


class JoinPrepDone(DomainEvent):
    event_type = "join.prep.done"
    movie_id: str
    candidate_spans: list[list[float]]


class JoinClipDiscovered(DomainEvent):
    event_type = "join.clip.discovered"
    movie_id: str
    clip_id: str


def make_test_pipeline() -> PipelineConfig:
    """A linear 2-stage pipeline whose trigger is `start.evt`."""
    return PipelineConfig(
        name="wf2",
        trigger_event="start.evt",
        stages=[
            PipelineStage(name="s1", worker="w1", on_event="stage1.done"),
            PipelineStage(name="s2", worker="w2", on_event="stage2.done"),
        ],
    )


def make_join_pipeline() -> PipelineConfig:
    """A 2-stage pipeline whose 2nd stage is a real D4 count-join.

    Mirrors the shape of the real `clip_pipeline.yaml`'s `discover` stage: a
    `prep` stage's result event carries `candidate_spans`, seeding the join's
    expected count; the join stage then collects `clip.discovered`-shaped
    events one at a time (mutating `state["_join_ids"]` in place, returning NO
    commands) until the expected count is reached, at which point it Completes.
    Uses the real `build_reducer` (not a hand-rolled reducer) so this test
    exercises the exact reducer shape that surfaced the bug in production.
    """
    return PipelineConfig(
        name="wf_join",
        trigger_event="join.start",
        stages=[
            PipelineStage(name="prep", worker="prep_worker", on_event="join.prep.done"),
            PipelineStage(
                name="join",
                worker="join_worker",
                on_event="join.clip.discovered",
                join_count_from="candidate_spans",
            ),
        ],
    )


def make_reducer(tenant_id: uuid.UUID, movie_id: uuid.UUID, workflow_id: str):
    """A linear 2-stage reducer that mutates `state` and returns commands.

    Ignores the engine-seeded keys (tenant_id/entity_*/correlation_id) and tracks
    its own progress in `state["i"]`, so it exercises the engine independently of
    the T7 generic reducer.
    """

    def reducer(state: dict, event_type: str, payload: dict):
        idx = state.get("i", 0)
        if event_type == "start.evt" and idx == 0:
            state["i"] = 1
            return [DispatchTask(spec=TaskSpec(
                tenant_id=tenant_id, worker="w1", entity_type="movie",
                entity_id=str(movie_id), workflow_id=workflow_id))]
        if event_type == "stage1.done" and idx == 1:
            state["i"] = 2
            return [DispatchTask(spec=TaskSpec(
                tenant_id=tenant_id, worker="w2", entity_type="movie",
                entity_id=str(movie_id), workflow_id=workflow_id))]
        if event_type == "stage2.done" and idx == 2:
            state["i"] = 3
            return [Complete(result={"done": True})]
        return []

    return reducer


def meta_for(event_type: str, tenant_id: uuid.UUID, movie_id: uuid.UUID,
             event_id: uuid.UUID | None = None,
             aggregate_id: uuid.UUID | None = None) -> EventMeta:
    return EventMeta(
        event_id=event_id or uuid.uuid4(),
        event_type=event_type,
        occurred_at=datetime.now(UTC),
        tenant_id=tenant_id,
        correlation_id=uuid.uuid4(),
        producer="test",
        aggregate_id=aggregate_id if aggregate_id is not None else movie_id,
    )


async def _row(session_factory, wid: str) -> WorkflowInstanceORM:
    async with session_factory() as s:
        row = await s.get(WorkflowInstanceORM, wid)
    assert row is not None
    return row


@pytest.fixture
def ids():
    mid = uuid.uuid4()
    tid = uuid.uuid4()
    return mid, tid, f"movie:{mid}"


@pytest.fixture
async def session_factory(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/wf.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield create_session_factory(engine)
    await engine.dispose()


@pytest.fixture
async def engine_and_queue(session_factory, ids):
    mid, tid, wid = ids
    clock = SystemClock()
    queue = SqliteTaskQueue(session_factory, clock)
    engine = StateMachineWorkflowEngine(session_factory, queue, clock)
    engine.register(make_test_pipeline(), make_reducer(tid, mid, wid))
    return engine, queue


async def test_start_on_trigger_creates_instance(engine_and_queue, session_factory, ids):
    engine, queue = engine_and_queue
    mid, tid, wid = ids

    # No explicit start(): the trigger event itself creates the instance AND
    # advances (dispatches stage 0) in one on_event call (D1).
    m = meta_for("start.evt", tid, mid)
    await engine.on_event(m, StartEvt(movie_id=str(mid)))

    async with session_factory() as s:
        count = await s.scalar(select(func.count()).select_from(WorkflowInstanceORM))
    assert count == 1

    row = await _row(session_factory, wid)
    assert row.status == WorkflowStatus.RUNNING.value
    assert row.version == 1                       # started + advanced once
    assert row.current_step == "w1"
    # D3: the run correlation is seeded from the trigger meta.
    assert row.state["correlation_id"] == str(m.correlation_id)

    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1                       # exactly one task enqueued in the same txn

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.RUNNING
    assert st.tenant_id == tid
    assert st.current_step == "w1"


async def test_start_on_trigger_is_idempotent(engine_and_queue, session_factory, ids):
    engine, queue = engine_and_queue
    mid, tid, wid = ids

    m = meta_for("start.evt", tid, mid)
    await engine.on_event(m, StartEvt(movie_id=str(mid)))
    await engine.on_event(m, StartEvt(movie_id=str(mid)))   # duplicate causation -> no double

    async with session_factory() as s:
        count = await s.scalar(select(func.count()).select_from(WorkflowInstanceORM))
    assert count == 1
    row = await _row(session_factory, wid)
    assert row.version == 1                        # advanced exactly once
    assert row.current_step == "w1"
    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1                        # exactly one task despite double trigger


async def test_cancel(engine_and_queue, ids):
    engine, _queue = engine_and_queue
    mid, tid, wid = ids
    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))

    await engine.cancel(wid, reason="stop")

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.CANCELED
    assert st.error == "stop"


async def test_get_state_missing_raises_invariant_violation(engine_and_queue):
    engine, _queue = engine_and_queue
    # T21's get_workflow handler catches InvariantViolation -> HTTP 404.
    with pytest.raises(InvariantViolation):
        await engine.get_state("movie:does-not-exist")


async def test_advance_and_dedup(engine_and_queue, session_factory, ids):
    engine, queue = engine_and_queue
    mid, tid, wid = ids
    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))
    row = await _row(session_factory, wid)
    assert row.version == 1
    assert row.current_step == "w1"
    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1  # exactly one task enqueued in the same txn

    # Same result event delivered twice (same causation_event_id) -> advance once.
    m2 = meta_for("stage1.done", tid, mid)
    await engine.on_event(m2, Stage1Done(movie_id=str(mid)))
    await engine.on_event(m2, Stage1Done(movie_id=str(mid)))  # duplicate -> dedup no-op

    row = await _row(session_factory, wid)
    assert row.version == 2            # bumped exactly once
    assert row.current_step == "w2"
    leased2 = await queue.dequeue("w2", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased2) == 1           # exactly one task despite double delivery


async def test_routes_by_payload_movie_id_not_aggregate_id(engine_and_queue, session_factory, ids):
    engine, _queue = engine_and_queue
    mid, tid, wid = ids
    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))

    # A result event whose aggregate_id is a DIFFERENT id (as `clip.discovered`
    # would carry the clip id), but whose payload.movie_id is the movie -> must
    # still route to movie:{mid} and advance (D2). The old aggregate_id-based
    # derivation would target movie:{other} and never advance.
    other_aggregate = uuid.uuid4()
    m = meta_for("stage1.done", tid, mid, aggregate_id=other_aggregate)
    await engine.on_event(m, Stage1Done(movie_id=str(mid)))

    row = await _row(session_factory, wid)
    assert row.version == 2
    assert row.current_step == "w2"


async def test_dispatched_task_carries_trigger_correlation_id(
    engine_and_queue, ids
):
    engine, queue = engine_and_queue
    mid, tid, wid = ids

    # D3: on_event seeds state["correlation_id"] from the trigger meta and
    # _apply stamps it onto the dispatched TaskSpec. Assert it lands on the
    # ENQUEUED task row (not just in workflow state) so the worker can
    # bind_correlation(leased.correlation_id) and emit events under the SAME
    # run correlation as the trigger.
    m = meta_for("start.evt", tid, mid)
    await engine.on_event(m, StartEvt(movie_id=str(mid)))

    leased = await queue.dequeue("w1", lease=timedelta(seconds=60), max_tasks=10)
    assert len(leased) == 1
    assert leased[0].correlation_id == m.correlation_id


async def test_reaches_completed_with_result(engine_and_queue, ids):
    engine, _queue = engine_and_queue
    mid, tid, wid = ids

    await engine.on_event(meta_for("start.evt", tid, mid), StartEvt(movie_id=str(mid)))
    await engine.on_event(meta_for("stage1.done", tid, mid), Stage1Done(movie_id=str(mid)))
    await engine.on_event(meta_for("stage2.done", tid, mid), Stage2Done(movie_id=str(mid)))

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.COMPLETED
    assert st.result == {"done": True}
    assert st.current_step is None


async def test_join_accumulation_persists_across_no_command_advances(
    session_factory, ids
):
    """Regression for the D4 join-persistence bug (Task 15, surfaced by T22 e2e).

    `on_event`'s reducer call mutates `state` in place (`_join_ids.append(...)`)
    but returns `[]` on every collecting `clip.discovered`-shaped event until the
    expected count is reached. The bug: the early `if not commands: return`
    guard ran BEFORE `inst.state = state` was assigned, so that in-place
    mutation was silently discarded on commit while the `ProcessedAdvanceORM`
    dedup marker was still written -- redelivery then skipped the event as a
    duplicate, so the lost accumulation was never recoverable and the join
    (hence the whole workflow) stalled forever short of COMPLETED.

    This test uses the real `build_reducer` with a `join_count_from` stage (the
    same construct as the production `clip_pipeline`), unlike the module's other
    tests which only exercise a 2-stage linear (command-every-event) reducer and
    so never advance PAST the `if not commands: return` guard -- that coverage
    gap is exactly what let the bug through.
    """
    mid, tid, wid = ids
    clock = SystemClock()
    queue = SqliteTaskQueue(session_factory, clock)
    engine = StateMachineWorkflowEngine(session_factory, queue, clock)
    engine.register(make_join_pipeline(), build_reducer(make_join_pipeline()))

    await engine.on_event(meta_for("join.start", tid, mid), JoinTriggerEvt(movie_id=str(mid)))

    spans = [[10.0, 25.0], [60.0, 78.0], [90.0, 120.0]]
    await engine.on_event(
        meta_for("join.prep.done", tid, mid),
        JoinPrepDone(movie_id=str(mid), candidate_spans=spans),
    )

    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.RUNNING
    assert st.current_step == "join_worker"
    assert st.state["_join_expected"] == 3
    assert st.state["_join_ids"] == []

    # 1st of 3 collecting events: reducer mutates state, returns [] -- exactly
    # the no-command advance the bug discarded. Persisted state must still show
    # the accumulation, and status must remain RUNNING.
    c1_meta = meta_for("join.clip.discovered", tid, mid)
    await engine.on_event(c1_meta, JoinClipDiscovered(movie_id=str(mid), clip_id="c1"))
    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.RUNNING
    assert st.state["_join_ids"] == ["c1"]

    # Redelivery of the SAME no-command event must still be a dedup no-op (the
    # ProcessedAdvanceORM marker is written on the no-command path too) --
    # confirms the fix didn't turn "always persist state" into "always
    # re-apply the reducer on redelivery".
    await engine.on_event(c1_meta, JoinClipDiscovered(movie_id=str(mid), clip_id="c1"))
    st = await engine.get_state(wid)
    assert st.state["_join_ids"] == ["c1"]

    # 2nd of 3 collecting events: accumulation must GROW from the state
    # persisted above, not reset to `["c2"]` or be lost -- proves the prior
    # no-command advance's mutated state was actually written back and
    # committed (the core of the bug).
    await engine.on_event(
        meta_for("join.clip.discovered", tid, mid),
        JoinClipDiscovered(movie_id=str(mid), clip_id="c2"),
    )
    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.RUNNING
    assert st.state["_join_ids"] == ["c1", "c2"]

    # 3rd (last) collecting event: join now has all expected ids -> Completes.
    await engine.on_event(
        meta_for("join.clip.discovered", tid, mid),
        JoinClipDiscovered(movie_id=str(mid), clip_id="c3"),
    )
    st = await engine.get_state(wid)
    assert st.status is WorkflowStatus.COMPLETED
    assert st.result == {"clip_ids": ["c1", "c2", "c3"]}
    assert st.current_step is None
