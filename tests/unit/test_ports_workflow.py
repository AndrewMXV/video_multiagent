"""Unit tests for the WorkflowEngine + Repository/UnitOfWork ports."""
from __future__ import annotations

import inspect
from uuid import uuid4

import pytest
from pydantic import TypeAdapter, ValidationError

from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import (
    Command,
    Complete,
    DispatchTask,
    Fail,
    WorkflowEngine,
    WorkflowState,
    WorkflowStatus,
)

_ADAPTER: TypeAdapter[Command] = TypeAdapter(Command)


def _task_spec() -> TaskSpec:
    return TaskSpec(
        tenant_id=uuid4(),
        worker="library_scanner",
        entity_type="movie",
        entity_id=str(uuid4()),
    )


def test_dispatch_command_parses_by_discriminator() -> None:
    spec = _task_spec()
    cmd = _ADAPTER.validate_python({"kind": "dispatch", "spec": spec.model_dump()})
    assert isinstance(cmd, DispatchTask)
    assert cmd.kind == "dispatch"
    assert cmd.spec.worker == "library_scanner"


def test_complete_command_parses_by_discriminator() -> None:
    cmd = _ADAPTER.validate_python({"kind": "complete", "result": {"clip_ids": ["a"]}})
    assert isinstance(cmd, Complete)
    assert cmd.result == {"clip_ids": ["a"]}


def test_complete_command_result_defaults_to_empty_dict() -> None:
    cmd = _ADAPTER.validate_python({"kind": "complete"})
    assert isinstance(cmd, Complete)
    assert cmd.result == {}


def test_fail_command_parses_by_discriminator() -> None:
    cmd = _ADAPTER.validate_python({"kind": "fail", "error": "boom"})
    assert isinstance(cmd, Fail)
    assert cmd.error == "boom"


def test_unknown_discriminator_is_rejected() -> None:
    with pytest.raises(ValidationError):
        _ADAPTER.validate_python({"kind": "nope", "error": "x"})


def test_dispatch_command_round_trips_through_serialization() -> None:
    cmd = DispatchTask(spec=_task_spec())
    dumped = cmd.model_dump()
    restored = _ADAPTER.validate_python(dumped)
    assert isinstance(restored, DispatchTask)
    assert restored.spec.entity_type == "movie"


def test_workflow_state_defaults() -> None:
    tenant_id = uuid4()
    state = WorkflowState(
        workflow_id="movie:1234",
        tenant_id=tenant_id,
        status=WorkflowStatus.RUNNING,
    )
    assert state.current_step is None
    assert state.state == {}
    assert state.result is None
    assert state.error is None
    assert state.status is WorkflowStatus.RUNNING


def test_workflow_status_string_values() -> None:
    assert WorkflowStatus.RUNNING == "running"
    assert WorkflowStatus.COMPLETED == "completed"
    assert WorkflowStatus.FAILED == "failed"
    assert WorkflowStatus.CANCELED == "canceled"
    assert WorkflowStatus.TERMINATED == "terminated"


def test_workflow_engine_abc_not_instantiable() -> None:
    with pytest.raises(TypeError):
        WorkflowEngine()  # type: ignore[abstract]


def test_workflow_engine_abstract_methods_declared() -> None:
    assert WorkflowEngine.__abstractmethods__ == frozenset(
        {"start", "get_state", "cancel"}
    )
    assert inspect.iscoroutinefunction(WorkflowEngine.start)
    assert inspect.iscoroutinefunction(WorkflowEngine.get_state)
    assert inspect.iscoroutinefunction(WorkflowEngine.cancel)


# --- Repository / UnitOfWork port tests --------------------------------------

from vpipe.contexts.clips.repository import ClipRepository  # noqa: E402
from vpipe.contexts.movies.repository import MovieRepository  # noqa: E402
from vpipe.core.ports.repository import (  # noqa: E402
    ProcessedTaskRepository,
    Repository,
    UnitOfWork,
)


def test_repository_is_a_protocol_with_generic_methods() -> None:
    # Protocols are not concrete: they cannot be instantiated as if concrete.
    assert hasattr(Repository, "_is_protocol")
    for method in ("add", "get", "update"):
        assert hasattr(Repository, method)


def test_processed_task_repository_protocol_methods() -> None:
    assert hasattr(ProcessedTaskRepository, "_is_protocol")
    for method in ("seen", "mark"):
        assert hasattr(ProcessedTaskRepository, method)


def test_movie_repository_declares_get_by_source_path() -> None:
    assert hasattr(MovieRepository, "get_by_source_path")


def test_clip_repository_declares_list_for_movie() -> None:
    assert hasattr(ClipRepository, "list_for_movie")


def test_unit_of_work_protocol_surface() -> None:
    assert hasattr(UnitOfWork, "_is_protocol")
    for member in (
        "session",
        "commit",
        "rollback",
        "add_event",
        "__aenter__",
        "__aexit__",
    ):
        assert hasattr(UnitOfWork, member)


def test_fake_unit_of_work_satisfies_protocol_shape() -> None:
    """A structural duck-typed UoW exposes the required attributes."""

    class _FakeUoW:
        def __init__(self) -> None:
            self.tenant = object()
            self.movies = object()
            self.clips = object()
            self.processed_tasks = object()
            self._session = object()
            self._events: list = []

        @property
        def session(self) -> object:
            return self._session

        async def __aenter__(self) -> _FakeUoW:
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        def add_event(self, event: object, meta: object) -> None:
            self._events.append((event, meta))

    uow = _FakeUoW()
    for attr in ("session", "tenant", "movies", "clips", "processed_tasks"):
        assert hasattr(uow, attr)
    assert callable(uow.commit)
    assert callable(uow.add_event)
