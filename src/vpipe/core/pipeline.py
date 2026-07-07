"""Config-driven pipeline definitions and a generic, DAG-ready reducer.

A :class:`PipelineConfig` is an ordered list of stages. :func:`build_reducer`
turns it into a :data:`~vpipe.core.ports.workflow.Reducer` — a pure function
``(state, event_type, payload) -> list[Command]`` that the workflow engine runs
inside its advance transaction. Returning a *list* of commands is what makes the
seam DAG-ready: a single event can fan out into N dispatched tasks, and a
terminal stage can *join* on a count of result events before completing.
"""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

import yaml
from pydantic import BaseModel, ConfigDict, Field

from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.task_queue import TaskSpec
from vpipe.core.ports.workflow import Command, Complete, DispatchTask, Reducer

logger = get_logger(__name__)

# Reducer-managed keys inside the engine-persisted ``state`` dict.
_STAGE_INDEX = "current_stage_index"
_PENDING = "pending"
_JOIN_EXPECTED = "_join_expected"
_JOIN_IDS = "_join_ids"


class PipelineStage(BaseModel):
    """One ordered step of a pipeline."""

    model_config = ConfigDict(extra="forbid")

    name: str
    worker: str
    on_event: str  # the result event that completes this stage
    fan_out: bool = False
    join_count_from: str | None = None  # D4: list key in the PRIOR stage's payload


class PipelineConfig(BaseModel):
    """An ordered pipeline definition (loadable from YAML)."""

    model_config = ConfigDict(extra="forbid")

    name: str
    trigger_event: str
    stages: list[PipelineStage] = Field(min_length=1)


def _first_list(payload: dict) -> list:
    """Return the first list-valued entry in `payload` for a fan-out stage."""
    for value in payload.values():
        if isinstance(value, list):
            return value
    raise InvariantViolation(
        "fan_out stage requires a list-valued item in the event payload"
    )


def build_reducer(config: PipelineConfig) -> Reducer:
    """Return a reducer that advances `config`'s stages.

    The returned callable mutates `state` in place (``current_stage_index``,
    ``pending``, and — for a join stage — ``_join_expected``/``_join_ids``) and
    returns the commands the engine must execute.
    """

    stages = config.stages

    def _dispatch(state: dict, index: int, payload: dict) -> list[Command]:
        stage = stages[index]
        state[_STAGE_INDEX] = index
        # Advancing INTO a join stage: seed the counters from the PRIOR stage's
        # payload (e.g. movie.analyzed.candidate_spans), then dispatch this stage.
        if stage.join_count_from is not None:
            items = payload.get(stage.join_count_from) or []
            if not items:
                # Nothing will ever emit the join events: complete now instead of
                # dispatching a stage that can never join (deadlock otherwise).
                state[_STAGE_INDEX] = len(stages)
                return [Complete(result={"clip_ids": []})]
            state[_JOIN_EXPECTED] = len(items)
            state[_JOIN_IDS] = []
        base = {
            "tenant_id": UUID(str(state["tenant_id"])),
            "worker": stage.worker,
            "entity_type": state["entity_type"],
            "entity_id": state["entity_id"],
            "workflow_id": state.get("workflow_id"),
        }
        if stage.fan_out:
            items = _first_list(payload)
            state[_PENDING] = len(items)
            return [
                DispatchTask(spec=TaskSpec(**base, payload={"item": item}))
                for item in items
            ]
        state[_PENDING] = 1
        return [DispatchTask(spec=TaskSpec(**base, payload=dict(payload)))]

    def reduce(state: dict, event_type: str, payload: dict) -> list[Command]:
        index = int(state.get(_STAGE_INDEX, -1))
        # 1. Not started yet: only the trigger event starts stage 0.
        if index < 0:
            if event_type == config.trigger_event:
                return _dispatch(state, 0, payload)
            return []
        # 2. Already terminal.
        if index >= len(stages):
            return []
        # 3. Only the current stage's completion event advances the pipeline.
        current = stages[index]
        if event_type != current.on_event:
            return []
        # 4a. A join stage stays put, collecting clip ids, until it has them all.
        if current.join_count_from is not None:
            join_ids = list(state.get(_JOIN_IDS, []))
            join_ids.append(payload["clip_id"])
            state[_JOIN_IDS] = join_ids
            if len(join_ids) >= int(state.get(_JOIN_EXPECTED, 0)):
                state[_STAGE_INDEX] = index + 1
                return [Complete(result={"clip_ids": join_ids})]
            return []
        # 4b. A fan-out stage advances only once every branch has reported.
        if current.fan_out:
            state[_PENDING] = int(state.get(_PENDING, 1)) - 1
            if state[_PENDING] > 0:
                return []
        # 4c. Advance to the next stage, or complete on the last one.
        next_index = index + 1
        if next_index >= len(stages):
            state[_STAGE_INDEX] = next_index
            return [Complete(result=dict(payload))]
        return _dispatch(state, next_index, payload)

    return reduce


def load_pipeline(path: str | Path) -> PipelineConfig:
    """Load and validate a pipeline definition from a YAML file.

    Raises `InvariantViolation` if the file does not contain a YAML mapping.
    """
    file_path = Path(path)
    raw = yaml.safe_load(file_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise InvariantViolation(
            f"pipeline file {file_path} must contain a YAML mapping, got {type(raw).__name__}"
        )
    config = PipelineConfig.model_validate(raw)
    logger.info(
        "pipeline.loaded",
        pipeline=config.name,
        stages=len(config.stages),
        path=str(file_path),
    )
    return config
