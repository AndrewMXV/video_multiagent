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
from pydantic import BaseModel, ConfigDict, Field, model_validator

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
    fan_out_from_join: bool = False  # D4: dispatch one task per id from the PRIOR join
    entity_type: str | None = None  # overrides state["entity_type"] when fan_out_from_join


class PipelineConfig(BaseModel):
    """An ordered pipeline definition (loadable from YAML)."""

    model_config = ConfigDict(extra="forbid")

    name: str
    trigger_event: str
    stages: list[PipelineStage] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_fan_out_from_join_adjacency(self) -> PipelineConfig:
        for i, stage in enumerate(self.stages):
            prev = self.stages[i - 1] if i > 0 else None
            collects = prev is not None and (
                prev.join_count_from is not None or prev.fan_out_from_join
            )
            if stage.fan_out_from_join and not collects:
                raise InvariantViolation(
                    f"stage {stage.name!r} has fan_out_from_join=True but is not "
                    "immediately preceded by an id-collecting stage (join_count_from "
                    "or fan_out_from_join)"
                )
        return self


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

    def _finish_join(state: dict, index: int, join_ids: list) -> list[Command]:
        """A join reached its count: advance into a fan_out_from_join stage, or complete."""
        next_index = index + 1
        if next_index < len(stages) and stages[next_index].fan_out_from_join:
            nxt = stages[next_index]
            state[_STAGE_INDEX] = next_index
            state[_JOIN_EXPECTED] = len(join_ids)
            state[_JOIN_IDS] = []
            base_entity_type = nxt.entity_type or state["entity_type"]
            return [
                DispatchTask(
                    spec=TaskSpec(
                        tenant_id=UUID(str(state["tenant_id"])),
                        worker=nxt.worker,
                        entity_type=base_entity_type,
                        entity_id=str(item_id),
                        workflow_id=state.get("workflow_id"),
                        payload={},
                    )
                )
                for item_id in join_ids
            ]
        state[_STAGE_INDEX] = len(stages)
        return [Complete(result={"clip_ids": join_ids})]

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
                return _finish_join(state, index, join_ids)
            return []
        # 4a'. A fan_out_from_join stage (a join fed by a prior join-advance)
        # collects ids the same way, then advances again or completes.
        if current.fan_out_from_join:
            join_ids = list(state.get(_JOIN_IDS, []))
            join_ids.append(payload["clip_id"])
            state[_JOIN_IDS] = join_ids
            if len(join_ids) >= int(state.get(_JOIN_EXPECTED, 0)):
                return _finish_join(state, index, join_ids)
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
