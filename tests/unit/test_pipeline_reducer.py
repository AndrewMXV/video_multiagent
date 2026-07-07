"""Unit tests for the config-driven pipeline reducer (no infra)."""

from __future__ import annotations

from pathlib import Path

import pytest

from vpipe.core.errors import InvariantViolation
from vpipe.core.pipeline import (
    PipelineConfig,
    PipelineStage,
    build_reducer,
    load_pipeline,
)
from vpipe.core.ports.workflow import Complete, DispatchTask

TENANT = "11111111-1111-1111-1111-111111111111"


def _linear_config() -> PipelineConfig:
    return PipelineConfig(
        name="clip_pipeline",
        trigger_event="movie.added",
        stages=[
            PipelineStage(
                name="scan", worker="library_scanner", on_event="movie.scanned"
            ),
            PipelineStage(
                name="analyze", worker="movie_analysis", on_event="movie.analyzed"
            ),
            PipelineStage(
                name="discover", worker="clip_discovery", on_event="clip.discovered"
            ),
        ],
    )


def _state() -> dict:
    return {
        "tenant_id": TENANT,
        "entity_type": "movie",
        "entity_id": "abc",
        "workflow_id": "movie:abc",
    }


def test_trigger_dispatches_first_stage() -> None:
    reduce = build_reducer(_linear_config())
    state = _state()
    cmds = reduce(state, "movie.added", {"movie_id": "abc"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "library_scanner"
    assert cmds[0].spec.entity_id == "abc"
    assert str(cmds[0].spec.tenant_id) == TENANT
    assert state["current_stage_index"] == 0


def test_stage_event_advances_to_next() -> None:
    reduce = build_reducer(_linear_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    cmds = reduce(state, "movie.scanned", {"movie_id": "abc", "duration": 120.0})
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "movie_analysis"
    assert state["current_stage_index"] == 1


def test_last_stage_event_completes() -> None:
    reduce = build_reducer(_linear_config())
    state = _state()
    reduce(state, "movie.added", {})
    reduce(state, "movie.scanned", {})
    reduce(state, "movie.analyzed", {})
    cmds = reduce(state, "clip.discovered", {"clip_id": "c1"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_id": "c1"}


def test_unknown_event_returns_empty() -> None:
    reduce = build_reducer(_linear_config())
    # before the trigger has fired
    assert reduce(_state(), "some.noise", {}) == []
    # after the pipeline has started
    state = _state()
    reduce(state, "movie.added", {})
    assert reduce(state, "some.random.event", {}) == []


def _fanout_config() -> PipelineConfig:
    return PipelineConfig(
        name="fanout_pipeline",
        trigger_event="movie.analyzed",
        stages=[
            PipelineStage(
                name="discover",
                worker="clip_discovery",
                on_event="clip.discovered",
                fan_out=True,
            ),
            PipelineStage(
                name="publish", worker="publisher", on_event="clip.published"
            ),
        ],
    )


def test_fan_out_emits_one_task_per_item() -> None:
    reduce = build_reducer(_fanout_config())
    state = _state()
    spans = [[10.0, 25.0], [60.0, 78.0], [90.0, 120.0]]
    cmds = reduce(state, "movie.analyzed", {"candidate_spans": spans})
    assert len(cmds) == len(spans)
    assert all(isinstance(c, DispatchTask) for c in cmds)
    assert [c.spec.payload["item"] for c in cmds] == spans
    assert state["pending"] == len(spans)


def test_fan_out_waits_for_all_branches() -> None:
    reduce = build_reducer(_fanout_config())
    state = _state()
    spans = [[10.0, 25.0], [60.0, 78.0]]
    reduce(state, "movie.analyzed", {"candidate_spans": spans})
    # First branch completes: still pending, no advance.
    assert reduce(state, "clip.discovered", {"clip_id": "c1"}) == []
    assert state["pending"] == 1
    # Second (last) branch completes: advance to next stage.
    cmds = reduce(state, "clip.discovered", {"clip_id": "c2"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "publisher"


def _join_config() -> PipelineConfig:
    return PipelineConfig(
        name="clip_pipeline",
        trigger_event="movie.added",
        stages=[
            PipelineStage(
                name="scan", worker="library_scanner", on_event="movie.scanned"
            ),
            PipelineStage(
                name="analyze", worker="movie_analysis", on_event="movie.analyzed"
            ),
            PipelineStage(
                name="discover",
                worker="clip_discovery",
                on_event="clip.discovered",
                join_count_from="candidate_spans",
            ),
        ],
    )


def test_join_stage_seeds_expected_from_prior_payload() -> None:
    reduce = build_reducer(_join_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    reduce(state, "movie.scanned", {"movie_id": "abc"})
    # Advancing INTO the join stage reads candidate_spans from movie.analyzed.
    cmds = reduce(
        state,
        "movie.analyzed",
        {"movie_id": "abc", "candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
    )
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "clip_discovery"
    assert state["_join_expected"] == 2
    assert state["_join_ids"] == []


def test_join_stays_until_last_clip_then_completes() -> None:
    reduce = build_reducer(_join_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    reduce(state, "movie.scanned", {"movie_id": "abc"})
    reduce(
        state,
        "movie.analyzed",
        {"movie_id": "abc", "candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
    )
    # N-1 (== 1) clip.discovered: stay in the stage, emit nothing.
    assert reduce(state, "clip.discovered", {"movie_id": "abc", "clip_id": "c1"}) == []
    assert state["_join_ids"] == ["c1"]
    # Nth (== 2) clip.discovered: Complete with all collected clip ids.
    cmds = reduce(state, "clip.discovered", {"movie_id": "abc", "clip_id": "c2"})
    assert len(cmds) == 1
    assert isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_ids": ["c1", "c2"]}
    assert len(cmds[0].result["clip_ids"]) == 2


def test_empty_join_source_completes_immediately_with_no_dispatch() -> None:
    reduce = build_reducer(_join_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    reduce(state, "movie.scanned", {"movie_id": "abc"})
    # Advancing INTO the join stage with an empty candidate_spans list: nothing
    # will ever emit clip.discovered, so complete now instead of deadlocking.
    cmds = reduce(
        state, "movie.analyzed", {"movie_id": "abc", "candidate_spans": []}
    )
    assert len(cmds) == 1
    assert isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_ids": []}
    # terminal: further events are ignored
    assert reduce(state, "clip.discovered", {"clip_id": "x"}) == []


def test_load_pipeline_parses_yaml(tmp_path: Path) -> None:
    text = """
name: clip_pipeline
trigger_event: movie.added
stages:
  - name: scan
    worker: library_scanner
    on_event: movie.scanned
  - name: analyze
    worker: movie_analysis
    on_event: movie.analyzed
  - name: discover
    worker: clip_discovery
    on_event: clip.discovered
    join_count_from: candidate_spans
"""
    path = tmp_path / "clip_pipeline.yaml"
    path.write_text(text, encoding="utf-8")

    config = load_pipeline(path)

    assert config.name == "clip_pipeline"
    assert config.trigger_event == "movie.added"
    assert [s.worker for s in config.stages] == [
        "library_scanner",
        "movie_analysis",
        "clip_discovery",
    ]
    assert config.stages[2].join_count_from == "candidate_spans"
    # The loaded config drives the same reducer as hand-built ones.
    reduce = build_reducer(config)
    cmds = reduce(
        {
            "tenant_id": TENANT,
            "entity_type": "movie",
            "entity_id": "abc",
            "workflow_id": "movie:abc",
        },
        "movie.added",
        {},
    )
    assert len(cmds) == 1
    assert isinstance(cmds[0], DispatchTask)
    assert cmds[0].spec.worker == "library_scanner"


# --- join-advance into fan_out_from_join (render-style second join) --------


def _render_config() -> PipelineConfig:
    return PipelineConfig(
        name="render_pipeline",
        trigger_event="movie.added",
        stages=[
            PipelineStage(
                name="analyze", worker="movie_analysis", on_event="movie.analyzed"
            ),
            PipelineStage(
                name="discover",
                worker="clip_discovery",
                on_event="clip.discovered",
                join_count_from="candidate_spans",
            ),
            PipelineStage(
                name="render",
                worker="video_cutter",
                on_event="clip.rendered",
                fan_out_from_join=True,
                entity_type="clip",
            ),
        ],
    )


def _started_state() -> dict:
    """Trigger fired, advanced through analyze into discover, _join_expected=2."""
    reduce = build_reducer(_render_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    reduce(
        state,
        "movie.analyzed",
        {"movie_id": "abc", "candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
    )
    return state


def _state_in_render_stage(expected: int = 2) -> dict:
    """Discover join has already advanced into the render (fan_out_from_join) stage."""
    state = _started_state()
    reduce = build_reducer(_render_config())
    for i in range(expected):
        reduce(state, "clip.discovered", {"clip_id": f"c{i + 1}", "movie_id": "abc"})
    return state


def test_join_advances_into_fan_out_from_join_stage() -> None:
    state = _started_state()  # trigger fired, advanced to discover, _join_expected=2
    reduce = build_reducer(_render_config())
    # feed both clip.discovered events:
    assert reduce(state, "clip.discovered", {"clip_id": "c1", "movie_id": "abc"}) == []
    cmds = reduce(state, "clip.discovered", {"clip_id": "c2", "movie_id": "abc"})
    # join complete -> NOT Complete; one DispatchTask per clip id, entity_type=clip
    assert [c.kind for c in cmds] == ["dispatch", "dispatch"]
    assert sorted(c.spec.entity_id for c in cmds) == ["c1", "c2"]
    assert all(c.spec.entity_type == "clip" and c.spec.worker == "video_cutter" for c in cmds)
    assert state["_join_expected"] == 2 and state["_join_ids"] == []


def test_render_join_completes_with_same_result_shape() -> None:
    state = _state_in_render_stage(expected=2)
    reduce = build_reducer(_render_config())
    assert reduce(state, "clip.rendered", {"clip_id": "c1", "movie_id": "abc"}) == []
    (done,) = reduce(state, "clip.rendered", {"clip_id": "c2", "movie_id": "abc"})
    assert done.kind == "complete" and sorted(done.result["clip_ids"]) == ["c1", "c2"]


def test_empty_discovery_join_still_completes_without_render_dispatch() -> None:
    reduce = build_reducer(_render_config())
    state = _state()
    reduce(state, "movie.added", {"movie_id": "abc"})
    # movie.analyzed with candidate_spans=[] -> Complete({"clip_ids": []}), zero dispatches
    cmds = reduce(state, "movie.analyzed", {"movie_id": "abc", "candidate_spans": []})
    assert len(cmds) == 1
    assert isinstance(cmds[0], Complete)
    assert cmds[0].result == {"clip_ids": []}
    # terminal: nothing will ever dispatch clip.discovered/clip.rendered
    assert reduce(state, "clip.discovered", {"clip_id": "x"}) == []
    assert reduce(state, "clip.rendered", {"clip_id": "x"}) == []


def _config_where_render_follows_non_join_stage() -> dict:
    return {
        "name": "bad_pipeline",
        "trigger_event": "movie.added",
        "stages": [
            {
                "name": "analyze",
                "worker": "movie_analysis",
                "on_event": "movie.analyzed",
            },
            {
                "name": "render",
                "worker": "video_cutter",
                "on_event": "clip.rendered",
                "fan_out_from_join": True,
                "entity_type": "clip",
            },
        ],
    }


def test_fan_out_from_join_requires_preceding_join_stage() -> None:
    with pytest.raises(InvariantViolation):
        PipelineConfig.model_validate(_config_where_render_follows_non_join_stage())


# --- chained fan_out_from_join (render -> subtitle) -------------------------


def _chained_config() -> PipelineConfig:
    """analyze -> discover(join_count_from) -> render(fan_out_from_join) ->
    subtitle(fan_out_from_join). `subtitle`'s predecessor `render` is itself an
    id-collecting stage (fan_out_from_join), not a `join_count_from` stage — this
    is exactly the case the generalized adjacency validator must accept.
    """
    return PipelineConfig(
        name="chained_pipeline",
        trigger_event="movie.added",
        stages=[
            PipelineStage(
                name="analyze", worker="movie_analysis", on_event="movie.analyzed"
            ),
            PipelineStage(
                name="discover",
                worker="clip_discovery",
                on_event="clip.discovered",
                join_count_from="candidate_spans",
            ),
            PipelineStage(
                name="render",
                worker="video_cutter",
                on_event="clip.rendered",
                fan_out_from_join=True,
                entity_type="clip",
            ),
            PipelineStage(
                name="subtitle",
                worker="subtitle",
                on_event="clip.subtitled",
                fan_out_from_join=True,
                entity_type="clip",
            ),
        ],
    )


def test_chained_fan_out_from_join_validates() -> None:
    # Must NOT raise: render's predecessor (discover) has join_count_from; subtitle's
    # predecessor (render) has fan_out_from_join. Both are id-collecting stages.
    config = _chained_config()
    assert [s.name for s in config.stages] == [
        "analyze",
        "discover",
        "render",
        "subtitle",
    ]


def test_fan_out_from_join_after_plain_stage_still_raises() -> None:
    # A fan_out_from_join stage directly after a plain (non-collecting) linear
    # stage must still raise, even with the generalized adjacency check.
    with pytest.raises(InvariantViolation):
        PipelineConfig.model_validate(_config_where_render_follows_non_join_stage())


def test_full_chain_drive_analyze_discover_render_subtitle() -> None:
    """Drives the full chained pipeline end to end through the UNCHANGED reducer:
    trigger -> analyze -> discovery join (2 clip.discovered) -> render fan-out
    (2 dispatches) -> 2 clip.rendered -> subtitle fan-out (2 dispatches) ->
    2 clip.subtitled -> Complete. Proves `_finish_join` chaining needs zero
    reducer-logic changes for a second fan_out_from_join hop.
    """
    config = _chained_config()
    reduce = build_reducer(config)
    state = _state()

    # trigger -> analyze dispatch
    cmds = reduce(state, "movie.added", {"movie_id": "abc"})
    assert len(cmds) == 1
    assert cmds[0].kind == "dispatch"
    assert cmds[0].spec.worker == "movie_analysis"
    assert state["current_stage_index"] == 0

    # movie.analyzed -> advance into discover (join_count_from), seeding the join.
    cmds = reduce(
        state,
        "movie.analyzed",
        {"movie_id": "abc", "candidate_spans": [[10.0, 25.0], [60.0, 78.0]]},
    )
    assert len(cmds) == 1
    assert cmds[0].kind == "dispatch"
    assert cmds[0].spec.worker == "clip_discovery"
    assert state["current_stage_index"] == 1
    assert state["_join_expected"] == 2
    assert state["_join_ids"] == []

    # first clip.discovered: join stays put.
    assert reduce(state, "clip.discovered", {"clip_id": "c1", "movie_id": "abc"}) == []
    assert state["_join_ids"] == ["c1"]

    # second (last) clip.discovered -> discovery join completes -> advances into
    # render (fan_out_from_join): one dispatch per discovered clip id.
    cmds = reduce(state, "clip.discovered", {"clip_id": "c2", "movie_id": "abc"})
    assert [c.kind for c in cmds] == ["dispatch", "dispatch"]
    assert sorted(c.spec.entity_id for c in cmds) == ["c1", "c2"]
    assert all(
        c.spec.worker == "video_cutter" and c.spec.entity_type == "clip"
        for c in cmds
    )
    assert state["current_stage_index"] == 2
    # render join reseeded from the SAME clip ids the discovery join produced.
    assert state["_join_expected"] == 2
    assert state["_join_ids"] == []

    # first clip.rendered: join stays put.
    assert reduce(state, "clip.rendered", {"clip_id": "c1"}) == []
    assert state["_join_ids"] == ["c1"]

    # second (last) clip.rendered -> render join completes -> advances into
    # subtitle (fan_out_from_join): one dispatch per rendered clip id, worker
    # "subtitle", entity_type "clip", entity ids == the same clip ids.
    cmds = reduce(state, "clip.rendered", {"clip_id": "c2"})
    assert [c.kind for c in cmds] == ["dispatch", "dispatch"]
    assert sorted(c.spec.entity_id for c in cmds) == ["c1", "c2"]
    assert all(
        c.spec.worker == "subtitle" and c.spec.entity_type == "clip" for c in cmds
    )
    assert state["current_stage_index"] == 3
    assert state["_join_expected"] == 2
    assert state["_join_ids"] == []

    # first clip.subtitled: join stays put.
    assert reduce(state, "clip.subtitled", {"clip_id": "c1"}) == []
    assert state["_join_ids"] == ["c1"]

    # second (last) clip.subtitled -> subtitle join completes -> pipeline Complete
    # with the final clip ids (same ids across every join boundary).
    (done,) = reduce(state, "clip.subtitled", {"clip_id": "c2"})
    assert done.kind == "complete"
    assert sorted(done.result["clip_ids"]) == ["c1", "c2"]
    assert state["current_stage_index"] == len(config.stages)
    # terminal: further events are ignored
    assert reduce(state, "clip.subtitled", {"clip_id": "x"}) == []
