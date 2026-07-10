"""Wire workers, the workflow-engine event subscriptions, and the outbox relay.

Kept separate from ``container.py`` because worker/relay/engine processes are
launched outside the request cycle (CLI in T21) and only some processes need
these. The pipeline is loaded from ``config/pipelines/clip_pipeline.yaml`` and
compiled into the generic reducer — proving config -> execution. The engine owns
start-on-trigger (D1), so this module wires ``on_event`` to the trigger event
AND every stage result event; there is NO separate ``engine.start`` call.
"""
from __future__ import annotations

from pathlib import Path

from vpipe.composition.container import AppContainer
from vpipe.composition.platforms import build_publishers, resolve_platforms
from vpipe.contexts.movies.analysis import ClipRules
from vpipe.core.config import config_dir
from vpipe.core.observability import get_logger
from vpipe.core.pipeline import build_reducer, load_pipeline
from vpipe.core.ports.event_bus import Subscription
from vpipe.core.ports.video import RenderProfile
from vpipe.core.worker import Worker
from vpipe.persistence.outbox import OutboxRelay
from vpipe.workers.branding import Branding
from vpipe.workers.clip_discovery import ClipDiscovery
from vpipe.workers.library_scanner import LibraryScanner
from vpipe.workers.metadata import Metadata
from vpipe.workers.movie_analysis import MovieAnalysis
from vpipe.workers.publishing import Publishing
from vpipe.workers.qa import Qa
from vpipe.workers.subtitle import Subtitle
from vpipe.workers.transcription import Transcription
from vpipe.workers.video_cutter import VideoCutter

_log = get_logger("vpipe.composition.workers")

_WF_GROUP = "wf"


def _clip_pipeline_path() -> Path:
    """Return the on-disk path of the slice's pipeline definition."""
    return config_dir() / "pipelines" / "clip_pipeline.yaml"


def build_worker_registry(container: AppContainer) -> dict[str, Worker]:
    """Map ``task_type`` -> worker instance for the slice workers."""
    workers: list[Worker] = [
        LibraryScanner(),
        Transcription(),
        MovieAnalysis(
            rules=ClipRules(**container.settings.clip_rules.model_dump()),
            max_input_tokens=container.settings.llm.max_input_tokens,
        ),
        ClipDiscovery(),
        VideoCutter(
            profile=RenderProfile(
                mirror=container.settings.render.mirror,
                sharpen=container.settings.render.sharpen,
            )
        ),
        Subtitle(),
        Branding(
            music=container.settings.render.music,
            music_gain_db=container.settings.render.music_gain_db,
        ),
        Metadata(),
        Qa(),
        Publishing(
            publishers=build_publishers(container.settings),
            privacy={p.name: p.privacy_status
                     for p in resolve_platforms(container.settings)},
        ),
    ]
    return {worker.task_type: worker for worker in workers}


async def subscribe_workflow_engine(container: AppContainer) -> list[Subscription]:
    """Register the pipeline reducer and subscribe the engine to its events.

    Registers the whole ``PipelineConfig`` with the engine (D1 — so it knows the
    trigger_event) and subscribes the engine's ``on_event`` handler (competing
    group ``wf``) to the trigger event plus every stage result event. The engine
    auto-starts the instance on the trigger; there is NO separate start call.
    Returns the live subscriptions so the caller can unsubscribe on shutdown.
    """
    config = load_pipeline(_clip_pipeline_path())
    reducer = build_reducer(config)
    container.workflow_engine.register(config, reducer)

    event_types = [config.trigger_event, *(stage.on_event for stage in config.stages)]
    subscriptions: list[Subscription] = []
    for event_type in dict.fromkeys(event_types):  # de-dupe, preserve order
        subscription = await container.bus.subscribe(
            event_type,
            container.workflow_engine.on_event,
            group=_WF_GROUP,
        )
        subscriptions.append(subscription)
    _log.info(
        "workflow_engine_subscribed",
        pipeline=config.name,
        event_types=list(dict.fromkeys(event_types)),
    )
    return subscriptions


def build_outbox_relay(container: AppContainer) -> OutboxRelay:
    """Construct the transactional-outbox relay bound to the container's bus."""
    return OutboxRelay(
        container.session_factory,
        container.bus,
        batch=100,
        logger=get_logger("vpipe.outbox"),
    )
