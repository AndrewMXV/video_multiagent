"""Adapter tables — the ONLY module besides container/workers that names
concrete adapters. ``build_container`` selects one callable per seam by the
matching config knob. Realistic adapters (postgres/redis/minio) are added to
these tables in T23 without touching the container logic.
"""
from __future__ import annotations

from collections.abc import Callable

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.core.clock import Clock, SystemClock
from vpipe.core.config import Settings
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus
from vpipe.core.ports.plugins import PluginFactory
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.ports.workflow import WorkflowEngine
from vpipe.eventbus.in_memory import InMemoryEventBus
from vpipe.eventbus.redis_streams import RedisStreamsEventBus
from vpipe.persistence.task_store import SqliteTaskQueue
from vpipe.persistence.task_store_postgres import PostgresTaskQueue
from vpipe.persistence.workflow_store import StateMachineWorkflowEngine
from vpipe.plugins.llm_fake import FakeLlmFactory
from vpipe.plugins.llm_openai import OpenAiLlmFactory
from vpipe.plugins.publisher_fake import FakePublisherFactory
from vpipe.plugins.publisher_youtube import YouTubePublisherFactory
from vpipe.plugins.storage_local_fs import LocalFsStorageFactory
from vpipe.plugins.storage_minio import MinioStorageFactory
from vpipe.plugins.stt_fake import FakeSttFactory
from vpipe.plugins.stt_openai import OpenAiSttFactory
from vpipe.plugins.stt_whisper_local import WhisperLocalSttFactory
from vpipe.plugins.video_fake import FakeVideoFactory
from vpipe.plugins.video_ffmpeg import FfmpegVideoFactory


def _build_in_memory_bus(settings: Settings) -> EventBus:
    """Construct the local asyncio in-process event bus."""
    return InMemoryEventBus()


def _build_redis_bus(settings: Settings) -> EventBus:
    """Construct the Redis Streams event bus (docker profile)."""
    return RedisStreamsEventBus(settings.event_bus.url, clock=SystemClock())


def _build_sqlite_queue(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    clock: Clock,
) -> TaskQueue:
    """Construct the SQLite-backed durable task queue."""
    return SqliteTaskQueue(session_factory, clock)


def _build_postgres_queue(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    clock: Clock,
) -> TaskQueue:
    """Construct the Postgres-backed durable task queue (docker profile)."""
    return PostgresTaskQueue(session_factory, clock)


def _build_state_machine_engine(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    queue: TaskQueue,
    clock: Clock,
) -> WorkflowEngine:
    """Construct the state-machine workflow engine (advances via reducer)."""
    return StateMachineWorkflowEngine(
        session_factory, queue, clock, get_logger("vpipe.workflow")
    )


EVENT_BUS_ADAPTERS: dict[str, Callable[[Settings], EventBus]] = {
    "memory": _build_in_memory_bus,
    "redis": _build_redis_bus,
}

TASK_QUEUE_ADAPTERS: dict[
    str,
    Callable[[Settings, async_sessionmaker[AsyncSession], Clock], TaskQueue],
] = {
    "sqlite": _build_sqlite_queue,
    "postgres": _build_postgres_queue,
}

WORKFLOW_ADAPTERS: dict[
    str,
    Callable[
        [Settings, async_sessionmaker[AsyncSession], TaskQueue, Clock],
        WorkflowEngine,
    ],
] = {
    "state_machine": _build_state_machine_engine,
}

STORAGE_FACTORIES: list[PluginFactory] = [LocalFsStorageFactory(), MinioStorageFactory()]

# VIDEO / STT factory tables. The offline fakes ship in every build; the real
# adapters (ffmpeg / openai) are appended here in T10 — container logic is
# untouched, exactly like the storage/event-bus/task-queue tables above.
VIDEO_FACTORIES: list[PluginFactory] = [FakeVideoFactory(), FfmpegVideoFactory()]

STT_FACTORIES: list[PluginFactory] = [
    FakeSttFactory(),
    OpenAiSttFactory(),
    WhisperLocalSttFactory(),
]

# LLM factory table (T11): offline fake ships in every build; OpenAI is
# gated behind config (empty api_key raises at resolve-time, not import-time).
LLM_FACTORIES: list[PluginFactory] = [FakeLlmFactory(), OpenAiLlmFactory()]

PUBLISHER_FACTORIES: list[PluginFactory] = [FakePublisherFactory(), YouTubePublisherFactory()]
