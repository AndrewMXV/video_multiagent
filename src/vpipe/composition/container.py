"""Composition root: turn a validated ``Settings`` into a wired object graph.

The SAME builder serves the FastAPI lifespan (T21), every CLI worker/relay/
engine process (T21), and the tests — no business code branches on the
environment. Teardown is a returned ``AsyncExitStack`` so callers dispose the
engine and close the bus deterministically.
"""
from __future__ import annotations

from collections.abc import Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from vpipe.composition.registry import (
    EVENT_BUS_ADAPTERS,
    STORAGE_FACTORIES,
    TASK_QUEUE_ADAPTERS,
    WORKFLOW_ADAPTERS,
)
from vpipe.core.clock import SystemClock
from vpipe.core.config import Settings
from vpipe.core.errors import ProviderNotFound
from vpipe.core.observability import get_logger
from vpipe.core.ports.event_bus import EventBus
from vpipe.core.ports.plugins import PluginRegistry, ProviderKind, ProviderResolver
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.ports.task_queue import TaskQueue
from vpipe.core.ports.workflow import WorkflowEngine
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.engine import create_engine, create_session_factory
from vpipe.persistence.unit_of_work import SqlAlchemyUnitOfWork
from vpipe.plugins.registry import ConfiguredResolver, InMemoryPluginRegistry
from vpipe.plugins.storage_local_fs import LocalFsConfig

_log = get_logger("vpipe.composition")


@dataclass(frozen=True)
class AppContainer:
    """Immutable bundle of the fully wired platform seams."""

    settings: Settings
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    bus: EventBus
    queue: TaskQueue
    workflow_engine: WorkflowEngine
    registry: PluginRegistry
    resolver_factory: Callable[[TenantContext], ProviderResolver]
    uow_factory: Callable[[TenantContext], UnitOfWork]


def _select(table: dict, key: str, seam: str):
    """Return ``table[key]`` or raise a clear ``ProviderNotFound``."""
    try:
        return table[key]
    except KeyError as exc:
        available = ", ".join(sorted(table)) or "<none>"
        raise ProviderNotFound(
            f"no {seam} adapter for backend {key!r}; available: {available}"
        ) from exc


def _storage_default(settings: Settings) -> tuple[str, BaseModel]:
    """Build the ``(name, config)`` default for the STORAGE provider kind.

    Handles BOTH providers (D5): ``local_fs`` (always available) and ``minio``
    (docker profile; ``MinioConfig`` ships in T23 and is imported lazily so the
    local build never needs the minio dependency).
    """
    provider = settings.storage.provider
    if provider == "local_fs":
        return provider, LocalFsConfig(root=settings.storage.root)
    if provider == "minio":
        try:
            from vpipe.plugins.storage_minio import MinioConfig
        except ImportError as exc:  # pragma: no cover - requires the T23 module
            raise ProviderNotFound(
                "minio storage provider requires vpipe.plugins.storage_minio (T23)"
            ) from exc
        return provider, MinioConfig(
            endpoint=settings.storage.endpoint,
            access_key=settings.storage.access_key,
            secret_key=settings.storage.secret_key,
            secure=settings.storage.secure,
            region=settings.storage.region,
        )
    raise ProviderNotFound(
        f"storage provider {provider!r} is not available in this build"
    )


async def build_container(settings: Settings) -> tuple[AppContainer, AsyncExitStack]:
    """Wire the whole graph from config; return the container + teardown stack."""
    stack = AsyncExitStack()
    clock = SystemClock()

    engine = create_engine(settings.database.dsn)
    stack.push_async_callback(engine.dispose)
    session_factory = create_session_factory(engine)

    bus = _select(EVENT_BUS_ADAPTERS, settings.event_bus.backend, "event bus")(
        settings
    )
    await bus.start()
    stack.push_async_callback(bus.close)

    queue = _select(TASK_QUEUE_ADAPTERS, settings.task_queue.backend, "task queue")(
        settings, session_factory, clock
    )
    workflow_engine = _select(
        WORKFLOW_ADAPTERS, settings.workflow_backend, "workflow"
    )(settings, session_factory, queue, clock)

    registry: PluginRegistry = InMemoryPluginRegistry()
    for factory in STORAGE_FACTORIES:
        registry.register(factory)

    storage_name, storage_config = _storage_default(settings)
    defaults: dict[ProviderKind, tuple[str, BaseModel]] = {
        ProviderKind.STORAGE: (storage_name, storage_config),
    }

    def resolver_factory(tenant: TenantContext) -> ProviderResolver:
        return ConfiguredResolver(registry, tenant, defaults)

    def uow_factory(tenant: TenantContext) -> UnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory, tenant, clock)

    container = AppContainer(
        settings=settings,
        engine=engine,
        session_factory=session_factory,
        bus=bus,
        queue=queue,
        workflow_engine=workflow_engine,
        registry=registry,
        resolver_factory=resolver_factory,
        uow_factory=uow_factory,
    )
    _log.info(
        "container_built",
        event_bus=settings.event_bus.backend,
        task_queue=settings.task_queue.backend,
        workflow=settings.workflow_backend,
        storage=settings.storage.provider,
    )
    return container, stack
