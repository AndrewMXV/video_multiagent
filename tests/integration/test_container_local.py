"""Integration tests for the composition root under the local profile."""
from __future__ import annotations

from vpipe.composition import container as container_mod
from vpipe.composition import registry
from vpipe.composition.container import AppContainer, build_container
from vpipe.composition.workers import (
    build_outbox_relay,
    build_worker_registry,
    subscribe_workflow_engine,
)
from vpipe.core.config import load_settings
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.storage import StorageProvider
from vpipe.core.tenancy import TenantContext
from vpipe.eventbus.in_memory import InMemoryEventBus
from vpipe.persistence.outbox import OutboxRelay
from vpipe.persistence.task_store import SqliteTaskQueue
from vpipe.persistence.workflow_store import StateMachineWorkflowEngine


def test_registry_tables_have_local_adapters() -> None:
    assert "memory" in registry.EVENT_BUS_ADAPTERS
    assert "sqlite" in registry.TASK_QUEUE_ADAPTERS
    assert "state_machine" in registry.WORKFLOW_ADAPTERS


def test_storage_factories_include_local_fs() -> None:
    factories = registry.STORAGE_FACTORIES
    assert all(isinstance(f, PluginFactory) for f in factories)
    names = {(f.kind, f.name) for f in factories}
    assert (ProviderKind.STORAGE, "local_fs") in names


def _local_settings(tmp_path):
    settings = load_settings("local")
    settings.database.dsn = f"sqlite+aiosqlite:///{tmp_path / 'local.db'}"
    settings.storage.root = str(tmp_path / "storage")
    return settings


async def test_build_container_selects_local_adapters(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        assert isinstance(container, AppContainer)
        assert isinstance(container.bus, InMemoryEventBus)
        assert isinstance(container.queue, SqliteTaskQueue)
        assert isinstance(container.workflow_engine, StateMachineWorkflowEngine)
    finally:
        await stack.aclose()


async def test_resolver_factory_resolves_local_fs_storage(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        tenant = TenantContext(tenant_id=new_tenant_id())
        resolver = container.resolver_factory(tenant)
        provider = resolver.resolve(ProviderKind.STORAGE)
        assert isinstance(provider, StorageProvider)
    finally:
        await stack.aclose()


async def test_teardown_disposes_engine(tmp_path, monkeypatch) -> None:
    # AsyncEngine.dispose is read-only on the instance, so we wrap the engine in
    # a transparent proxy whose dispose counts calls (per the T20 brief note) and
    # assert the AsyncExitStack teardown disposes it exactly once.
    disposed = {"count": 0}
    real_create = container_mod.create_engine

    class _TrackingEngine:
        def __init__(self, engine) -> None:
            self._engine = engine

        async def dispose(self, *args, **kwargs):
            disposed["count"] += 1
            return await self._engine.dispose(*args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._engine, name)

    def tracking_create(dsn: str):
        return _TrackingEngine(real_create(dsn))

    monkeypatch.setattr(container_mod, "create_engine", tracking_create)
    _, stack = await build_container(_local_settings(tmp_path))
    await stack.aclose()
    assert disposed["count"] == 1


async def test_build_worker_registry_has_slice_workers(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        workers = build_worker_registry(container)
        assert set(workers) == {
            "library_scanner",
            "transcription",
            "movie_analysis",
            "clip_discovery",
            "video_cutter",
            "subtitle",
            "branding", "metadata", "qa", "publishing",
        }
        for key, worker in workers.items():
            assert worker.task_type == key
    finally:
        await stack.aclose()


async def test_subscribe_workflow_engine_registers_and_subscribes(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        subs = await subscribe_workflow_engine(container)
        # trigger event + 9 stage result events, deduped == 10 subscriptions.
        # No separate start call is wired (D1): the trigger auto-starts on_event.
        assert len(subs) == 10
        for sub in subs:
            await sub.unsubscribe()
    finally:
        await stack.aclose()


async def test_build_outbox_relay_returns_relay(tmp_path) -> None:
    container, stack = await build_container(_local_settings(tmp_path))
    try:
        relay = build_outbox_relay(container)
        assert isinstance(relay, OutboxRelay)
    finally:
        await stack.aclose()


def test_cli_exposes_run_all_command() -> None:
    """run-all is the single-process local real-run entrypoint (in-memory bus)."""
    from vpipe.interfaces.cli import app

    names = {c.name for c in app.registered_commands}
    assert "run-all" in names
