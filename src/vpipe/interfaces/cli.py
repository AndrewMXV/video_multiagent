"""Typer CLI: the operational edge (migrate/seed/relay/engine/worker).

Every command builds the same container as the API and delegates to
composition helpers. No adapter is named here.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import typer
from alembic import command as alembic_command
from alembic.config import Config

from vpipe.composition.container import build_container
from vpipe.composition.workers import (
    build_outbox_relay,
    build_worker_registry,
    subscribe_workflow_engine,
)
from vpipe.contexts.movies.application import RegisterMovie, RegisterMovieCommand
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.clock import SystemClock
from vpipe.core.config import load_settings
from vpipe.core.ids import TenantId
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext

_MEDIA_BUCKET = "media"
_UPLOAD_CHUNK = 1 << 20  # 1 MiB streaming chunk

app = typer.Typer(help="vpipe control-plane CLI")
_logger = get_logger("vpipe.interfaces.cli")


@app.command()
def migrate() -> None:
    """Apply Alembic migrations up to head."""
    configure_logging(json=False)
    config = Config("alembic.ini")
    alembic_command.upgrade(config, "head")
    _logger.info("cli.migrate.done")


@app.command()
def seed() -> None:
    """Seed the default tenant (idempotent)."""
    configure_logging(json=False)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            typer.echo(f"seeded tenant {tenant.id}")
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-relay")
def run_relay(poll: float = 1.0) -> None:
    """Run the transactional-outbox relay forever."""
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            await container.bus.start()
            relay = build_outbox_relay(container)
            await relay.run_forever(timedelta(seconds=poll))
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-engine")
def run_engine() -> None:
    """Subscribe the workflow engine to the bus and keep consuming."""
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            await container.bus.start()
            await subscribe_workflow_engine(container)
            # The engine advances entirely via bus-subscription callbacks, so
            # block forever (no polling) until the process is stopped.
            await asyncio.Event().wait()
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-worker")
def run_worker(worker_type: str, poll: float = 1.0, lease: float | None = None) -> None:
    """Run a WorkerRunner loop for one worker type.

    ``lease``/``heartbeat``/``handle_timeout`` default from
    ``Settings.workers`` (T5 runner knobs); passing ``--lease`` overrides the
    configured lease for this invocation.
    """
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            registry = build_worker_registry(container)
            if worker_type not in registry:
                raise typer.BadParameter(f"unknown worker type: {worker_type}")
            worker = registry[worker_type]
            # Seed/lookup the default tenant to bind a resolver for this runner
            # (single-process foundation; per-tenant resolver selection is a
            # later increment — the resolver_factory keys on TenantContext).
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            tenant_ctx = TenantContext(tenant_id=TenantId(str(tenant.id)))
            lease_s = lease if lease is not None else settings.workers.lease_s
            runner = WorkerRunner(
                worker=worker,
                queue=container.queue,
                uow_factory=container.uow_factory,
                resolver=container.resolver_factory(tenant_ctx),
                clock=SystemClock(),
                retry=RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=60)),
                logger=get_logger(f"vpipe.worker.{worker_type}"),
                lease=timedelta(seconds=lease_s),
                heartbeat_every=(
                    timedelta(seconds=settings.workers.heartbeat_every_s)
                    if settings.workers.heartbeat_every_s
                    else None
                ),
                handle_timeout=timedelta(seconds=settings.workers.handle_timeout_s),
            )
            await runner.run_forever(timedelta(seconds=poll))
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-all")
def run_all(poll: float = 1.0) -> None:
    """Run the WHOLE local stack in one process: relay + engine + every worker.

    The local profile's event bus is in-memory, so relay/engine/workers must
    share ONE process (and one bus) — separate ``run-relay``/``run-engine``
    processes only compose on a cross-process bus (the docker profile's Redis
    Streams). This is the local real-run entrypoint used by
    ``scripts/run-local.sh``.
    """
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            await container.bus.start()
            await subscribe_workflow_engine(container)
            relay = build_outbox_relay(container)

            registry = build_worker_registry(container)
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            tenant_ctx = TenantContext(tenant_id=TenantId(str(tenant.id)))

            runners = [
                WorkerRunner(
                    worker=worker,
                    queue=container.queue,
                    uow_factory=container.uow_factory,
                    resolver=container.resolver_factory(tenant_ctx),
                    clock=SystemClock(),
                    retry=RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=60)),
                    logger=get_logger(f"vpipe.worker.{worker_type}"),
                    lease=timedelta(seconds=settings.workers.lease_s),
                    heartbeat_every=(
                        timedelta(seconds=settings.workers.heartbeat_every_s)
                        if settings.workers.heartbeat_every_s
                        else None
                    ),
                    handle_timeout=timedelta(seconds=settings.workers.handle_timeout_s),
                )
                for worker_type, worker in registry.items()
            ]
            _logger.info("run_all.started", workers=sorted(registry), poll_s=poll)
            await asyncio.gather(
                relay.run_forever(timedelta(seconds=poll)),
                *(r.run_forever(timedelta(seconds=poll)) for r in runners),
            )
        finally:
            await stack.aclose()

    asyncio.run(_run())


async def _file_chunks(path: Path) -> AsyncIterator[bytes]:
    """Yield ``path`` in fixed-size chunks so large media never loads fully."""
    with path.open("rb") as fh:
        while chunk := fh.read(_UPLOAD_CHUNK):
            yield chunk


async def _resolve_ingest_tenant(container, tenant: str | None) -> TenantContext:
    """Return the target :class:`TenantContext` for ingest.

    Uses ``--tenant`` when supplied; otherwise seeds/looks up the default tenant
    (mirrors ``run-worker``) so a first local ingest just works.
    """
    if tenant is not None:
        return TenantContext(tenant_id=TenantId(tenant))
    async with container.session_factory() as session:
        default = await seed_default_tenant(session)
        await session.commit()
    return TenantContext(tenant_id=TenantId(str(default.id)))


async def _ingest(
    path: Path, title: str, source: str, language: str, tenant: str | None
) -> None:
    """Stream ``path`` into tenant-scoped storage and register it as a Movie."""
    settings = load_settings()
    container, stack = await build_container(settings)
    try:
        tenant_ctx = await _resolve_ingest_tenant(container, tenant)
        storage = container.resolver_factory(tenant_ctx).resolve(ProviderKind.STORAGE)
        # Opaque, collision-free key under the shared media bucket. Workers read
        # the source via ObjectRef(bucket="media", key=source_path), so the key
        # stored here IS the movie's source_path.
        key = f"{uuid4()}/{path.name}"
        ref = ObjectRef(bucket=_MEDIA_BUCKET, key=key)
        await storage.put(ref, _file_chunks(path))

        use_case = RegisterMovie(container.uow_factory)
        movie_id = await use_case.execute(
            RegisterMovieCommand(
                tenant_id=tenant_ctx.tenant_id,
                title=title,
                source_path=key,
                source=source,
                language=language,
            )
        )
        typer.echo(f"ingested movie {movie_id} (source_path={key})")
        _logger.info(
            "cli.ingest.done",
            movie_id=str(movie_id),
            tenant_id=str(tenant_ctx.tenant_id),
            source_path=key,
        )
    finally:
        await stack.aclose()


@app.command()
def ingest(
    file: str,
    title: str = typer.Option(..., help="Human-readable movie title."),
    source: str = "local_fs",
    language: str = "en",
    tenant: str | None = None,
) -> None:
    """Stream a local media FILE into object storage and register it as a Movie."""
    configure_logging(json=False)
    path = Path(file)
    if not path.is_file():
        raise typer.BadParameter(f"file not found: {file}")
    asyncio.run(_ingest(path, title, source, language, tenant))


if __name__ == "__main__":
    app()
