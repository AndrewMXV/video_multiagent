"""Typer CLI: the operational edge (migrate/seed/relay/engine/worker).

Every command builds the same container as the API and delegates to
composition helpers. No adapter is named here.
"""
from __future__ import annotations

import asyncio
from datetime import timedelta

import typer
from alembic import command as alembic_command
from alembic.config import Config

from vpipe.composition.container import build_container
from vpipe.composition.workers import (
    build_outbox_relay,
    build_worker_registry,
    subscribe_workflow_engine,
)
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.clock import SystemClock
from vpipe.core.config import load_settings
from vpipe.core.ids import TenantId
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext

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
def run_worker(worker_type: str, poll: float = 1.0, lease: float = 60.0) -> None:
    """Run a WorkerRunner loop for one worker type."""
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
            runner = WorkerRunner(
                worker=worker,
                queue=container.queue,
                uow_factory=container.uow_factory,
                resolver=container.resolver_factory(tenant_ctx),
                clock=SystemClock(),
                retry=RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=60)),
                logger=get_logger(f"vpipe.worker.{worker_type}"),
                lease=timedelta(seconds=lease),
            )
            await runner.run_forever(timedelta(seconds=poll))
        finally:
            await stack.aclose()

    asyncio.run(_run())


if __name__ == "__main__":
    app()
