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
from vpipe.composition.platforms import resolve_platforms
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
from vpipe.workers.monitor_bot import MonitorBot, build_monitor_config, build_notifier
from vpipe.workers.publish_scheduler import PublishScheduler, build_scheduler_config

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
            loops = [
                relay.run_forever(timedelta(seconds=poll)),
                *(r.run_forever(timedelta(seconds=poll)) for r in runners),
            ]
            # Arm one autonomous publish scheduler PER enabled platform (default
            # off): they drive REAL uploads, so must be opted into. Each paces
            # independently on its own schedule.
            if settings.scheduler.enabled:
                for platform in resolve_platforms(settings):
                    scheduler = PublishScheduler(
                        session_factory=container.session_factory,
                        queue=container.queue,
                        clock=SystemClock(),
                        tenant=tenant_ctx,
                        config=build_scheduler_config(platform, poll_s=poll),
                        logger=get_logger(f"vpipe.worker.scheduler.{platform.name}"),
                    )
                    loops.append(scheduler.run_forever())
            # Arm the monitoring bot's push loop when enabled (default off). The
            # notifier is Telegram when configured, else a no-op fake.
            if settings.telegram.enabled:
                bot = MonitorBot(
                    session_factory=container.session_factory,
                    notifier=build_notifier(settings),
                    clock=SystemClock(),
                    tenant=tenant_ctx,
                    config=build_monitor_config(settings),
                    logger=get_logger("vpipe.worker.monitor_bot"),
                )
                loops.append(bot.run_forever())
            _logger.info(
                "run_all.started", workers=sorted(registry), poll_s=poll,
                scheduler=settings.scheduler.enabled, telegram=settings.telegram.enabled,
            )
            await asyncio.gather(*loops)
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-scheduler")
def run_scheduler() -> None:
    """Run ONLY the autonomous publish scheduler loop (paces uploads under quota).

    For the docker/multi-process profile; the local profile gets it folded into
    ``run-all`` when ``VPIPE_SCHEDULER__ENABLED=true``.
    """
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            tenant_ctx = TenantContext(tenant_id=TenantId(str(tenant.id)))
            schedulers = [
                PublishScheduler(
                    session_factory=container.session_factory,
                    queue=container.queue,
                    clock=SystemClock(),
                    tenant=tenant_ctx,
                    config=build_scheduler_config(platform),
                    logger=get_logger(f"vpipe.worker.scheduler.{platform.name}"),
                )
                for platform in resolve_platforms(settings)
            ]
            await asyncio.gather(*(s.run_forever() for s in schedulers))
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("run-bot")
def run_bot() -> None:
    """Run ONLY the Telegram monitoring bot's push loop (events -> chat).

    Folded into ``run-all`` when ``VPIPE_TELEGRAM__ENABLED=true``. With no token
    configured it uses a no-op fake notifier (useful to smoke-test the loop).
    """
    configure_logging(json=True)

    async def _run() -> None:
        settings = load_settings()
        container, stack = await build_container(settings)
        try:
            async with container.session_factory() as session:
                tenant = await seed_default_tenant(session)
                await session.commit()
            tenant_ctx = TenantContext(tenant_id=TenantId(str(tenant.id)))
            bot = MonitorBot(
                session_factory=container.session_factory,
                notifier=build_notifier(settings),
                clock=SystemClock(),
                tenant=tenant_ctx,
                config=build_monitor_config(settings),
                logger=get_logger("vpipe.worker.monitor_bot"),
            )
            loops = [bot.run_forever()]
            # Pull side (commands + buttons) needs a real Telegram token; add it
            # when configured. Stats resolve the publisher for live metrics.
            tg = settings.telegram
            if tg.enabled and tg.token and tg.chat_id:
                from vpipe.plugins.notifier_telegram import TelegramClient, TelegramConfig

                client = TelegramClient(TelegramConfig(token=tg.token, chat_id=tg.chat_id))
                publisher = container.resolver_factory(tenant_ctx).resolve(
                    ProviderKind.PUBLISHING
                )
                loops.append(bot.serve_commands(client, publisher.video_stats))
            await asyncio.gather(*loops)
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command()
def publish(
    limit: int = typer.Option(3, help="Max clips to enqueue (quota: ~6 uploads/day)."),
    platform: str | None = typer.Option(
        None, help="Target platform name; default: every enabled platform (fan-out)."
    ),
    tenant: str | None = typer.Option(None, help="Tenant id (defaults to the default tenant)."),
) -> None:
    """Enqueue publishing tasks for the top-N APPROVED clips (by viral_score).

    Fans out to every enabled platform (or just ``--platform NAME``). Each task
    carries idempotency_key ``publish:{platform}:{clip_id}``, so re-running
    never duplicates an upload and a clip publishes to each platform once. The
    stack (``vpipe run-all``) must be running to process them.
    """
    configure_logging(json=False)

    async def _run() -> None:
        from sqlalchemy import select

        from vpipe.contexts.clips.infrastructure import ClipORM
        from vpipe.core.ports.task_queue import TaskSpec

        settings = load_settings()
        targets = [p.name for p in resolve_platforms(settings)]
        if platform is not None:
            if platform not in targets:
                raise typer.BadParameter(
                    f"unknown/disabled platform {platform!r}; enabled: {targets or '<none>'}"
                )
            targets = [platform]
        if not targets:
            typer.echo("no enabled platforms configured")
            return

        container, stack = await build_container(settings)
        try:
            tenant_ctx = await _resolve_ingest_tenant(container, tenant)
            async with container.session_factory() as session:
                rows = (
                    await session.execute(
                        select(ClipORM)
                        .where(
                            ClipORM.tenant_id == tenant_ctx.tenant_id,
                            ClipORM.status == "approved",
                        )
                        .order_by(ClipORM.viral_score.desc())
                        .limit(limit)
                    )
                ).scalars().all()
            if not rows:
                typer.echo("no APPROVED clips to publish")
                return
            for row in rows:
                for name in targets:
                    await container.queue.enqueue(
                        TaskSpec(
                            tenant_id=tenant_ctx.tenant_id,
                            worker="publishing",
                            entity_type="clip",
                            entity_id=str(row.id),
                            idempotency_key=f"publish:{name}:{row.id}",
                            payload={"platform": name},
                        )
                    )
                typer.echo(
                    f"enqueued publish -> {', '.join(targets)}: "
                    f"[{row.start_time:.0f}-{row.end_time:.0f}] {row.seo_title!r}"
                )
            typer.echo(
                f"{len(rows)} clip(s) x {len(targets)} platform(s) enqueued — "
                "keep the stack running"
            )
        finally:
            await stack.aclose()

    asyncio.run(_run())


@app.command("youtube-auth")
def youtube_auth() -> None:
    """One-time OAuth consent flow; caches the token for the youtube publisher."""
    configure_logging(json=False)
    settings = load_settings()
    secret = Path(settings.publisher.client_secret_path)
    token = Path(settings.publisher.token_path)
    if not secret.is_file():
        raise typer.BadParameter(f"client secret not found at {secret}")
    try:
        from google_auth_oauthlib.flow import InstalledAppFlow
    except ImportError as exc:
        raise typer.BadParameter(
            'google libraries missing — pip install -e ".[youtube]"'
        ) from exc
    flow = InstalledAppFlow.from_client_secrets_file(
        str(secret), scopes=["https://www.googleapis.com/auth/youtube.upload"]
    )
    creds = flow.run_local_server(
        port=0,
        open_browser=True,
        authorization_prompt_message="Open this URL to authorize:\n{url}",
        success_message="Authorized — you can close this tab.",
    )
    token.parent.mkdir(parents=True, exist_ok=True)
    token.write_text(creds.to_json(), encoding="utf-8")
    typer.echo(f"token saved to {token} (scope: youtube.upload)")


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
