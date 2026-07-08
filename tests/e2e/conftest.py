"""In-process e2e driver.

Builds the local-profile AppContainer against a temp SQLite DB + temp storage root,
creates the schema, seeds the default tenant, wires the workflow engine to the
in-memory bus, and exposes a `pump()` helper that drives OutboxRelay -> engine ->
WorkerRunners in a loop until the workflow is terminal and no tasks remain actionable.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, update

# Import every ORM module so Base.metadata knows all tables before create_all().
import vpipe.contexts.clips.infrastructure  # noqa: F401
import vpipe.contexts.movies.infrastructure  # noqa: F401
import vpipe.contexts.tenants.infrastructure  # noqa: F401
import vpipe.persistence.outbox  # noqa: F401
import vpipe.persistence.task_store  # noqa: F401
import vpipe.persistence.workflow_store  # noqa: F401
from vpipe.composition.container import AppContainer, build_container
from vpipe.composition.workers import build_worker_registry, subscribe_workflow_engine
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.clock import SystemClock
from vpipe.core.config import load_settings
from vpipe.core.ids import MovieId, new_tenant_id
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef, StorageProvider
from vpipe.core.ports.task_queue import TaskStatus
from vpipe.core.ports.workflow import WorkflowState, WorkflowStatus
from vpipe.core.runner import RetryPolicy, WorkerRunner
from vpipe.core.tenancy import TenantContext
from vpipe.interfaces.api import create_app, get_container
from vpipe.persistence.base import Base
from vpipe.persistence.outbox import OutboxRecordORM, OutboxRelay
from vpipe.persistence.task_store import TaskORM


@dataclass
class Platform:
    """The built container plus the seeded default tenant."""

    container: AppContainer
    tenant: Any  # contexts.tenants.domain.Tenant

    @property
    def tenant_ctx(self) -> TenantContext:
        return TenantContext(tenant_id=self.tenant.id)


@dataclass
class SliceEnv:
    """HTTP client + in-process relay/engine/worker driver over one AppContainer."""

    container: AppContainer
    tenant: Any
    client: AsyncClient
    relay: OutboxRelay
    runners: dict[str, WorkerRunner]
    clock: SystemClock
    logger: Any
    _crash: dict[str, bool] = field(default_factory=lambda: {"fired": False})

    @property
    def tenant_ctx(self) -> TenantContext:
        return TenantContext(tenant_id=self.tenant.id)

    @property
    def headers(self) -> dict[str, str]:
        return {"X-Tenant-ID": str(self.tenant.id)}

    async def _reclaim_stuck(self) -> None:
        """Return LEASED tasks to PENDING (models lease-expiry redelivery after a crash)."""
        async with self.container.session_factory() as session:
            await session.execute(
                update(TaskORM)
                .where(TaskORM.status == TaskStatus.LEASED)
                .values(
                    status=TaskStatus.PENDING,
                    lease_token=None,
                    lease_expires_at=None,
                    available_at=self.clock.now(),
                )
            )
            await session.commit()

    async def _pending_count(self) -> int:
        async with self.container.session_factory() as session:
            result = await session.execute(
                select(func.count())
                .select_from(TaskORM)
                .where(TaskORM.status.in_([TaskStatus.PENDING, TaskStatus.LEASED]))
            )
            return int(result.scalar_one())

    async def pump(self, workflow_id: str, *, max_iterations: int = 30) -> WorkflowState:
        """Drive relay -> engine (in-proc bus, synchronous) -> each worker runner.

        The in-memory bus delivers published events to `engine.on_event` inline during
        `relay.run_once()`, so one iteration is: reclaim stuck leases, publish the outbox
        (advancing the workflow + enqueuing the next task), then let each runner claim +
        process one task. Stops when the workflow is terminal AND no task is actionable.
        """
        engine = self.container.workflow_engine
        state: WorkflowState | None = None
        for _ in range(max_iterations):
            await self._reclaim_stuck()
            await self.relay.run_once()
            for runner in self.runners.values():
                try:
                    await runner.run_once()
                except Exception:  # injected crash between commit and ack; keep pumping
                    self.logger.warning(
                        "runner_crashed_between_commit_and_ack", exc_info=True
                    )
            state = await engine.get_state(workflow_id)
            if state.status is not WorkflowStatus.RUNNING and await self._pending_count() == 0:
                return state
        assert state is not None, "pump ran but workflow was never observable"
        return state

    async def task_statuses(self) -> list[TaskStatus]:
        async with self.container.session_factory() as session:
            result = await session.execute(select(TaskORM.status))
            return list(result.scalars().all())

    async def task_row(self, worker: str) -> TaskORM | None:
        """The (single) task row dispatched for ``worker``, or ``None``.

        Used to assert dead-lettering (status + ``last_error``), which
        `task_statuses()` alone cannot express.
        """
        async with self.container.session_factory() as session:
            result = await session.execute(
                select(TaskORM).where(TaskORM.worker == worker)
            )
            return result.scalars().first()

    async def tasks_for(self, worker: str) -> list[TaskORM]:
        """Every task row dispatched for ``worker`` (a fan-out stage dispatches N)."""
        async with self.container.session_factory() as session:
            result = await session.execute(
                select(TaskORM).where(TaskORM.worker == worker)
            )
            return list(result.scalars().all())

    async def dead_tasks(self) -> list[TaskORM]:
        """Every dead-lettered task row, across all workers (DLQ posture asserts)."""
        async with self.container.session_factory() as session:
            result = await session.execute(
                select(TaskORM).where(TaskORM.status == TaskStatus.DEAD)
            )
            return list(result.scalars().all())

    def render_object_keys(self) -> list[str]:
        """The clip-id basenames of every render object in THIS tenant's storage.

        Walks the local-FS storage root directly (the StorageProvider port has no
        list capability) at ``<root>/media/t/<tenant>/renders/<movie-folder>/*.mp4``
        (renders are grouped per movie: ``{title-slug}-{movie_id[:8]}/``); returns .mp4
        AND .thumb.jpg names —
        filenames with suffixes ``.mp4`` (render), ``.sub.mp4`` (subtitled), and
        ``.branded.mp4`` (branded). Callers must filter by suffix for their use case.
        """
        renders = (
            Path(self.container.settings.storage.root)
            / "media"
            / f"t/{self.tenant.id}"
            / "renders"
        )
        if not renders.is_dir():
            return []
        return sorted(
            p.name for pat in ("*.mp4", "*.jpg") for p in renders.rglob(pat)
        )

    async def compliance_events(self):
        """All compliance rows for THIS tenant, oldest first."""
        from sqlalchemy import select

        from vpipe.contexts.compliance.infrastructure import ComplianceEventORM

        async with self.container.session_factory() as session:
            result = await session.execute(
                select(ComplianceEventORM)
                .where(ComplianceEventORM.tenant_id == self.tenant.id)
                .order_by(ComplianceEventORM.created_at)
            )
            return list(result.scalars().all())

    def render_prefix(self, movie) -> str:
        """The grouped-render key prefix for ``movie``: renders/{slug}-{id8}."""
        from vpipe.contexts.movies.media_paths import render_folder

        return f"renders/{render_folder(movie.title, movie.id)}"

    def _storage(self, tenant_ctx: TenantContext | None = None) -> StorageProvider:
        """Tenant-scoped storage exactly as the workers see it.

        Resolving through the container's resolver applies the same
        ``t/<tenant_id>/`` prefixing the runners' storage uses, so an object
        seeded here lands where LibraryScanner/Transcription read it.
        """
        resolver = self.container.resolver_factory(tenant_ctx or self.tenant_ctx)
        return resolver.resolve(ProviderKind.STORAGE)  # type: ignore[return-value]

    async def put_source_object(self, bucket: str, key: str, data: bytes) -> None:
        """Seed a source object into tenant-scoped storage before pump()."""
        await self._storage().put(ObjectRef(bucket=bucket, key=key), data)

    async def get_object(self, bucket: str, key: str) -> bytes:
        """Read back an object from tenant-scoped storage as bytes."""
        chunks = [chunk async for chunk in self._storage().get(ObjectRef(bucket=bucket, key=key))]
        return b"".join(chunks)

    async def register_movie(
        self,
        *,
        source_path: str,
        language: str = "en",
        title: str = "E2E Movie",
        source: str = "library",
    ) -> str:
        """POST /movies through the real HTTP edge; return the new movie id."""
        resp = await self.client.post(
            "/movies",
            headers=self.headers,
            json={
                "title": title,
                "source_path": source_path,
                "source": source,
                "language": language,
            },
        )
        assert resp.status_code in (200, 201), resp.text
        return resp.json()["movie_id"]

    async def transcript_record_exists(
        self, movie_id: str, *, other_tenant: bool = False
    ) -> bool:
        """True iff a TranscriptRecord for ``movie_id`` is visible to the tenant.

        With ``other_tenant=True`` the lookup is scoped to a DIFFERENT tenant,
        proving the record is invisible outside its owner's tenant-scoped repo.
        """
        tenant_ctx = (
            TenantContext(tenant_id=new_tenant_id()) if other_tenant else self.tenant_ctx
        )
        async with self.container.uow_factory(tenant_ctx) as uow:
            return await uow.transcripts.get_for_movie(MovieId(movie_id)) is not None

    async def get_movie(self, movie_id: str):
        async with self.container.uow_factory(self.tenant_ctx) as uow:
            return await uow.movies.get(MovieId(movie_id))

    async def list_clips(self, movie_id: str):
        async with self.container.uow_factory(self.tenant_ctx) as uow:
            return await uow.clips.list_for_movie(MovieId(movie_id))

    async def outbox_correlations(self) -> set[str]:
        """The distinct set of ``meta.correlation_id`` across all outbox rows (D3)."""
        async with self.container.session_factory() as session:
            rows = (await session.execute(select(OutboxRecordORM))).scalars().all()
        return {str(row.meta["correlation_id"]) for row in rows}

    def inject_ack_crash(self, monkeypatch, *, worker: str) -> None:
        """Make queue.ack raise once for `worker`'s task, before the ack DB write.

        The runner has already committed state+outbox+marker at ack time, so the crash
        leaves the task LEASED; pump()'s _reclaim_stuck returns it to PENDING and the
        redelivered attempt takes the processed_tasks dedup path (no duplicate effects).
        """
        original = self.container.queue.ack
        container = self.container
        crash = self._crash

        async def flaky(task_id, lease_token):
            if not crash["fired"]:
                async with container.session_factory() as session:
                    row = await session.get(TaskORM, task_id)
                target = row.worker if row is not None else None
                if target == worker:
                    crash["fired"] = True
                    raise RuntimeError(f"injected crash before ack for {worker}")
            return await original(task_id, lease_token)

        monkeypatch.setattr(container.queue, "ack", flaky)

    def crash_fired(self) -> bool:
        return self._crash["fired"]


@asynccontextmanager
async def _build_platform(tmp_path: Any) -> AsyncIterator[Platform]:
    """Build a local-profile container on an isolated temp DB + storage root.

    A reusable async-context-manager version of the ``platform`` fixture body,
    so a test that needs a NON-default wiring (e.g. the zero-span DLQ e2e case,
    which monkeypatches the LLM default BEFORE the container is built) can
    drive it directly instead of through the fixture.
    """
    configure_logging(json=False)
    db_path = tmp_path / "e2e.db"
    root = tmp_path / "storage"
    root.mkdir()

    base = load_settings(profile="local")
    settings = base.model_copy(
        update={
            "database": base.database.model_copy(
                update={"dsn": f"sqlite+aiosqlite:///{db_path}"}
            ),
            "storage": base.storage.model_copy(update={"root": str(root)}),
        }
    )

    container, stack = await build_container(settings)
    async with container.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with container.session_factory() as session:
        tenant = await seed_default_tenant(session)
        await session.commit()

    # D5: subscribe_workflow_engine is `async def` -> MUST be awaited, else the
    # engine is never subscribed and the workflow never advances.
    await subscribe_workflow_engine(container)
    await container.bus.start()
    try:
        yield Platform(container=container, tenant=tenant)
    finally:
        await container.bus.close()
        await stack.aclose()
        await container.engine.dispose()


@pytest_asyncio.fixture
async def platform(tmp_path):
    """Build a local-profile container on an isolated temp DB + storage root."""
    async with _build_platform(tmp_path) as p:
        yield p


@asynccontextmanager
async def _build_slice_env(platform: Platform) -> AsyncIterator[SliceEnv]:
    """A SliceEnv: FastAPI test client + relay + one runner per registered worker.

    Reusable async-context-manager version of the ``slice_env`` fixture body.
    """
    container = platform.container
    logger = get_logger("e2e.runner")
    clock = SystemClock()
    retry = RetryPolicy(base=timedelta(seconds=1), cap=timedelta(seconds=30))
    resolver = container.resolver_factory(platform.tenant_ctx)

    runners = {
        name: WorkerRunner(
            worker=worker,
            queue=container.queue,
            uow_factory=container.uow_factory,
            resolver=resolver,
            clock=clock,
            retry=retry,
            logger=logger,
        )
        for name, worker in build_worker_registry(container).items()
    }
    relay = OutboxRelay(container.session_factory, container.bus)

    app = create_app()
    app.dependency_overrides[get_container] = lambda: container
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://e2e") as client:
        yield SliceEnv(
            container=container,
            tenant=platform.tenant,
            client=client,
            relay=relay,
            runners=runners,
            clock=clock,
            logger=logger,
        )
    app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def slice_env(platform):
    async with _build_slice_env(platform) as env:
        yield env
