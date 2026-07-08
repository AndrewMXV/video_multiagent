"""SQLAlchemy Unit of Work: one transaction spanning state + outbox + marker.

The UoW is the single place a business transaction commits. It holds the
tenant-scoped repositories, buffers domain events via :meth:`add_event`, and on
:meth:`commit` stages those events into the outbox and commits — state and
events land in ONE atomic write (the transactional-outbox invariant, spec §4.4).
The public :attr:`session` property is what a ``TaskQueue`` reads to enqueue a
follow-up task inside this same transaction (T14/T15).
"""
from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vpipe.contexts.clips.infrastructure import SqlAlchemyClipRepository
from vpipe.contexts.compliance.infrastructure import ComplianceRepo
from vpipe.contexts.movies.infrastructure import (
    SqlAlchemyMovieRepository,
    SqlAlchemyTranscriptRepository,
)
from vpipe.contexts.publishing.infrastructure import PublicationsRepo
from vpipe.core.clock import Clock
from vpipe.core.errors import InvariantViolation
from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.outbox import stage_outbox

if TYPE_CHECKING:
    from vpipe.core.ports.repository import ProcessedTaskRepository


class SqlAlchemyProcessedTaskRepository:
    """Idempotency-marker store keyed by ``(tenant_id, idempotency_key)``.

    Backed by ``ProcessedTaskORM`` (owned by ``persistence.task_store``, T14).
    That model is imported lazily inside the methods so this module is usable
    before that table's module exists; the runner's dedup path (T8) drives it.
    """

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant

    async def seen(self, idempotency_key: str) -> bool:
        from vpipe.persistence.task_store import ProcessedTaskORM

        result = await self._session.execute(
            select(ProcessedTaskORM.id).where(
                ProcessedTaskORM.tenant_id == self._tenant.tenant_id,
                ProcessedTaskORM.idempotency_key == idempotency_key,
            )
        )
        return result.first() is not None

    async def mark(self, idempotency_key: str) -> None:
        from vpipe.persistence.task_store import ProcessedTaskORM

        self._session.add(
            ProcessedTaskORM(
                id=uuid.uuid4(),
                tenant_id=self._tenant.tenant_id,
                idempotency_key=idempotency_key,
            )
        )


class SqlAlchemyUnitOfWork:
    """Concrete :class:`~vpipe.core.ports.repository.UnitOfWork`.

    Opens one ``AsyncSession`` per ``async with`` block, exposes tenant-scoped
    repositories bound to it, buffers events, and commits state + outbox in one
    transaction. On exception or explicit rollback the buffer and session are
    discarded.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        tenant: TenantContext,
        clock: Clock,
    ) -> None:
        self._session_factory = session_factory
        self.tenant = tenant
        self._clock = clock
        self._session: AsyncSession | None = None
        self._events: list[tuple[DomainEvent, EventMeta]] = []
        self.movies: SqlAlchemyMovieRepository | None = None
        self.clips: SqlAlchemyClipRepository | None = None
        self.transcripts: SqlAlchemyTranscriptRepository | None = None
        self.compliance: ComplianceRepo | None = None
        self.publications: PublicationsRepo | None = None
        self._processed_tasks: SqlAlchemyProcessedTaskRepository | None = None

    async def __aenter__(self) -> SqlAlchemyUnitOfWork:
        self._session = self._session_factory()
        self.movies = SqlAlchemyMovieRepository(self._session, self.tenant)
        self.clips = SqlAlchemyClipRepository(self._session, self.tenant)
        self.transcripts = SqlAlchemyTranscriptRepository(self._session, self.tenant)
        self.compliance = ComplianceRepo(self._session, self.tenant.tenant_id)
        self.publications = PublicationsRepo(self._session, self.tenant.tenant_id)
        self._processed_tasks = None
        self._events = []
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        try:
            if exc_type is not None:
                await self.rollback()
        finally:
            if self._session is not None:
                await self._session.close()
            self._session = None
            self.movies = None
            self.clips = None
            self.transcripts = None
            self.compliance = None
            self.publications = None
            self._processed_tasks = None

    @property
    def session(self) -> AsyncSession:
        """The active session (D5). Raises if used outside ``async with uow:``.

        This is the join point for ``TaskQueue.enqueue(spec, uow=uow)`` and the
        engine's ``_SessionBridge``: enqueuing a follow-up on this session makes
        the task row land in the SAME transaction as domain state + outbox.
        """
        if self._session is None:
            raise InvariantViolation("UnitOfWork is not active; use `async with uow:`")
        return self._session

    @property
    def processed_tasks(self) -> ProcessedTaskRepository:
        if self._session is None:
            raise InvariantViolation("UnitOfWork is not active; use `async with uow:`")
        if self._processed_tasks is None:
            self._processed_tasks = SqlAlchemyProcessedTaskRepository(
                self._session, self.tenant
            )
        return self._processed_tasks

    def add_event(self, event: DomainEvent, meta: EventMeta) -> None:
        self._events.append((event, meta))

    async def commit(self) -> None:
        if self._session is None:
            raise InvariantViolation("UnitOfWork is not active; use `async with uow:`")
        await stage_outbox(self._session, self.tenant, self._events)
        await self._session.commit()
        self._events = []

    async def rollback(self) -> None:
        self._events = []
        if self._session is not None:
            await self._session.rollback()
