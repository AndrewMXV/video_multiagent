"""Repository + UnitOfWork ports: persistence seams as Pydantic-only Protocols.

domain/application depend on these Protocols and NEVER import SQLAlchemy. Repos
``flush()`` only; the UoW owns the single ``commit()`` and stages outbox rows in
the SAME transaction. Repositories are tenant-scoped (the UoW is built with a
``TenantContext``); the SQLAlchemy adapter (T13) enforces ``WHERE tenant_id=:t``
and stamps ``tenant_id`` on ``add``.

Entity types ``Movie`` / ``Clip`` and the ``AsyncSession`` are referenced only
under ``TYPE_CHECKING`` so this core port imports nothing from ``contexts/`` and
carries no hard SQLAlchemy runtime dependency.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, TypeVar, runtime_checkable
from uuid import UUID

from vpipe.core.events import DomainEvent, EventMeta
from vpipe.core.tenancy import TenantContext

if TYPE_CHECKING:  # pragma: no cover - typing only, avoids context/sqlalchemy imports at runtime
    from sqlalchemy.ext.asyncio import AsyncSession

    from vpipe.contexts.clips.domain import Clip
    from vpipe.contexts.movies.domain import Movie, TranscriptRecord

__all__ = [
    "Repository",
    "MovieRepository",
    "ClipRepository",
    "TranscriptRepository",
    "ProcessedTaskRepository",
    "UnitOfWork",
]

T = TypeVar("T")


@runtime_checkable
class Repository(Protocol[T]):
    """Generic aggregate repository. All reads are auto-scoped to the UoW tenant."""

    async def add(self, entity: T) -> T:
        """Persist a new entity, stamping tenant_id from the UoW scope."""
        ...

    async def get(self, id: UUID) -> T | None:
        """Load by id within the current tenant; None if absent."""
        ...

    async def update(self, entity: T) -> T:
        """Persist changes to an existing entity."""
        ...


@runtime_checkable
class MovieRepository(Repository["Movie"], Protocol):
    """Movie aggregate repository."""

    async def get_by_source_path(self, path: str) -> Movie | None:
        """Load the tenant's movie by source_path; None if absent."""
        ...


@runtime_checkable
class ClipRepository(Repository["Clip"], Protocol):
    """Clip aggregate repository."""

    async def list_for_movie(self, movie_id: UUID) -> list[Clip]:
        """List all clips for a movie within the current tenant."""
        ...


@runtime_checkable
class TranscriptRepository(Protocol):
    """Transcript record repository (one per movie, per tenant)."""

    async def add(self, rec: TranscriptRecord) -> TranscriptRecord:
        """Persist a new transcript record, stamping tenant_id from the UoW scope."""
        ...

    async def get_for_movie(self, movie_id: UUID) -> TranscriptRecord | None:
        """Load the tenant's transcript record for a movie; None if absent."""
        ...


@runtime_checkable
class ProcessedTaskRepository(Protocol):
    """Dedup marker store used by the WorkerRunner for effectively-once effects."""

    async def seen(self, idempotency_key: str) -> bool:
        """True if a task with this idempotency_key was already processed."""
        ...

    async def mark(self, idempotency_key: str) -> None:
        """Record that a task with this idempotency_key has been processed."""
        ...


@runtime_checkable
class UnitOfWork(Protocol):
    """Transactional boundary holding tenant-scoped repositories + outbox buffer.

    ``commit()`` stages buffered events into the outbox and commits state + outbox
    + follow-ups + dedup marker in ONE atomic transaction.
    """

    tenant: TenantContext
    movies: MovieRepository
    clips: ClipRepository
    transcripts: TranscriptRepository
    processed_tasks: ProcessedTaskRepository

    @property
    def session(self) -> AsyncSession:
        """The active SQLAlchemy ``AsyncSession`` for this UoW.

        ``TaskQueue.enqueue`` reads this to join the caller's transaction so
        follow-up tasks commit atomically with state (T14/T23). The concrete
        adapter (T13) raises ``InvariantViolation`` if accessed outside
        ``async with``.
        """
        ...

    async def __aenter__(self) -> UnitOfWork:
        ...

    async def __aexit__(self, *exc: object) -> None:
        ...

    async def commit(self) -> None:
        """stage_outbox(buffered events) then session.commit() — one atomic write."""
        ...

    async def rollback(self) -> None:
        """Discard the outbox buffer and the session state."""
        ...

    def add_event(self, event: DomainEvent, meta: EventMeta) -> None:
        """Buffer an event for the outbox (tenant carried on meta)."""
        ...
