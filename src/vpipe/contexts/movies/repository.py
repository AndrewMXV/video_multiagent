"""Movies-context persistence Protocols (moved from core so core stays domain-agnostic)."""
from __future__ import annotations

from typing import Protocol, runtime_checkable
from uuid import UUID

from vpipe.contexts.movies.domain import Movie, TranscriptRecord
from vpipe.core.ports.repository import Repository, UnitOfWork


@runtime_checkable
class MovieRepository(Repository[Movie], Protocol):
    """Movie aggregate repository."""

    async def get_by_source_path(self, path: str) -> Movie | None:
        """Load the tenant's movie by source_path; None if absent."""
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
class MoviesUnitOfWork(UnitOfWork, Protocol):
    """UnitOfWork surface the movies context depends on."""

    movies: MovieRepository
    transcripts: TranscriptRepository
