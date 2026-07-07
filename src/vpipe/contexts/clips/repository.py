"""Clips-context persistence Protocols (ISP: clips declares exactly what it consumes)."""
from __future__ import annotations

from typing import Protocol, runtime_checkable
from uuid import UUID

from vpipe.contexts.clips.domain import Clip
from vpipe.core.ports.repository import Repository, UnitOfWork


@runtime_checkable
class ClipRepository(Repository[Clip], Protocol):
    """Clip aggregate repository."""

    async def list_for_movie(self, movie_id: UUID) -> list[Clip]:
        """List all clips for a movie within the current tenant."""
        ...


@runtime_checkable
class ClipsUnitOfWork(UnitOfWork, Protocol):
    """UnitOfWork surface the clips context depends on."""

    clips: ClipRepository
