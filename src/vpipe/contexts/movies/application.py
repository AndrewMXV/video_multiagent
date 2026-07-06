"""Application use-cases for the movies context (command side).

Depends only on the `UnitOfWork` port and the domain model — no SQLAlchemy,
FastAPI, or other framework imports (Clean Architecture dependency rule).
"""
from __future__ import annotations

from collections.abc import Callable
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from vpipe.contexts.movies.domain import Movie
from vpipe.core.context import new_correlation
from vpipe.core.ids import MovieId, TenantId
from vpipe.core.observability import get_logger
from vpipe.core.ports.repository import UnitOfWork
from vpipe.core.tenancy import TenantContext

_logger = get_logger(__name__)


class RegisterMovieCommand(BaseModel):
    """Input to the RegisterMovie use-case (tenant resolved at the edge)."""

    model_config = ConfigDict(extra="forbid")

    tenant_id: UUID
    title: str
    source_path: str
    source: str
    language: str


class RegisterMovie:
    """Register a movie and stage `movie.added` in the same transaction."""

    def __init__(self, uow_factory: Callable[[TenantContext], UnitOfWork]) -> None:
        self._uow_factory = uow_factory

    async def execute(self, cmd: RegisterMovieCommand) -> MovieId:
        # D3: mint + bind the run correlation FIRST so `MovieAdded` (recorded by
        # the domain via make_meta) — and every downstream event — share one id.
        new_correlation()
        tenant = TenantContext(tenant_id=TenantId(str(cmd.tenant_id)))
        async with self._uow_factory(tenant) as uow:
            movie = Movie.register(
                tenant_id=tenant.tenant_id,
                title=cmd.title,
                source=cmd.source,
                language=cmd.language,
                source_path=cmd.source_path,
            )
            await uow.movies.add(movie)
            for event, meta in movie.pull_events():
                uow.add_event(event, meta)
            await uow.commit()
        _logger.info(
            "movie.registered",
            movie_id=str(movie.id),
            tenant_id=str(tenant.tenant_id),
        )
        return movie.id
