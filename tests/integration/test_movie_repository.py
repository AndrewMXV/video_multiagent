"""Integration tests (sqlite): tenant-scoped MovieRepository."""
from __future__ import annotations

import pytest
import sqlalchemy.exc

from vpipe.contexts.movies.domain import Movie
from vpipe.contexts.movies.infrastructure import (
    MovieORM,  # noqa: F401 -- ensures table registered on Base.metadata
    SqlAlchemyMovieRepository,
)
from vpipe.core.errors import CrossTenantAccess
from vpipe.core.ids import new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory


@pytest.fixture
async def session_factory(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/movies.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


def _movie(tenant_id, source_path: str) -> Movie:
    return Movie.register(
        tenant_id=tenant_id,
        title="T",
        source="local",
        language="en",
        source_path=source_path,
    )


async def test_add_and_get_roundtrip(session_factory) -> None:
    tenant = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant.tenant_id, "/library/a.mp4")
    async with session_factory() as session:
        repo = SqlAlchemyMovieRepository(session, tenant)
        await repo.add(movie)
        await session.commit()
    async with session_factory() as session:
        repo = SqlAlchemyMovieRepository(session, tenant)
        loaded = await repo.get(movie.id)
    assert loaded is not None
    assert loaded.id == movie.id
    assert loaded.source_path == "/library/a.mp4"
    assert loaded.title == "T"
    assert loaded.tenant_id == tenant.tenant_id


async def test_get_by_source_path_is_tenant_scoped(session_factory) -> None:
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant_a.tenant_id, "/library/shared.mp4")
    async with session_factory() as session:
        await SqlAlchemyMovieRepository(session, tenant_a).add(movie)
        await session.commit()
    async with session_factory() as session:
        found = await SqlAlchemyMovieRepository(session, tenant_a).get_by_source_path(
            "/library/shared.mp4"
        )
        missing = await SqlAlchemyMovieRepository(session, tenant_b).get_by_source_path(
            "/library/shared.mp4"
        )
    assert found is not None and found.id == movie.id
    assert missing is None


async def test_get_other_tenant_id_returns_none(session_factory) -> None:
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant_a.tenant_id, "/library/iso.mp4")
    async with session_factory() as session:
        await SqlAlchemyMovieRepository(session, tenant_a).add(movie)
        await session.commit()
    async with session_factory() as session:
        # tenant B cannot see tenant A's row even by exact id
        assert await SqlAlchemyMovieRepository(session, tenant_b).get(movie.id) is None


async def test_add_cross_tenant_raises(session_factory) -> None:
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant_a.tenant_id, "/library/cross-add.mp4")
    async with session_factory() as session:
        repo = SqlAlchemyMovieRepository(session, tenant_b)
        with pytest.raises(CrossTenantAccess):
            await repo.add(movie)


async def test_update_cross_tenant_raises(session_factory) -> None:
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    movie = _movie(tenant_a.tenant_id, "/library/cross-update.mp4")
    async with session_factory() as session:
        await SqlAlchemyMovieRepository(session, tenant_a).add(movie)
        await session.commit()
    async with session_factory() as session:
        repo = SqlAlchemyMovieRepository(session, tenant_b)
        with pytest.raises(CrossTenantAccess):
            await repo.update(movie)


async def test_unique_source_path_per_tenant_enforced(session_factory) -> None:
    tenant = TenantContext(tenant_id=new_tenant_id())
    m1 = _movie(tenant.tenant_id, "/library/dup.mp4")
    m2 = _movie(tenant.tenant_id, "/library/dup.mp4")
    with pytest.raises(sqlalchemy.exc.IntegrityError):
        async with session_factory() as session:
            repo = SqlAlchemyMovieRepository(session, tenant)
            await repo.add(m1)
            await repo.add(m2)  # flush inside add trips UNIQUE(tenant_id, source_path)
