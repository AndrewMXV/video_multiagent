from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy.exc import IntegrityError

from vpipe.contexts.movies.domain import TranscriptRecord
from vpipe.contexts.movies.infrastructure import SqlAlchemyTranscriptRepository
from vpipe.core.errors import CrossTenantAccess
from vpipe.core.ids import new_movie_id, new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory

pytestmark = pytest.mark.asyncio


def _rec(tenant, movie_id) -> TranscriptRecord:
    return TranscriptRecord(
        id=uuid4(), tenant_id=tenant.tenant_id, movie_id=movie_id,
        language="en", segment_count=2, bucket="media",
        key=f"transcripts/{movie_id}.json", created_at=datetime.now(UTC),
    )


async def _sf(tmp_path):
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / f'{uuid4().hex}.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return create_session_factory(engine)


async def test_add_and_get_for_movie_is_tenant_scoped(tmp_path) -> None:
    sf = await _sf(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    movie_id = new_movie_id()
    async with sf() as session:
        repo = SqlAlchemyTranscriptRepository(session, tenant)
        await repo.add(_rec(tenant, movie_id))
        await session.commit()
    async with sf() as session:
        got = await SqlAlchemyTranscriptRepository(session, tenant).get_for_movie(movie_id)
        assert got is not None and got.segment_count == 2
        other = TenantContext(tenant_id=new_tenant_id())
        assert await SqlAlchemyTranscriptRepository(session, other).get_for_movie(movie_id) is None


async def test_unique_per_tenant_movie(tmp_path) -> None:
    sf = await _sf(tmp_path)
    tenant = TenantContext(tenant_id=new_tenant_id())
    movie_id = new_movie_id()
    with pytest.raises(IntegrityError):
        async with sf() as session:
            repo = SqlAlchemyTranscriptRepository(session, tenant)
            await repo.add(_rec(tenant, movie_id))
            await repo.add(_rec(tenant, movie_id))  # flush inside add trips UNIQUE(tenant, movie)


async def test_add_cross_tenant_raises(tmp_path) -> None:
    sf = await _sf(tmp_path)
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    async with sf() as session:
        repo_b = SqlAlchemyTranscriptRepository(session, tenant_b)
        with pytest.raises(CrossTenantAccess):
            await repo_b.add(_rec(tenant_a, new_movie_id()))
