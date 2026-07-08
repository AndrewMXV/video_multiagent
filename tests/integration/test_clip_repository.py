"""Integration tests for SqlAlchemyClipRepository: list_for_movie + tenant scoping."""
from __future__ import annotations

import pytest

from vpipe.contexts.clips.domain import Clip, ClipStatus, TimeRange
from vpipe.contexts.clips.infrastructure import SqlAlchemyClipRepository
from vpipe.contexts.movies.infrastructure import MovieORM  # FK target: creates movies table
from vpipe.core.errors import CrossTenantAccess
from vpipe.core.ids import new_movie_id, new_tenant_id
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory


@pytest.fixture
async def session_factory(tmp_path):
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'clips.db'}"
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


async def _insert_movie(session, tenant, movie_id) -> None:
    session.add(
        MovieORM(
            id=movie_id,
            tenant_id=tenant,
            title="M",
            source="src",
            language="en",
            source_path=f"/{movie_id}.mp4",
            status="registered",
        )
    )
    await session.flush()


async def test_list_for_movie_returns_two_scoped_clips(session_factory) -> None:
    tenant = new_tenant_id()
    ctx = TenantContext(tenant_id=tenant)
    movie_id = new_movie_id()

    async with session_factory() as session:
        await _insert_movie(session, tenant, movie_id)
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.add(Clip.discover(tenant, movie_id, TimeRange(10.0, 25.0)))
        await repo.add(Clip.discover(tenant, movie_id, TimeRange(60.0, 78.0)))
        await session.commit()

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        clips = await repo.list_for_movie(movie_id)

    assert len(clips) == 2
    assert {round(c.duration, 3) for c in clips} == {15.0, 18.0}
    assert all(c.tenant_id == tenant and c.movie_id == movie_id for c in clips)


async def test_cross_tenant_isolation(session_factory) -> None:
    tenant_a = new_tenant_id()
    tenant_b = new_tenant_id()
    ctx_a = TenantContext(tenant_id=tenant_a)
    ctx_b = TenantContext(tenant_id=tenant_b)
    movie_id = new_movie_id()

    async with session_factory() as session:
        await _insert_movie(session, tenant_a, movie_id)
        clip = Clip.discover(tenant_a, movie_id, TimeRange(10.0, 25.0))
        await SqlAlchemyClipRepository(session, ctx_a).add(clip)
        await session.commit()

    async with session_factory() as session:
        repo_b = SqlAlchemyClipRepository(session, ctx_b)
        assert await repo_b.list_for_movie(movie_id) == []
        with pytest.raises(CrossTenantAccess):
            await repo_b.get(clip.id)


async def test_add_rejects_foreign_tenant_entity(session_factory) -> None:
    tenant_a = new_tenant_id()
    tenant_b = new_tenant_id()
    movie_id = new_movie_id()

    async with session_factory() as session:
        await _insert_movie(session, tenant_a, movie_id)
        # repo scoped to B, but the clip belongs to A -> reject on add
        repo_b = SqlAlchemyClipRepository(session, TenantContext(tenant_id=tenant_b))
        clip = Clip.discover(tenant_a, movie_id, TimeRange(10.0, 25.0))
        with pytest.raises(CrossTenantAccess):
            await repo_b.add(clip)


async def test_update_cross_tenant_raises(session_factory) -> None:
    tenant_a = new_tenant_id()
    tenant_b = new_tenant_id()
    movie_id = new_movie_id()
    clip = Clip.discover(tenant_a, movie_id, TimeRange(10.0, 25.0))

    async with session_factory() as session:
        await _insert_movie(session, tenant_a, movie_id)
        await SqlAlchemyClipRepository(session, TenantContext(tenant_id=tenant_a)).add(clip)
        await session.commit()

    async with session_factory() as session:
        repo_b = SqlAlchemyClipRepository(session, TenantContext(tenant_id=tenant_b))
        with pytest.raises(CrossTenantAccess):
            await repo_b.update(clip)


async def test_render_ref_roundtrips(session_factory) -> None:
    tenant = new_tenant_id()
    ctx = TenantContext(tenant_id=tenant)
    movie_id = new_movie_id()
    clip = Clip.discover(tenant, movie_id, TimeRange(10.0, 25.0))

    async with session_factory() as session:
        await _insert_movie(session, tenant, movie_id)
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.add(clip)
        await session.commit()

    clip.mark_rendered(bucket="renders", key=f"{clip.id}.mp4")

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.update(clip)
        await session.commit()

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        reloaded = await repo.get(clip.id)

    assert reloaded is not None
    assert reloaded.status is ClipStatus.RENDERED
    assert reloaded.render_bucket == "renders"
    assert reloaded.render_key == f"{clip.id}.mp4"


async def test_subtitle_ref_roundtrips(session_factory) -> None:
    tenant = new_tenant_id()
    ctx = TenantContext(tenant_id=tenant)
    movie_id = new_movie_id()
    clip = Clip.discover(tenant, movie_id, TimeRange(10.0, 25.0))

    async with session_factory() as session:
        await _insert_movie(session, tenant, movie_id)
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.add(clip)
        await session.commit()

    clip.mark_rendered(bucket="renders", key=f"{clip.id}.mp4")
    clip.mark_subtitled(bucket="subtitled", key=f"{clip.id}.ass.mp4")

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.update(clip)
        await session.commit()

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        reloaded = await repo.get(clip.id)

    assert reloaded is not None
    assert reloaded.status is ClipStatus.SUBTITLED
    assert reloaded.render_bucket == "renders"
    assert reloaded.render_key == f"{clip.id}.mp4"
    assert reloaded.subtitled_bucket == "subtitled"
    assert reloaded.subtitled_key == f"{clip.id}.ass.mp4"


async def test_branded_ref_roundtrips(session_factory) -> None:
    tenant = new_tenant_id()
    ctx = TenantContext(tenant_id=tenant)
    movie_id = new_movie_id()
    clip = Clip.discover(tenant, movie_id, TimeRange(10.0, 25.0))

    async with session_factory() as session:
        await _insert_movie(session, tenant, movie_id)
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.add(clip)
        await session.commit()

    clip.mark_rendered(bucket="renders", key=f"{clip.id}.mp4")
    clip.mark_subtitled(bucket="subtitled", key=f"{clip.id}.ass.mp4")
    clip.mark_branded(bucket="renders", key=f"{clip.id}.branded.mp4")

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.update(clip)
        await session.commit()

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        reloaded = await repo.get(clip.id)

    assert reloaded is not None
    assert reloaded.status is ClipStatus.BRANDED
    assert reloaded.render_bucket == "renders"
    assert reloaded.render_key == f"{clip.id}.mp4"
    assert reloaded.subtitled_bucket == "subtitled"
    assert reloaded.subtitled_key == f"{clip.id}.ass.mp4"
    assert reloaded.branded_bucket == "renders"
    assert reloaded.branded_key == f"{clip.id}.branded.mp4"



async def test_ready_metadata_roundtrips(session_factory) -> None:
    """READY status + all metadata columns survive a fresh-session reload."""
    tenant = new_tenant_id()
    ctx = TenantContext(tenant_id=tenant)
    movie_id = new_movie_id()
    clip = Clip.discover(tenant, movie_id, TimeRange(10.0, 25.0))

    async with session_factory() as session:
        await _insert_movie(session, tenant, movie_id)
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.add(clip)
        await session.commit()

    clip.mark_rendered(bucket="media", key=f"renders/m-1/{clip.id}.mp4")
    clip.mark_subtitled(bucket="media", key=f"renders/m-1/{clip.id}.sub.mp4")
    clip.mark_branded(bucket="media", key=f"renders/m-1/{clip.id}.branded.mp4")
    clip.mark_ready(
        title="Great Title", description="Nice description.",
        hashtags=["#a", "#b"], thumb_bucket="media",
        thumb_key=f"renders/m-1/{clip.id}.thumb.jpg",
    )

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        await repo.update(clip)
        await session.commit()

    async with session_factory() as session:
        repo = SqlAlchemyClipRepository(session, ctx)
        reloaded = await repo.get(clip.id)

    assert reloaded is not None
    assert reloaded.status is ClipStatus.READY
    assert reloaded.seo_title == "Great Title"
    assert reloaded.seo_description == "Nice description."
    assert reloaded.hashtags == ["#a", "#b"]
    assert (reloaded.thumb_bucket, reloaded.thumb_key) == (
        "media", f"renders/m-1/{clip.id}.thumb.jpg",
    )
