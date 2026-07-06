"""Tenant A's movie must be invisible to tenant B's tenant-scoped repositories."""
from vpipe.contexts.movies.domain import Movie, MovieStatus
from vpipe.core.ids import MovieId, new_tenant_id
from vpipe.core.tenancy import TenantContext


async def test_cross_tenant_movie_isolation(platform):
    a = platform.tenant_ctx
    b = TenantContext(tenant_id=new_tenant_id())

    # Register a movie under tenant A.
    async with platform.container.uow_factory(a) as uow:
        movie = Movie.register(
            tenant_id=a.tenant_id,
            title="A-only",
            source="library",
            language="en",
            source_path="library/a-only.mp4",
        )
        await uow.movies.add(movie)
        for event, meta in movie.pull_events():
            uow.add_event(event, meta)
        await uow.commit()
    movie_id = str(movie.id)

    # Tenant B cannot see it via any scoped read path.
    async with platform.container.uow_factory(b) as uow_b:
        assert await uow_b.movies.get(MovieId(movie_id)) is None
        assert await uow_b.movies.get_by_source_path("library/a-only.mp4") is None
        assert await uow_b.clips.list_for_movie(MovieId(movie_id)) == []

    # Tenant A still sees its own movie.
    async with platform.container.uow_factory(a) as uow_a:
        loaded = await uow_a.movies.get(MovieId(movie_id))
        assert loaded is not None
        assert loaded.title == "A-only"
        assert loaded.status is MovieStatus.REGISTERED
