"""SQLAlchemy persistence for the Movies context.

Infrastructure ring: may import sqlalchemy + persistence base + this context's
domain. Enforces multi-tenancy centrally — every query auto-filters by the
UoW's tenant, ``add``/``update`` stamp/guard tenant_id, and a cross-tenant
write raises CrossTenantAccess.
"""
from __future__ import annotations

from uuid import UUID

from sqlalchemy import Float, Integer, String, UniqueConstraint, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.contexts.movies.domain import Movie, MovieStatus, TranscriptRecord
from vpipe.core.errors import CrossTenantAccess, InvariantViolation
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin

# Mapped ORM attribute names that mirror the domain scalar fields.
_SCALAR_FIELDS = (
    "title",
    "source",
    "language",
    "genre",
    "studio",
    "release_year",
    "duration",
    "source_path",
    "subtitle_path",
)


class MovieORM(Base, TenantMixin, TimestampMixin):
    """Movies table. Uniqueness is per-tenant on the source path."""

    __tablename__ = "movies"
    __table_args__ = (
        UniqueConstraint("tenant_id", "source_path", name="uq_movies_tenant_source_path"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True)
    title: Mapped[str] = mapped_column(String(512))
    source: Mapped[str] = mapped_column(String(128))
    language: Mapped[str] = mapped_column(String(32))
    genre: Mapped[str | None] = mapped_column(String(128), nullable=True)
    studio: Mapped[str | None] = mapped_column(String(256), nullable=True)
    release_year: Mapped[int | None] = mapped_column(Integer, nullable=True)
    duration: Mapped[float | None] = mapped_column(Float, nullable=True)
    source_path: Mapped[str] = mapped_column(String(1024))
    subtitle_path: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    # Domain attr `meta` maps to the reserved-name-safe DB column "metadata".
    meta: Mapped[dict] = mapped_column("metadata", PortableJSON, default=dict)
    status: Mapped[str] = mapped_column(String(32), default=MovieStatus.REGISTERED.value)


class SqlAlchemyMovieRepository:
    """Tenant-scoped MovieRepository over an AsyncSession."""

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant

    async def add(self, entity: Movie) -> Movie:
        self._guard_tenant(entity)
        orm = self._to_orm(entity)
        self._session.add(orm)
        await self._session.flush()
        return entity

    async def get(self, id: UUID) -> Movie | None:
        stmt = select(MovieORM).where(
            MovieORM.id == id,
            MovieORM.tenant_id == self._tenant.tenant_id,
        )
        orm = (await self._session.execute(stmt)).scalar_one_or_none()
        return self._to_domain(orm) if orm is not None else None

    async def update(self, entity: Movie) -> Movie:
        self._guard_tenant(entity)
        stmt = select(MovieORM).where(
            MovieORM.id == entity.id,
            MovieORM.tenant_id == self._tenant.tenant_id,
        )
        orm = (await self._session.execute(stmt)).scalar_one_or_none()
        if orm is None:
            raise InvariantViolation(f"movie {entity.id} not found for tenant scope")
        for field in _SCALAR_FIELDS:
            setattr(orm, field, getattr(entity, field))
        orm.meta = entity.meta
        orm.status = entity.status.value
        orm.updated_at = entity.updated_at
        await self._session.flush()
        return entity

    async def get_by_source_path(self, path: str) -> Movie | None:
        stmt = select(MovieORM).where(
            MovieORM.source_path == path,
            MovieORM.tenant_id == self._tenant.tenant_id,
        )
        orm = (await self._session.execute(stmt)).scalar_one_or_none()
        return self._to_domain(orm) if orm is not None else None

    # --- helpers ----------------------------------------------------------

    def _guard_tenant(self, entity: Movie) -> None:
        if entity.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"movie tenant {entity.tenant_id} != scope {self._tenant.tenant_id}"
            )

    def _to_orm(self, entity: Movie) -> MovieORM:
        return MovieORM(
            id=entity.id,
            tenant_id=self._tenant.tenant_id,
            title=entity.title,
            source=entity.source,
            language=entity.language,
            genre=entity.genre,
            studio=entity.studio,
            release_year=entity.release_year,
            duration=entity.duration,
            source_path=entity.source_path,
            subtitle_path=entity.subtitle_path,
            meta=entity.meta,
            status=entity.status.value,
            created_at=entity.created_at,
            updated_at=entity.updated_at,
        )

    def _to_domain(self, orm: MovieORM) -> Movie:
        return Movie(
            id=orm.id,
            tenant_id=orm.tenant_id,
            title=orm.title,
            source=orm.source,
            language=orm.language,
            genre=orm.genre,
            studio=orm.studio,
            release_year=orm.release_year,
            duration=orm.duration,
            source_path=orm.source_path,
            subtitle_path=orm.subtitle_path,
            meta=dict(orm.meta or {}),
            status=MovieStatus(orm.status),
            created_at=orm.created_at,
            updated_at=orm.updated_at,
        )


class TranscriptRecordORM(Base, TenantMixin, TimestampMixin):
    """Transcripts table. Uniqueness is per-tenant on the movie."""

    __tablename__ = "transcripts"
    __table_args__ = (
        UniqueConstraint("tenant_id", "movie_id", name="uq_transcripts_tenant_movie"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True)
    movie_id: Mapped[UUID] = mapped_column(Uuid(), index=True)
    language: Mapped[str] = mapped_column(String)
    segment_count: Mapped[int] = mapped_column(Integer)
    bucket: Mapped[str] = mapped_column(String)
    key: Mapped[str] = mapped_column(String)


class SqlAlchemyTranscriptRepository:
    """Tenant-scoped TranscriptRepository over an AsyncSession."""

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant

    async def add(self, rec: TranscriptRecord) -> TranscriptRecord:
        self._guard_tenant(rec)
        self._session.add(
            TranscriptRecordORM(
                id=rec.id,
                tenant_id=self._tenant.tenant_id,
                movie_id=rec.movie_id,
                language=rec.language,
                segment_count=rec.segment_count,
                bucket=rec.bucket,
                key=rec.key,
            )
        )
        await self._session.flush()
        return rec

    async def get_for_movie(self, movie_id: UUID) -> TranscriptRecord | None:
        stmt = select(TranscriptRecordORM).where(
            TranscriptRecordORM.tenant_id == self._tenant.tenant_id,
            TranscriptRecordORM.movie_id == movie_id,
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return self._to_domain(row) if row is not None else None

    # --- helpers ----------------------------------------------------------

    def _guard_tenant(self, rec: TranscriptRecord) -> None:
        if rec.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"transcript tenant {rec.tenant_id} != scope {self._tenant.tenant_id}"
            )

    def _to_domain(self, row: TranscriptRecordORM) -> TranscriptRecord:
        if row.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(f"transcript {row.id} belongs to another tenant")
        return TranscriptRecord(
            id=row.id,
            tenant_id=row.tenant_id,
            movie_id=row.movie_id,
            language=row.language,
            segment_count=row.segment_count,
            bucket=row.bucket,
            key=row.key,
            created_at=row.created_at,
        )
