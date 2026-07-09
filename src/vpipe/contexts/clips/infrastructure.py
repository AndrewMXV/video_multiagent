"""SQLAlchemy ORM + tenant-scoped repository for the clips context."""
from __future__ import annotations

from uuid import UUID

from sqlalchemy import ForeignKey, String, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import Uuid

from vpipe.contexts.clips.domain import Clip, ClipStatus
from vpipe.core.errors import CrossTenantAccess
from vpipe.core.observability import get_logger
from vpipe.core.tenancy import TenantContext
from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin

_logger = get_logger("vpipe.contexts.clips.infrastructure")


class ClipORM(Base, TenantMixin, TimestampMixin):
    """Persistence row for a discovered clip. Uniqueness/scoping is per tenant."""

    __tablename__ = "clips"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    movie_id: Mapped[UUID] = mapped_column(
        Uuid, ForeignKey("movies.id"), index=True, nullable=False
    )
    start_time: Mapped[float] = mapped_column(nullable=False)
    end_time: Mapped[float] = mapped_column(nullable=False)
    duration: Mapped[float] = mapped_column(nullable=False)
    viral_score: Mapped[float | None] = mapped_column(nullable=True)
    emotion: Mapped[str | None] = mapped_column(String(64), nullable=True)
    characters: Mapped[list] = mapped_column(PortableJSON, default=list, nullable=False)
    transcript: Mapped[str | None] = mapped_column(String, nullable=True)
    status: Mapped[str] = mapped_column(
        String(32), default=ClipStatus.DISCOVERED.value, nullable=False
    )
    render_bucket: Mapped[str | None] = mapped_column(String, nullable=True)
    render_key: Mapped[str | None] = mapped_column(String, nullable=True)
    subtitled_bucket: Mapped[str | None] = mapped_column(String, nullable=True)
    subtitled_key: Mapped[str | None] = mapped_column(String, nullable=True)
    branded_bucket: Mapped[str | None] = mapped_column(String, nullable=True)
    branded_key: Mapped[str | None] = mapped_column(String, nullable=True)
    seo_title: Mapped[str | None] = mapped_column(String, nullable=True)
    seo_description: Mapped[str | None] = mapped_column(String, nullable=True)
    hashtags: Mapped[list] = mapped_column(PortableJSON, default=list, nullable=False)
    thumb_bucket: Mapped[str | None] = mapped_column(String, nullable=True)
    thumb_key: Mapped[str | None] = mapped_column(String, nullable=True)
    qa_reasons: Mapped[list] = mapped_column(PortableJSON, default=list, nullable=False)
    published_video_id: Mapped[str | None] = mapped_column(String, nullable=True)
    published_url: Mapped[str | None] = mapped_column(String, nullable=True)


def _to_orm(clip: Clip) -> ClipORM:
    """Map a domain Clip to its ORM row."""
    return ClipORM(
        id=clip.id,
        tenant_id=clip.tenant_id,
        movie_id=clip.movie_id,
        start_time=clip.start_time,
        end_time=clip.end_time,
        duration=clip.duration,
        viral_score=clip.viral_score,
        emotion=clip.emotion,
        characters=list(clip.characters),
        transcript=clip.transcript,
        status=clip.status.value,
        render_bucket=clip.render_bucket,
        render_key=clip.render_key,
        subtitled_bucket=clip.subtitled_bucket,
        subtitled_key=clip.subtitled_key,
        branded_bucket=clip.branded_bucket,
        branded_key=clip.branded_key,
        seo_title=clip.seo_title,
        seo_description=clip.seo_description,
        hashtags=list(clip.hashtags),
        thumb_bucket=clip.thumb_bucket,
        thumb_key=clip.thumb_key,
        qa_reasons=list(clip.qa_reasons),
        published_video_id=clip.published_video_id,
        published_url=clip.published_url,
        created_at=clip.created_at,
        updated_at=clip.updated_at,
    )


def _to_domain(orm: ClipORM) -> Clip:
    """Map an ORM row to a domain Clip."""
    return Clip(
        id=orm.id,
        tenant_id=orm.tenant_id,
        movie_id=orm.movie_id,
        start_time=orm.start_time,
        end_time=orm.end_time,
        duration=orm.duration,
        viral_score=orm.viral_score,
        emotion=orm.emotion,
        characters=list(orm.characters or []),
        transcript=orm.transcript,
        status=ClipStatus(orm.status),
        render_bucket=orm.render_bucket,
        render_key=orm.render_key,
        subtitled_bucket=orm.subtitled_bucket,
        subtitled_key=orm.subtitled_key,
        branded_bucket=orm.branded_bucket,
        branded_key=orm.branded_key,
        seo_title=orm.seo_title,
        seo_description=orm.seo_description,
        hashtags=list(orm.hashtags or []),
        thumb_bucket=orm.thumb_bucket,
        thumb_key=orm.thumb_key,
        qa_reasons=list(orm.qa_reasons or []),
        published_video_id=orm.published_video_id,
        published_url=orm.published_url,
        created_at=orm.created_at,
        updated_at=orm.updated_at,
    )


class SqlAlchemyClipRepository:
    """Tenant-scoped ClipRepository: auto-filters and stamps ``tenant_id``."""

    def __init__(self, session: AsyncSession, tenant: TenantContext) -> None:
        self._session = session
        self._tenant = tenant
        self._log = _logger.bind(tenant_id=str(tenant.tenant_id))

    async def add(self, entity: Clip) -> Clip:
        if entity.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip tenant {entity.tenant_id} != scope {self._tenant.tenant_id}"
            )
        orm = _to_orm(entity)
        orm.tenant_id = self._tenant.tenant_id
        self._session.add(orm)
        await self._session.flush()
        self._log.info(
            "clip_added", clip_id=str(entity.id), movie_id=str(entity.movie_id)
        )
        return entity

    async def get(self, id: UUID) -> Clip | None:
        orm = await self._session.get(ClipORM, id)
        if orm is None:
            return None
        if orm.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip {id} not visible to tenant {self._tenant.tenant_id}"
            )
        return _to_domain(orm)

    async def update(self, entity: Clip) -> Clip:
        if entity.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip tenant {entity.tenant_id} != scope {self._tenant.tenant_id}"
            )
        orm = await self._session.get(ClipORM, entity.id)
        if orm is None or orm.tenant_id != self._tenant.tenant_id:
            raise CrossTenantAccess(
                f"clip {entity.id} not visible to tenant {self._tenant.tenant_id}"
            )
        orm.viral_score = entity.viral_score
        orm.emotion = entity.emotion
        orm.characters = list(entity.characters)
        orm.transcript = entity.transcript
        orm.status = entity.status.value
        orm.render_bucket = entity.render_bucket
        orm.render_key = entity.render_key
        orm.subtitled_bucket = entity.subtitled_bucket
        orm.subtitled_key = entity.subtitled_key
        orm.branded_bucket = entity.branded_bucket
        orm.branded_key = entity.branded_key
        orm.seo_title = entity.seo_title
        orm.seo_description = entity.seo_description
        orm.hashtags = list(entity.hashtags)
        orm.thumb_bucket = entity.thumb_bucket
        orm.thumb_key = entity.thumb_key
        orm.qa_reasons = list(entity.qa_reasons)
        orm.published_video_id = entity.published_video_id
        orm.published_url = entity.published_url
        orm.updated_at = entity.updated_at
        await self._session.flush()
        return entity

    async def list_for_movie(self, movie_id: UUID) -> list[Clip]:
        stmt = (
            select(ClipORM)
            .where(
                ClipORM.tenant_id == self._tenant.tenant_id,
                ClipORM.movie_id == movie_id,
            )
            .order_by(ClipORM.start_time)
        )
        result = await self._session.execute(stmt)
        return [_to_domain(orm) for orm in result.scalars().all()]
