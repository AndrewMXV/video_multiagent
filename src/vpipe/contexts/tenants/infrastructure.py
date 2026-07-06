"""Tenant persistence: ORM, control-plane repository, and default-tenant seeding.

The ``tenants`` table is itself the tenant root, so it carries NO ``tenant_id``
column (it does not use ``TenantMixin``). Repository access here is control-plane,
not tenant-scoped.
"""
from __future__ import annotations

from uuid import UUID

from sqlalchemy import String, Uuid, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.contexts.tenants.domain import Tenant, TenantStatus
from vpipe.core.ids import TenantId, new_tenant_id
from vpipe.core.observability import get_logger
from vpipe.persistence.base import Base, TimestampMixin

logger = get_logger(__name__)

DEFAULT_TENANT_SLUG = "default"
DEFAULT_TENANT_NAME = "Default Tenant"


class TenantORM(Base, TimestampMixin):
    """The ``tenants`` table. ``slug`` is globally unique (control-plane scope)."""

    __tablename__ = "tenants"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=new_tenant_id)
    name: Mapped[str] = mapped_column(String(255))
    slug: Mapped[str] = mapped_column(String(255), unique=True, index=True)
    status: Mapped[str] = mapped_column(String(32), default=TenantStatus.ACTIVE.value)


def _to_domain(orm: TenantORM) -> Tenant:
    """Map an ORM row to the pure domain value object."""
    return Tenant(
        id=TenantId(str(orm.id)),
        name=orm.name,
        slug=orm.slug,
        status=TenantStatus(orm.status),
        created_at=orm.created_at,
        updated_at=orm.updated_at,
    )


class SqlAlchemyTenantRepository:
    """Control-plane repository over the tenants table (not tenant-scoped)."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, tenant_id: UUID) -> Tenant | None:
        """Load a tenant by primary key, or ``None`` if absent."""
        orm = await self._session.get(TenantORM, tenant_id)
        return _to_domain(orm) if orm is not None else None

    async def get_by_slug(self, slug: str) -> Tenant | None:
        """Load a tenant by its unique slug, or ``None`` if absent."""
        result = await self._session.execute(
            select(TenantORM).where(TenantORM.slug == slug)
        )
        orm = result.scalar_one_or_none()
        return _to_domain(orm) if orm is not None else None

    async def add(self, tenant: Tenant) -> Tenant:
        """Insert a tenant and return the persisted (timestamped) value."""
        orm = TenantORM(
            id=tenant.id,
            name=tenant.name,
            slug=tenant.slug,
            status=tenant.status.value,
        )
        self._session.add(orm)
        await self._session.flush()
        await self._session.refresh(orm)
        return _to_domain(orm)


async def seed_default_tenant(session: AsyncSession) -> Tenant:
    """Create the default tenant if absent; idempotent by ``slug == "default"``.

    Flushes (does not commit) so a caller can bundle seeding into a larger
    transaction. Returns the existing row on repeat calls, so the tenant id is
    stable across every invocation.
    """
    result = await session.execute(
        select(TenantORM).where(TenantORM.slug == DEFAULT_TENANT_SLUG)
    )
    existing = result.scalar_one_or_none()
    if existing is not None:
        logger.info(
            "tenant.seed.exists",
            slug=DEFAULT_TENANT_SLUG,
            tenant_id=str(existing.id),
        )
        return _to_domain(existing)

    orm = TenantORM(
        id=new_tenant_id(),
        name=DEFAULT_TENANT_NAME,
        slug=DEFAULT_TENANT_SLUG,
        status=TenantStatus.ACTIVE.value,
    )
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    logger.info("tenant.seeded", slug=DEFAULT_TENANT_SLUG, tenant_id=str(orm.id))
    return _to_domain(orm)
