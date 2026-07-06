"""Integration tests for the tenants table and the idempotent default-tenant seed."""
from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from vpipe.contexts.tenants.domain import TenantStatus
from vpipe.contexts.tenants.infrastructure import TenantORM, seed_default_tenant
from vpipe.core.ids import new_tenant_id
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory


@pytest.fixture
async def session_factory(tmp_path):
    """A file-backed SQLite engine with all tables created (in-memory is per-connection)."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'tenant.db'}"
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


async def test_seed_twice_same_session_yields_one_row_same_id(session_factory):
    async with session_factory() as session:
        first = await seed_default_tenant(session)
        second = await seed_default_tenant(session)
        await session.commit()

    assert first.slug == "default"
    assert first.status is TenantStatus.ACTIVE
    assert second.id == first.id            # second call is a no-op, not a new tenant

    async with session_factory() as session:
        rows = (await session.execute(select(TenantORM))).scalars().all()
    assert len(rows) == 1
    assert rows[0].slug == "default"


async def test_seed_across_sessions_returns_same_row(session_factory):
    async with session_factory() as session:
        first = await seed_default_tenant(session)
        await session.commit()
    async with session_factory() as session:
        second = await seed_default_tenant(session)
        await session.commit()

    assert second.id == first.id

    async with session_factory() as session:
        count = len((await session.execute(select(TenantORM))).scalars().all())
    assert count == 1


async def test_tenant_slug_is_unique(session_factory):
    async with session_factory() as session:
        session.add(TenantORM(id=new_tenant_id(), name="A", slug="acme", status="active"))
        session.add(TenantORM(id=new_tenant_id(), name="B", slug="acme", status="active"))
        with pytest.raises(IntegrityError):
            await session.commit()


async def test_control_plane_stub_tables_create(tmp_path):
    """The behaviorless stub ORMs register on Base.metadata and create cleanly."""
    from vpipe.contexts.analytics.infrastructure import AnalyticsORM
    from vpipe.contexts.channels.infrastructure import ChannelORM
    from vpipe.contexts.compliance.infrastructure import ComplianceEventORM
    from vpipe.contexts.publishing.infrastructure import PublicationORM

    dsn = f"sqlite+aiosqlite:///{tmp_path / 'schema.db'}"
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    tables = set(Base.metadata.tables)
    await engine.dispose()

    assert {"channels", "publications", "analytics", "compliance_events"} <= tables
    assert ChannelORM.__tablename__ == "channels"
    assert PublicationORM.__tablename__ == "publications"
    assert AnalyticsORM.__tablename__ == "analytics"
    assert ComplianceEventORM.__tablename__ == "compliance_events"
    # every stub carries the tenant dimension
    assert hasattr(ChannelORM, "tenant_id")
    assert hasattr(PublicationORM, "tenant_id")
