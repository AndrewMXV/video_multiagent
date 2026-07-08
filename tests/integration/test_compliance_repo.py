"""ComplianceRepo (alive since inc 8): insert-only audit trail roundtrip."""
from __future__ import annotations

import pytest
from sqlalchemy import select

from vpipe.contexts.compliance.infrastructure import ComplianceEventORM, ComplianceRepo
from vpipe.core.ids import new_tenant_id
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory

pytestmark = pytest.mark.asyncio


async def test_compliance_record_roundtrips(tmp_path) -> None:
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path}/c.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = create_session_factory(engine)
    tenant = new_tenant_id()

    async with factory() as session:
        repo = ComplianceRepo(session, tenant)
        await repo.record(
            entity_type="clip", entity_id="c-1", event_type="qa.rejected",
            details={"checks": [{"name": "audio_silence", "passed": False}]},
        )
        await session.commit()

    async with factory() as session:
        rows = (await session.execute(select(ComplianceEventORM))).scalars().all()
    assert len(rows) == 1
    row = rows[0]
    assert (row.entity_type, row.entity_id, row.event_type) == ("clip", "c-1", "qa.rejected")
    assert row.details["checks"][0]["name"] == "audio_silence"
    assert str(row.tenant_id) == str(tenant)
    await engine.dispose()



def test_compliance_record_works_against_a_migrated_db(tmp_path) -> None:
    """Regression (first real qa run): the ORM carried a TimestampMixin
    updated_at column that migration 0001 never created — ORM-built test DBs
    masked it, and the first INSERT against the migration-built live DB
    crashed the whole stack. This test exercises the PRODUCTION path:
    alembic-migrated schema + a real ComplianceRepo insert. Sync test: alembic
    calls asyncio.run itself, so it cannot run inside a running loop."""
    import asyncio

    from alembic import command
    from alembic.config import Config

    db = tmp_path / "mig.db"
    cfg = Config("alembic.ini")
    cfg.set_main_option("script_location", "migrations")
    cfg.set_main_option("sqlalchemy.url", f"sqlite+aiosqlite:///{db}")
    command.upgrade(cfg, "head")

    async def _exercise() -> None:
        engine = create_engine(f"sqlite+aiosqlite:///{db}")
        factory = create_session_factory(engine)
        tenant = new_tenant_id()
        async with factory() as session:
            repo = ComplianceRepo(session, tenant)
            await repo.record(entity_type="clip", entity_id="c-1",
                              event_type="qa.approved", details={"checks": []})
            await session.commit()
        async with factory() as session:
            rows = (await session.execute(select(ComplianceEventORM))).scalars().all()
        assert len(rows) == 1 and rows[0].created_at is not None
        await engine.dispose()

    asyncio.run(_exercise())
