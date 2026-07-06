"""Integration tests for the shared persistence base and engine helpers.

Verifies: metadata create_all on sqlite; portable JSON + UUID + tenant_id
round-trip; server-side timestamps populate; sqlite FK pragma enabled on connect.
"""
from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import Uuid, text
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin
from vpipe.persistence.engine import create_engine, create_session_factory


class _Widget(Base, TenantMixin, TimestampMixin):
    """Throwaway model living only in this test module's import scope."""

    __tablename__ = "_widgets_test"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(), primary_key=True)
    data: Mapped[dict] = mapped_column(PortableJSON, nullable=False)


@pytest.fixture
def sqlite_dsn(tmp_path: Path) -> str:
    return f"sqlite+aiosqlite:///{tmp_path / 'base.db'}"


async def test_metadata_create_and_portable_roundtrip(sqlite_dsn: str) -> None:
    engine = create_engine(sqlite_dsn)
    session_factory = create_session_factory(engine)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        tenant_id = uuid.uuid4()
        widget_id = uuid.uuid4()
        payload = {"k": "v", "n": 3, "nested": {"a": [1, 2]}}

        async with session_factory() as session:
            session.add(_Widget(id=widget_id, tenant_id=tenant_id, data=payload))
            await session.commit()

        async with session_factory() as session:
            loaded = await session.get(_Widget, widget_id)
            assert loaded is not None
            assert isinstance(loaded.id, uuid.UUID)
            assert loaded.id == widget_id
            assert loaded.tenant_id == tenant_id
            assert loaded.data == payload  # dict preserved through PortableJSON
            assert loaded.created_at is not None
            assert loaded.updated_at is not None
    finally:
        await engine.dispose()


async def test_sqlite_foreign_keys_pragma_enabled(sqlite_dsn: str) -> None:
    engine = create_engine(sqlite_dsn)
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("PRAGMA foreign_keys"))
            assert result.scalar() == 1
    finally:
        await engine.dispose()
