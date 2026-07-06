"""Shared SQLAlchemy persistence base.

Portability solved once here so every ORM is identical across sqlite (local)
and postgres (docker): a JSON type that becomes JSONB on postgres, generic
Uuid/DateTime, tenant + timestamp mixins, and a connect-time listener that
turns on SQLite foreign-key enforcement and WAL. Imports only stdlib +
SQLAlchemy + vpipe.core (no context/framework imports).
"""
from __future__ import annotations

import uuid
from datetime import UTC, datetime

from sqlalchemy import JSON, DateTime, Uuid, event, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncAttrs, AsyncEngine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

__all__ = [
    "Base",
    "PortableJSON",
    "TenantMixin",
    "TimestampMixin",
    "register_sqlite_pragmas",
    "utcnow",
]


def utcnow() -> datetime:
    """Return a timezone-aware UTC ``datetime`` for application-side defaults."""
    return datetime.now(UTC)


# JSONB on postgresql (indexable, typed), generic JSON elsewhere (sqlite).
PortableJSON = JSON().with_variant(JSONB(), "postgresql")


class Base(AsyncAttrs, DeclarativeBase):
    """Declarative base for all ORM models (async-attribute aware)."""


class TenantMixin:
    """Adds an indexed, non-null ``tenant_id`` column for multi-tenant scoping."""

    tenant_id: Mapped[uuid.UUID] = mapped_column(Uuid(), index=True, nullable=False)


class TimestampMixin:
    """Adds server-managed ``created_at`` / ``updated_at`` timestamp columns."""

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


def register_sqlite_pragmas(engine: AsyncEngine) -> None:
    """Enable FK enforcement + WAL on every new sqlite connection.

    No-op for non-sqlite engines. The listener is attached to the underlying
    sync engine; SQLAlchemy runs it inside the asyncio greenlet for aiosqlite.
    """
    if engine.dialect.name != "sqlite":
        return

    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragmas(dbapi_connection: object, _record: object) -> None:
        cursor = dbapi_connection.cursor()  # type: ignore[attr-defined]
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
        finally:
            cursor.close()
