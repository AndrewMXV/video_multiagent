"""Async engine and session-factory construction.

One ``dsn`` string drives both local (``sqlite+aiosqlite``) and docker
(``postgresql+asyncpg``); no business code branches on the backend. Sessions
use ``expire_on_commit=False`` so returned objects stay usable after commit.
"""
from __future__ import annotations

import os

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from vpipe.persistence.base import register_sqlite_pragmas

__all__ = ["create_engine", "create_session_factory"]

_TRUTHY = {"1", "true", "yes", "on"}


def create_engine(dsn: str) -> AsyncEngine:
    """Create an async engine from ``dsn``.

    SQL echo is controlled by the ``VPIPE_SQL_ECHO`` environment variable.
    For sqlite DSNs the FK+WAL pragma listener is registered automatically.
    """
    echo = os.environ.get("VPIPE_SQL_ECHO", "").strip().lower() in _TRUTHY
    engine = create_async_engine(dsn, echo=echo)
    register_sqlite_pragmas(engine)
    return engine


def create_session_factory(
    engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    """Build an ``async_sessionmaker`` bound to ``engine``.

    ``expire_on_commit=False`` keeps ORM objects readable after ``commit()``,
    which the UnitOfWork (T13) relies on when returning entities to use-cases.
    """
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
