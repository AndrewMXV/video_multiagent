"""Alembic async migration environment.

Imports every module that defines ORM tables so ``Base.metadata`` is fully
populated for autogenerate/compare. Hand-written migrations run regardless, but
keeping the metadata complete lets future ``--autogenerate`` and the drift-guard
test see the whole schema.
"""

from __future__ import annotations  # noqa: I001

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from vpipe.persistence.base import Base

# --- Register all ORM tables on Base.metadata (import for side effects). ------
# Context ORMs.
import vpipe.contexts.tenants.infrastructure  # noqa: E402,F401
import vpipe.contexts.movies.infrastructure  # noqa: E402,F401
import vpipe.contexts.clips.infrastructure  # noqa: E402,F401

# Stub-context ORMs (schema completeness; each lives in infrastructure.py, T12).
import vpipe.contexts.channels.infrastructure  # noqa: E402,F401
import vpipe.contexts.publishing.infrastructure  # noqa: E402,F401
import vpipe.contexts.analytics.infrastructure  # noqa: E402,F401
import vpipe.contexts.compliance.infrastructure  # noqa: E402,F401

# Shared persistence ORMs (control-plane tables).
import vpipe.persistence.outbox  # noqa: E402,F401
import vpipe.persistence.task_store  # noqa: E402,F401
import vpipe.persistence.workflow_store  # noqa: E402,F401

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _run_migrations(connection: Connection) -> None:
    is_sqlite = connection.dialect.name == "sqlite"
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        render_as_batch=is_sqlite,
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url") or ""
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        render_as_batch=url.startswith("sqlite"),
    )
    with context.begin_transaction():
        context.run_migrations()


async def _run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(_run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
