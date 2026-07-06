"""Integration tests for the FastAPI edge and the Typer CLI surface.

Uses a temp file-backed SQLite DB so the schema created by one engine is
visible to the app's engine (same DSN). Schema is built with
Base.metadata.create_all after importing every ORM-defining module.
"""
from __future__ import annotations  # noqa: I001

import asyncio
import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select
from typer.testing import CliRunner

from vpipe.core.config import load_settings
from vpipe.persistence.base import Base
from vpipe.persistence.engine import create_engine, create_session_factory

# Import every ORM module so Base.metadata is fully populated before create_all.
import vpipe.contexts.tenants.infrastructure  # noqa: F401
import vpipe.contexts.movies.infrastructure  # noqa: F401
import vpipe.contexts.clips.infrastructure  # noqa: F401
import vpipe.persistence.task_store  # noqa: F401
import vpipe.persistence.workflow_store  # noqa: F401
import vpipe.persistence.outbox  # noqa: F401

from vpipe.contexts.movies.domain import MovieStatus
from vpipe.contexts.movies.infrastructure import MovieORM
from vpipe.persistence.outbox import OutboxRecordORM
from vpipe.interfaces.api import create_app


async def _create_schema(dsn: str) -> None:
    engine = create_engine(dsn)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()


async def _fetch_movie_and_outbox(dsn: str, movie_id: str) -> tuple[str, int]:
    engine = create_engine(dsn)
    session_factory = create_session_factory(engine)
    async with session_factory() as session:
        movie = (
            await session.execute(
                select(MovieORM).where(MovieORM.id == uuid.UUID(movie_id))
            )
        ).scalar_one()
        outbox_rows = (
            await session.execute(
                select(OutboxRecordORM).where(OutboxRecordORM.event_type == "movie.added")
            )
        ).scalars().all()
        status = movie.status
    await engine.dispose()
    return status, len(outbox_rows)


@pytest.fixture()
def local_settings(tmp_path):
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"
    asyncio.run(_create_schema(dsn))
    settings = load_settings("local")
    settings = settings.model_copy(
        update={"database": settings.database.model_copy(update={"dsn": dsn})}
    )
    return settings


@pytest.fixture()
def client(local_settings):
    app = create_app(local_settings)
    with TestClient(app) as test_client:
        yield test_client


def test_post_movie_returns_id_and_persists_registered(client, local_settings):
    resp = client.post(
        "/movies",
        json={
            "title": "The Test Movie",
            "source_path": "/media/test.mp4",
            "source": "library",
            "language": "en",
        },
    )
    assert resp.status_code == 201, resp.text
    movie_id = resp.json()["movie_id"]
    assert uuid.UUID(movie_id)  # valid UUID string

    status, outbox_count = asyncio.run(
        _fetch_movie_and_outbox(local_settings.database.dsn, movie_id)
    )
    assert status == MovieStatus.REGISTERED
    assert outbox_count == 1  # exactly one movie.added staged in the same txn


def test_get_unknown_workflow_returns_404(client):
    resp = client.get("/workflows/movie:00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404


def test_cli_exposes_all_commands():
    from vpipe.interfaces.cli import app as cli_app

    result = CliRunner().invoke(cli_app, ["--help"])
    assert result.exit_code == 0
    for command in ("migrate", "seed", "run-relay", "run-engine", "run-worker"):
        assert command in result.output


def test_main_exports_fastapi_app():
    from vpipe.interfaces.main import app as main_app

    assert isinstance(main_app, FastAPI)
