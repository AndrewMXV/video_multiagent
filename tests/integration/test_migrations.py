"""Integration tests for the Alembic initial-schema migration."""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CORE_TABLES = {
    "tenants",
    "movies",
    "clips",
    "tasks",
    "processed_tasks",
    "outbox",
    "workflow_instances",
    "processed_advances",
    "transcripts",
    "compliance_events",  # alive since inc 8 (QA audit trail)
    "publications",  # alive since inc 9 (publish history)
    "notifications",  # alive since inc 12 (bot push dedupe ledger)
}
STUB_TABLES = {"channels", "analytics"}


def _alembic_config(async_url: str) -> Config:
    """Build an Alembic Config pinned to this project's migrations + a target DB."""
    cfg = Config(str(PROJECT_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(PROJECT_ROOT / "migrations"))
    cfg.set_main_option("sqlalchemy.url", async_url)
    return cfg


def _sync_url(db_path: Path) -> str:
    return f"sqlite:///{db_path}"


def _async_url(db_path: Path) -> str:
    return f"sqlite+aiosqlite:///{db_path}"


def test_upgrade_head_creates_core_tables(tmp_path):
    db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(db)), "head")

    engine = create_engine(_sync_url(db))
    try:
        tables = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert CORE_TABLES <= tables, f"missing core tables: {CORE_TABLES - tables}"


def test_core_key_columns_present(tmp_path):
    db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(db)), "head")

    engine = create_engine(_sync_url(db))
    try:
        insp = inspect(engine)
        cols = {t: {c["name"] for c in insp.get_columns(t)} for t in CORE_TABLES}
    finally:
        engine.dispose()

    # tenant_id stamped on every scoped table
    for t in CORE_TABLES - {"tenants", "processed_advances"}:
        assert "tenant_id" in cols[t], f"{t} lacks tenant_id"
    # column-name details that are easy to get wrong
    assert "metadata" in cols["movies"] and "meta" not in cols["movies"]
    assert {"movie_id", "start_time", "end_time", "duration"} <= cols["clips"]
    assert {"lease_token", "idempotency_key", "worker"} <= cols["tasks"]
    assert "version" in cols["workflow_instances"]
    assert "causation_event_id" in cols["processed_advances"]


def test_upgrade_head_creates_stub_tables(tmp_path):
    db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(db)), "head")

    engine = create_engine(_sync_url(db))
    try:
        tables = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    assert STUB_TABLES <= tables, f"missing stub tables: {STUB_TABLES - tables}"


def test_downgrade_base_is_clean(tmp_path):
    db = tmp_path / "mig.db"
    cfg = _alembic_config(_async_url(db))
    command.upgrade(cfg, "head")
    command.downgrade(cfg, "base")

    engine = create_engine(_sync_url(db))
    try:
        tables = set(inspect(engine).get_table_names())
    finally:
        engine.dispose()

    # only Alembic's own bookkeeping table may remain
    assert tables <= {"alembic_version"}, f"downgrade left tables: {tables - {'alembic_version'}}"


def test_migration_columns_match_orm_metadata(tmp_path):
    # Populate Base.metadata from the ORM modules (import for side effects).
    import vpipe.contexts.tenants.infrastructure  # noqa: I001,F401
    import vpipe.contexts.movies.infrastructure  # noqa: F401
    import vpipe.contexts.clips.infrastructure  # noqa: F401
    import vpipe.contexts.compliance.infrastructure  # noqa: F401
    import vpipe.contexts.publishing.infrastructure  # noqa: F401
    import vpipe.persistence.notifications  # noqa: F401
    import vpipe.persistence.outbox  # noqa: F401
    import vpipe.persistence.task_store  # noqa: F401
    import vpipe.persistence.workflow_store  # noqa: F401
    from vpipe.persistence.base import Base

    orm_db = tmp_path / "orm.db"
    orm_engine = create_engine(_sync_url(orm_db))
    try:
        Base.metadata.create_all(orm_engine)
        orm_insp = inspect(orm_engine)
        orm_cols = {t: {c["name"] for c in orm_insp.get_columns(t)} for t in CORE_TABLES}
    finally:
        orm_engine.dispose()

    mig_db = tmp_path / "mig.db"
    command.upgrade(_alembic_config(_async_url(mig_db)), "head")
    mig_engine = create_engine(_sync_url(mig_db))
    try:
        mig_insp = inspect(mig_engine)
        mig_cols = {t: {c["name"] for c in mig_insp.get_columns(t)} for t in CORE_TABLES}
    finally:
        mig_engine.dispose()

    assert mig_cols == orm_cols, {
        t: {
            "only_in_orm": orm_cols[t] - mig_cols[t],
            "only_in_migration": mig_cols[t] - orm_cols[t],
        }
        for t in CORE_TABLES
        if orm_cols[t] != mig_cols[t]
    }
