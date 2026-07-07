"""Unit tests for the settings/profile source stack."""
from __future__ import annotations

from vpipe.core.config import config_dir, load_settings


def test_config_dir_contains_profile_yaml() -> None:
    assert (config_dir() / "base.yaml").exists()
    assert (config_dir() / "local.yaml").exists()


def test_load_settings_local_defaults() -> None:
    settings = load_settings("local")
    assert settings.event_bus.backend == "memory"
    assert settings.task_queue.backend == "sqlite"
    assert settings.workflow_backend == "state_machine"
    assert settings.storage.provider == "local_fs"
    assert settings.database.dsn.startswith("sqlite+aiosqlite")


def test_env_overrides_yaml(monkeypatch) -> None:
    monkeypatch.setenv("VPIPE_EVENT_BUS__BACKEND", "redis")
    settings = load_settings("local")
    assert settings.event_bus.backend == "redis"


def test_load_settings_docker_profile() -> None:
    settings = load_settings("docker")
    assert settings.task_queue.backend == "postgres"
    assert settings.storage.provider == "minio"
    assert settings.database.dsn.startswith("postgresql+asyncpg")
    # D5: docker profile carries the redis DSN on the (new) event_bus.url field.
    assert settings.event_bus.backend == "redis"
    assert settings.event_bus.url == "redis://localhost:6379/0"
    assert settings.storage.region == "us-east-1"


def test_settings_have_llm_clip_rules_and_worker_knobs() -> None:
    s = load_settings("local")
    assert s.llm.provider == "fake" and s.llm.openai_model == "gpt-4o-mini"
    assert s.clip_rules.max_clips == 8 and s.clip_rules.min_clip_s == 15.0
    assert s.workers.lease_s == 60.0 and s.workers.handle_timeout_s == 900.0


def test_docker_profile_selects_openai_llm() -> None:
    settings = load_settings("docker")
    assert settings.llm.provider == "openai"
    assert settings.llm.openai_model == "gpt-4o-mini"
