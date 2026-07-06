"""Application settings assembled from a layered profile source stack.

Precedence (highest first): init kwargs > environment > ``.env`` >
``config/{APP_PROFILE}.yaml`` > ``config/base.yaml`` > secret files.
Only string *knobs* live here; the composition root maps each knob to a
concrete adapter (see ``vpipe.composition.registry``).
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic import BaseModel
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    YamlConfigSettingsSource,
)


def config_dir() -> Path:
    """Return the directory holding the YAML profiles.

    Overridable via ``VPIPE_CONFIG_DIR`` (used by tests and containers that
    ship config outside the source tree). Defaults to ``<repo>/config``.
    """
    override = os.environ.get("VPIPE_CONFIG_DIR")
    if override:
        return Path(override)
    # config.py lives at src/vpipe/core/config.py -> parents[3] == repo root.
    return Path(__file__).resolve().parents[3] / "config"


class DatabaseSettings(BaseModel):
    """Single async DSN driving engine + session factory."""

    dsn: str = "sqlite+aiosqlite:///./local.db"


class EventBusSettings(BaseModel):
    """Event bus backend selector plus an optional broker URL (redis)."""

    backend: Literal["memory", "redis"] = "memory"
    url: str | None = None


class TaskQueueSettings(BaseModel):
    """Durable task queue backend selector."""

    backend: Literal["sqlite", "postgres"] = "sqlite"


class StorageSettings(BaseModel):
    """Storage provider selector plus provider-specific knobs."""

    provider: Literal["local_fs", "minio"] = "local_fs"
    root: str = "./storage"
    endpoint: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    bucket: str = "vpipe"
    secure: bool = False
    region: str | None = None


class Settings(BaseSettings):
    """Top-level settings; nested sections map to config sub-trees."""

    model_config = SettingsConfigDict(
        env_prefix="VPIPE_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
    )

    profile: str = "local"
    database: DatabaseSettings = DatabaseSettings()
    event_bus: EventBusSettings = EventBusSettings()
    task_queue: TaskQueueSettings = TaskQueueSettings()
    workflow_backend: Literal["state_machine"] = "state_machine"
    storage: StorageSettings = StorageSettings()

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Layer YAML profile sources beneath init/env/dotenv."""
        profile = os.environ.get("APP_PROFILE", "local")
        cfg = config_dir()
        profile_source = YamlConfigSettingsSource(
            settings_cls, yaml_file=cfg / f"{profile}.yaml"
        )
        base_source = YamlConfigSettingsSource(
            settings_cls, yaml_file=cfg / "base.yaml"
        )
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            profile_source,
            base_source,
            file_secret_settings,
        )


def load_settings(profile: str | None = None) -> Settings:
    """Load settings for ``profile`` (defaults to ``APP_PROFILE`` env / ``local``)."""
    if profile is not None:
        os.environ["APP_PROFILE"] = profile
    return Settings()
