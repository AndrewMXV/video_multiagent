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

from pydantic import BaseModel, Field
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


class VideoSettings(BaseModel):
    """Video-processing provider selector (VIDEO port)."""

    provider: Literal["fake", "ffmpeg"] = "fake"


class SttSettings(BaseModel):
    """Speech-to-text provider selector plus per-provider knobs (STT port)."""

    provider: Literal["fake", "openai", "whisper_local"] = "fake"
    openai_model: str = "whisper-1"
    # Read from the plain ``OPENAI_API_KEY`` env var when not set via config; a
    # nested ``VPIPE_STT__OPENAI_API_KEY`` or YAML value still takes precedence.
    openai_api_key: str | None = Field(
        default_factory=lambda: os.environ.get("OPENAI_API_KEY")
    )
    # whisper_local (self-host faster-whisper) knobs; requires the optional
    # ``whisper`` dependency extra (``pip install -e ".[whisper]"``).
    whisper_model: str = "base"
    whisper_device: str = "cpu"
    whisper_compute_type: str = "int8"


class LlmSettings(BaseModel):
    """LLM provider selector plus OpenAI-specific knobs (LLM port)."""

    provider: Literal["fake", "openai"] = "fake"
    openai_model: str = "gpt-4o-mini"
    # Read from the plain ``OPENAI_API_KEY`` env var when not set via config; a
    # nested ``VPIPE_LLM__OPENAI_API_KEY`` or YAML value still takes precedence.
    openai_api_key: str | None = Field(
        default_factory=lambda: os.environ.get("OPENAI_API_KEY")
    )
    # Any OpenAI-COMPATIBLE endpoint (NVIDIA NIM, vLLM, Ollama, ...): the same
    # adapter pointed elsewhere purely by config — the alt-provider/self-host seam.
    openai_base_url: str | None = None
    # Provider-specific request extensions, sent verbatim. From env, pass JSON:
    # VPIPE_LLM__OPENAI_EXTRA_BODY='{"chat_template_kwargs": {"thinking": false}}'
    openai_extra_body: dict[str, object] | None = None
    temperature: float = 0.0
    max_output_tokens: int = 1500
    max_input_tokens: int = 100_000
    timeout_s: float = 120.0
    sdk_max_retries: int = 2


class PublisherSettings(BaseModel):
    """Publishing provider selector plus YouTube-specific knobs.

    Back-compat single-platform config: when ``Settings.platforms`` is unset,
    ``resolve_platforms`` synthesizes one ``youtube`` platform from this section
    + the scheduler knobs, so increment 11/12 behavior is unchanged.
    """

    provider: Literal["fake", "youtube", "dryrun"] = "fake"
    privacy_status: Literal["private", "unlisted", "public"] = "private"
    client_secret_path: str = ".secrets/client_secret.json"
    token_path: str = ".secrets/youtube_token.json"


class PlatformSettings(BaseModel):
    """One publish target: a named platform + its adapter + its own schedule.

    ``name`` is the platform key stored in ``publications.platform`` and encoded
    in the ``publish:{name}:{clip_id}`` task key. ``provider`` selects the
    Publisher adapter. Each platform paces INDEPENDENTLY (own cap/window/tz),
    per the user's decision (increment 13).
    """

    name: str
    provider: Literal["fake", "youtube", "dryrun"] = "fake"
    enabled: bool = True
    privacy_status: Literal["private", "unlisted", "public"] = "private"
    daily_cap: int = 6
    window_start_hour: int = 9
    window_end_hour: int = 23
    timezone: str = "America/Los_Angeles"
    interval_min: int | None = None


class RenderSettings(BaseModel):
    """Render post-processing + music knobs (increment 10; user decisions).

    All default ON; ``false`` restores the pre-increment-10 output. ``mirror``
    and ``sharpen`` feed the RENDER stage's RenderProfile; ``music*`` feed the
    branding stage's mix (deterministic track pick from ``assets/music/``).
    """

    mirror: bool = True
    sharpen: bool = True
    music: bool = True
    music_gain_db: float = -12.0


class ClipRulesSettings(BaseModel):
    """Deterministic candidate-clip filtering rules (consumed by MovieAnalysis)."""

    min_clip_s: float = 25.0
    max_clip_s: float = 60.0
    max_clips: int = 8


class WorkerRuntimeSettings(BaseModel):
    """Runner knobs shared by every worker process (lease/heartbeat/timeout)."""

    lease_s: float = 60.0
    heartbeat_every_s: float | None = None  # None -> lease/3
    handle_timeout_s: float = 900.0


class TelegramSettings(BaseModel):
    """Telegram monitoring-bot knobs (increment 12).

    OFF by default: it needs a real bot token + chat, so it is opted into
    (``VPIPE_TELEGRAM__ENABLED=true``). When off, ``run-all`` never starts the
    bot and no notifier is built.
    """

    enabled: bool = False
    token: str | None = None
    chat_id: str | None = None
    poll_s: float = 5.0


class SchedulerSettings(BaseModel):
    """Autonomous publish-scheduler knobs (increment 11; user decisions).

    OFF by default: it drives REAL uploads, so it must be armed explicitly
    (``VPIPE_SCHEDULER__ENABLED=true``). When off, publishing stays manual via
    ``vpipe publish`` and ``run-all`` never starts the scheduler loop.
    """

    enabled: bool = False
    daily_cap: int = 6                       # ~10k quota / ~1600 units per upload
    window_start_hour: int = 9               # local active window [start, end)
    window_end_hour: int = 23
    timezone: str = "America/Los_Angeles"    # aligns the day with the quota reset
    interval_min: int | None = None          # None -> even spread across the window
    poll_s: float = 60.0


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
    video: VideoSettings = VideoSettings()
    stt: SttSettings = SttSettings()
    llm: LlmSettings = LlmSettings()
    publisher: PublisherSettings = PublisherSettings()
    render: RenderSettings = RenderSettings()
    clip_rules: ClipRulesSettings = ClipRulesSettings()
    workers: WorkerRuntimeSettings = WorkerRuntimeSettings()
    scheduler: SchedulerSettings = SchedulerSettings()
    telegram: TelegramSettings = TelegramSettings()
    # Multi-platform publish targets (increment 13). Empty -> one youtube
    # platform is synthesized from `publisher` + `scheduler` (back-compat).
    platforms: list[PlatformSettings] = Field(default_factory=list)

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
