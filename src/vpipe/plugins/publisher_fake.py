"""Deterministic offline Publisher for local/CI (no network, no quota)."""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel

from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.publisher import Publisher, PublishResult


class FakePublisherConfig(BaseModel):
    thumbnail_accepted: bool = True  # False simulates an unverified account
    reject_reason: str | None = None  # non-None simulates a rejected upload (copyright/…)


class FakePublisher(Publisher):
    def __init__(self, config: FakePublisherConfig) -> None:
        self._config = config
        self.uploads: list[dict] = []
        self.thumbnails: list[tuple[str, str]] = []

    async def upload_video(
        self, video: Path, *, title: str, description: str,
        tags: list[str], privacy: str, language: str,
    ) -> PublishResult:
        payload = f"{title}:{video.stat().st_size}".encode()  # noqa: ASYNC240 - tiny fake
        video_id = hashlib.sha1(payload).hexdigest()[:11]  # YouTube-shaped id
        self.uploads.append({
            "video": str(video), "title": title, "description": description,
            "tags": list(tags), "privacy": privacy, "language": language,
            "video_id": video_id,
        })
        return PublishResult(
            video_id=video_id,
            url=f"https://youtu.be/{video_id}",
            upload_status="rejected" if self._config.reject_reason else "uploaded",
            rejection_reason=self._config.reject_reason,
        )

    async def set_thumbnail(self, video_id: str, thumbnail: Path) -> bool:
        self.thumbnails.append((video_id, str(thumbnail)))
        return self._config.thumbnail_accepted


class FakePublisherFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.PUBLISHING
    name: ClassVar[str] = "fake"
    config_model: ClassVar[type[BaseModel]] = FakePublisherConfig

    def create(self, config: BaseModel) -> object:
        if isinstance(config, FakePublisherConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = FakePublisherConfig.model_validate(config)
        else:
            cfg = FakePublisherConfig.model_validate(config.model_dump())
        return FakePublisher(cfg)
