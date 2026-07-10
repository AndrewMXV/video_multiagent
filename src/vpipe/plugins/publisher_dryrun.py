"""Dry-run Publisher: a real provider name that never touches a network.

The second-platform stub for increment 13 — it exercises the whole
multi-platform path locally (own publications rows, own schedule, own
idempotency) with no external credentials. A real TikTok/Reels adapter
implements the same ``Publisher`` port and drops into its place.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

from vpipe.core.observability import get_logger
from vpipe.core.ports.publisher import Publisher, PublishResult

_logger = get_logger("vpipe.plugins.publisher_dryrun")


class DryRunPublisher(Publisher):
    """Logs the "upload" and returns a deterministic id; accepts thumbnails."""

    def __init__(self, *, platform: str = "dryrun") -> None:
        self._platform = platform

    async def upload_video(
        self, video: Path, *, title: str, description: str,
        tags: list[str], privacy: str, language: str,
    ) -> PublishResult:
        # Deterministic, content-derived id (idempotent across retries).
        digest = hashlib.sha1(f"{self._platform}:{title}".encode()).hexdigest()[:11]
        _logger.info(
            "dryrun.upload", platform=self._platform, title=title,
            privacy=privacy, video=str(video), video_id=digest,
        )
        return PublishResult(
            video_id=digest,
            url=f"https://{self._platform}.example/{digest}",
            upload_status="uploaded",
        )

    async def set_thumbnail(self, video_id: str, thumbnail: Path) -> bool:  # noqa: ARG002
        return True
