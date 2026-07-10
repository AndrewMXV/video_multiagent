"""Publisher port: upload a finished clip bundle to an external platform.

Adapters are mechanical uploaders; WHAT to publish (which clips, when, with
what metadata) is decided by the operator command / future scheduler, never
here. ``set_thumbnail`` returning ``False`` is a BENIGN platform refusal
(e.g. YouTube requires a verified account for custom thumbnails) — the video
itself is published either way.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class PublishResult:
    """The platform's handle for an uploaded video.

    ``upload_status``/``rejection_reason`` carry the platform's post-upload
    verdict (YouTube ``status.uploadStatus`` / ``status.rejectionReason``): a
    ``rejected`` upload (copyright/duplicate/inappropriate) produced a video id
    but no publishable video — the worker records it and never marks it
    published (increment 12).
    """

    video_id: str
    url: str
    upload_status: str | None = None
    rejection_reason: str | None = None


class Publisher(ABC):
    @abstractmethod
    async def upload_video(
        self,
        video: Path,
        *,
        title: str,
        description: str,
        tags: list[str],
        privacy: str,
        language: str,
    ) -> PublishResult:
        """Upload ``video`` with its metadata; returns the platform handle."""

    @abstractmethod
    async def set_thumbnail(self, video_id: str, thumbnail: Path) -> bool:
        """Attach a custom cover. True = set; False = benign platform refusal."""
