"""Real YouTube publisher over the YouTube Data API v3 (resumable uploads).

Requires the optional ``youtube`` extra (``pip install -e ".[youtube]"``) and
OAuth credentials produced by ``vpipe youtube-auth`` (client secret + cached
token under ``.secrets/``, both gitignored). All googleapiclient calls are
synchronous — they run in ``asyncio.to_thread`` so the runner's heartbeat
keeps the lease alive through a slow upload.

Error mapping (decision #4 of the inc-9 spec):
- ``quotaExceeded``/``uploadLimitExceeded`` -> TERMINAL for the day (DLQ with a
  clear replay-tomorrow message; hourly retries would burn nothing but time).
- transient HTTP 5xx / network errors -> RetryableError (runner backs off).
- auth failures (invalid_grant / 401) -> terminal with a re-auth hint.
"""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

from pydantic import BaseModel

from vpipe.core.errors import DeferTask, InvariantViolation, RetryableError
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.publisher import Publisher, PublishResult
from vpipe.core.scheduling import next_youtube_quota_reset

_logger = get_logger(__name__)

# youtube.upload alone CANNOT read videos.list statistics/status (probed: 403
# "insufficient authentication scopes") — youtube.readonly is required for the
# bot's live-stats button (increment 12). Both are requested so one
# `vpipe youtube-auth` grants upload + read.
_SCOPES = [
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.readonly",
]
_QUOTA_REASONS = {"quotaExceeded", "dailyLimitExceeded", "uploadLimitExceeded"}
# Unverified-account thumbnail refusal: ANY of these fragments marks the error
# as a benign platform refusal (return False), not a failure. Real-run lesson:
# Google's actual message is "The authenticated user doesn't have permissions
# to upload and set custom video thumbnails." — the old all-of ("verified" AND
# "thumbnail") never matched it, so the task DLQ'd AFTER a successful upload.
_THUMB_REFUSAL_MARKERS = (
    "verified",
    "doesn't have permission",
    "does not have permission",
    "forbidden",
)
# Message fragments that mean "the NETWORK hiccuped", regardless of exception
# type (httplib2 raises plain ServerNotFoundError for DNS blips — a real-run
# lesson: it must RETRY, never DLQ).
_NETWORK_MARKERS = (
    "unable to find the server",
    "name or service not known",
    "temporary failure in name resolution",
    "getaddrinfo",
    "connection reset",
    "connection refused",
    "connection aborted",
    "timed out",
)


class YouTubePublisherConfig(BaseModel):
    client_secret_path: str = ".secrets/client_secret.json"
    token_path: str = ".secrets/youtube_token.json"


def _error_reason(exc: Exception) -> str:
    """Best-effort extraction of the API error 'reason' field."""
    reasons = getattr(exc, "error_details", None) or []
    for detail in reasons:
        if isinstance(detail, dict) and detail.get("reason"):
            return str(detail["reason"])
    return ""


class YouTubePublisher(Publisher):
    def __init__(self, config: YouTubePublisherConfig) -> None:
        self._config = config
        self._service: Any = None

    def _build_service(self) -> Any:
        """Load cached credentials and build the API client (sync, lazy)."""
        try:
            from google.auth.transport.requests import Request
            from google.oauth2.credentials import Credentials
            from googleapiclient.discovery import build
        except ImportError as exc:  # pragma: no cover - env-specific
            raise InvariantViolation(
                'publisher "youtube" selected but google libraries are not '
                'installed — pip install -e ".[youtube]"'
            ) from exc

        token_path = Path(self._config.token_path)
        if not token_path.is_file():
            raise InvariantViolation(
                f"no YouTube token at {token_path} — run `vpipe youtube-auth` first"
            )
        # Load the token with ITS OWN granted scopes (None), NOT the requested
        # _SCOPES: forcing the expanded set (youtube.readonly added in inc 12)
        # onto a token granted only youtube.upload makes refresh fail with
        # `invalid_scope`. A fresh `vpipe youtube-auth` grants the full _SCOPES;
        # an older upload-only token still refreshes + uploads (only /stats
        # degrades until re-auth). Real-run regression, found on the first
        # public publish.
        creds = Credentials.from_authorized_user_file(str(token_path))
        if creds.expired and creds.refresh_token:
            try:
                creds.refresh(Request())
            except Exception as exc:  # refresh failure = re-auth needed
                raise InvariantViolation(
                    f"YouTube token refresh failed ({exc}) — re-run `vpipe youtube-auth`"
                ) from exc
            token_path.write_text(creds.to_json(), encoding="utf-8")
        return build("youtube", "v3", credentials=creds, cache_discovery=False)

    async def _service_handle(self) -> Any:
        if self._service is None:
            self._service = await asyncio.to_thread(self._build_service)
        return self._service

    async def upload_video(
        self, video: Path, *, title: str, description: str,
        tags: list[str], privacy: str, language: str,
    ) -> PublishResult:
        service = await self._service_handle()

        def _upload() -> str:
            from googleapiclient.http import MediaFileUpload

            body = {
                "snippet": {
                    "title": title[:100],
                    "description": description,
                    "tags": [t.lstrip("#") for t in tags][:30],
                    "defaultLanguage": language,
                    "defaultAudioLanguage": language,
                },
                "status": {
                    "privacyStatus": privacy,
                    "selfDeclaredMadeForKids": False,
                },
            }
            media = MediaFileUpload(
                str(video), mimetype="video/mp4", resumable=True, chunksize=8 * 1024 * 1024
            )
            request = service.videos().insert(
                part="snippet,status", body=body, media_body=media
            )
            response = None
            while response is None:
                _status, response = request.next_chunk()
            return response

        try:
            response = await asyncio.to_thread(_upload)
        except Exception as exc:
            raise self._map_error(exc, "upload") from exc
        status = response.get("status", {}) if isinstance(response, dict) else {}
        video_id = str(response["id"])
        return PublishResult(
            video_id=video_id,
            url=f"https://youtu.be/{video_id}",
            upload_status=status.get("uploadStatus"),
            rejection_reason=status.get("rejectionReason"),
        )

    async def video_stats(self, video_ids: list[str]) -> dict[str, dict]:
        """Live metrics + status for ``video_ids`` via videos.list.

        Needs the ``youtube.readonly`` scope; a 403-insufficient-scope is
        surfaced as an InvariantViolation with a re-auth hint (the bot shows it).
        """
        if not video_ids:
            return {}
        service = await self._service_handle()

        def _list() -> dict:
            return service.videos().list(
                part="statistics,status,snippet", id=",".join(video_ids)
            ).execute()

        try:
            resp = await asyncio.to_thread(_list)
        except Exception as exc:  # noqa: BLE001 - classified below
            if "insufficient" in str(exc).lower() or "scope" in str(exc).lower():
                raise InvariantViolation(
                    "youtube stats: token lacks youtube.readonly — re-run "
                    "`vpipe youtube-auth` to enable live stats"
                ) from exc
            raise self._map_error(exc, "stats") from exc
        out: dict[str, dict] = {}
        for item in resp.get("items", []):
            st = item.get("statistics", {})
            out[item["id"]] = {
                "views": int(st.get("viewCount", 0)),
                "likes": int(st.get("likeCount", 0)),
                "comments": int(st.get("commentCount", 0)),
                "upload_status": item.get("status", {}).get("uploadStatus"),
                "title": item.get("snippet", {}).get("title"),
            }
        return out

    async def set_thumbnail(self, video_id: str, thumbnail: Path) -> bool:
        service = await self._service_handle()

        def _set() -> None:
            from googleapiclient.http import MediaFileUpload

            service.thumbnails().set(
                videoId=video_id,
                media_body=MediaFileUpload(str(thumbnail), mimetype="image/jpeg"),
            ).execute()

        try:
            await asyncio.to_thread(_set)
        except Exception as exc:
            message = str(exc).lower()
            if any(marker in message for marker in _THUMB_REFUSAL_MARKERS):
                # Unverified account: benign platform refusal, not a failure.
                return False
            raise self._map_error(exc, "thumbnail") from exc
        return True

    def _map_error(self, exc: Exception, op: str) -> Exception:
        reason = _error_reason(exc)
        status = getattr(getattr(exc, "resp", None), "status", None)
        if reason in _QUOTA_REASONS:
            # Quota is not a failure — DEFER the SAME task until the real reset
            # (midnight US Pacific). A terminal nack would burn the clip's
            # idempotency key; a backoff nack would exhaust max_retries before
            # the reset. DeferTask parks the task with attempt untouched.
            until = next_youtube_quota_reset(datetime.now(UTC))
            return DeferTask(
                until, f"youtube {op}: daily quota exhausted ({reason}) — deferred to reset"
            )
        if status is not None and int(status) >= 500:
            return RetryableError(f"youtube {op}: transient {status}: {exc}")
        message = str(exc).lower()
        if isinstance(exc, (ConnectionError, TimeoutError, OSError)) or any(
            marker in message for marker in _NETWORK_MARKERS
        ):
            return RetryableError(f"youtube {op}: network failure: {exc}")
        if status in (401,) or "invalid_grant" in str(exc):
            return InvariantViolation(
                f"youtube {op}: auth failed — re-run `vpipe youtube-auth` ({exc})"
            )
        return InvariantViolation(f"youtube {op}: terminal API failure: {exc}")


class YouTubePublisherFactory(PluginFactory):
    kind: ClassVar[ProviderKind] = ProviderKind.PUBLISHING
    name: ClassVar[str] = "youtube"
    config_model: ClassVar[type[BaseModel]] = YouTubePublisherConfig

    def create(self, config: BaseModel) -> object:
        if isinstance(config, YouTubePublisherConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = YouTubePublisherConfig.model_validate(config)
        else:
            cfg = YouTubePublisherConfig.model_validate(config.model_dump())
        return YouTubePublisher(cfg)
