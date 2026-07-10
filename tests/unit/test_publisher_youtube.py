"""Unit tests for the YouTube adapter's error classification (no network)."""
from __future__ import annotations

import pytest

from vpipe.core.errors import InvariantViolation, RetryableError
from vpipe.plugins.publisher_youtube import YouTubePublisher, YouTubePublisherConfig


def _map(exc: Exception) -> Exception:
    return YouTubePublisher(YouTubePublisherConfig())._map_error(exc, "upload")


def test_dns_failure_is_retryable() -> None:
    """Real-run regression: httplib2.ServerNotFoundError('Unable to find the
    server at youtube.googleapis.com') is a transient network blip, not a
    terminal API failure — it must retry, not DLQ."""
    exc = Exception("Unable to find the server at youtube.googleapis.com")
    assert isinstance(_map(exc), RetryableError)


@pytest.mark.parametrize("msg", [
    "Name or service not known",
    "getaddrinfo failed",
    "Temporary failure in name resolution",
    "[Errno 104] Connection reset by peer",
])
def test_network_flavoured_messages_are_retryable(msg: str) -> None:
    assert isinstance(_map(Exception(msg)), RetryableError)


def test_quota_reason_defers_to_reset_not_terminal() -> None:
    """Increment 11: quota exhaustion is a DEFER (park until the real reset),
    not a terminal DLQ — a DLQ would burn the clip's idempotency key."""
    from datetime import UTC, datetime

    from vpipe.core.errors import DeferTask

    class _QuotaErr(Exception):
        error_details = [{"reason": "quotaExceeded"}]

    mapped = _map(_QuotaErr("quota"))
    assert isinstance(mapped, DeferTask)
    assert mapped.until > datetime.now(UTC)          # future reset boundary
    assert "quota" in mapped.reason


def test_5xx_is_retryable() -> None:
    class _Resp:
        status = 503

    class _ServerErr(Exception):
        resp = _Resp()

    assert isinstance(_map(_ServerErr("backend error")), RetryableError)


def test_unknown_is_terminal() -> None:
    assert isinstance(_map(Exception("invalid videoDefinition")), InvariantViolation)


@pytest.mark.parametrize("msg", [
    # the EXACT wording Google returned in the real-run incident
    "The authenticated user doesn't have permissions to upload and set "
    "custom video thumbnails.",
    "The account must be verified to use custom thumbnails",
    "Forbidden",
])
def test_thumbnail_refusal_markers_match_real_google_wording(msg: str) -> None:
    """Real-run incident: the old all-of markers ('verified' AND 'thumbnail')
    missed Google's actual permissions message — the task DLQ'd AFTER a
    successful upload and a replay would have re-uploaded a duplicate."""
    from vpipe.plugins.publisher_youtube import _THUMB_REFUSAL_MARKERS

    lowered = msg.lower()
    assert any(marker in lowered for marker in _THUMB_REFUSAL_MARKERS)
