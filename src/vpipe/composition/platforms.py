"""Multi-platform resolution: config -> publish targets + publisher adapters.

Bypasses the per-kind provider resolver (which caches ONE config per provider
name) so two platforms may share an adapter (e.g. two ``dryrun`` targets) with
distinct configs. Used by the composition root, the scheduler fan-out, and the
publishing worker (increment 13).
"""
from __future__ import annotations

from vpipe.core.config import PlatformSettings, Settings
from vpipe.core.errors import ProviderNotFound
from vpipe.core.ports.publisher import Publisher


def resolve_platforms(settings: Settings) -> list[PlatformSettings]:
    """The enabled publish targets.

    Explicit ``settings.platforms`` wins; otherwise synthesize a single
    ``youtube`` platform from the legacy ``publisher`` + ``scheduler`` sections
    so increment 11/12 single-platform behavior is byte-identical.
    """
    if settings.platforms:
        return [p for p in settings.platforms if p.enabled]
    sch = settings.scheduler
    return [
        PlatformSettings(
            name="youtube",
            provider=settings.publisher.provider,
            enabled=True,
            privacy_status=settings.publisher.privacy_status,
            daily_cap=sch.daily_cap,
            window_start_hour=sch.window_start_hour,
            window_end_hour=sch.window_end_hour,
            timezone=sch.timezone,
            interval_min=sch.interval_min,
        )
    ]


def _build_publisher(settings: Settings, platform: PlatformSettings) -> Publisher:
    if platform.provider == "fake":
        from vpipe.plugins.publisher_fake import FakePublisher, FakePublisherConfig
        return FakePublisher(FakePublisherConfig())
    if platform.provider == "dryrun":
        from vpipe.plugins.publisher_dryrun import DryRunPublisher
        return DryRunPublisher(platform=platform.name)
    if platform.provider == "youtube":
        from vpipe.plugins.publisher_youtube import YouTubePublisher, YouTubePublisherConfig
        return YouTubePublisher(YouTubePublisherConfig(
            client_secret_path=settings.publisher.client_secret_path,
            token_path=settings.publisher.token_path,
        ))
    raise ProviderNotFound(f"publisher {platform.provider!r} is not available in this build")


def build_publishers(settings: Settings) -> dict[str, Publisher]:
    """Map platform name -> its Publisher adapter, for every enabled platform."""
    return {p.name: _build_publisher(settings, p) for p in resolve_platforms(settings)}
