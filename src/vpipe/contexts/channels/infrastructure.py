"""Channel ORM stub — schema completeness only, no behavior (spec §6).

Per-tenant configuration profiles (branding/subtitle/music/advertisement/
publishing) are stored as opaque, portable JSON blobs.
"""
from __future__ import annotations

from uuid import UUID, uuid4

from sqlalchemy import String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from vpipe.persistence.base import Base, PortableJSON, TenantMixin, TimestampMixin


class ChannelORM(Base, TenantMixin, TimestampMixin):
    """A publishing channel and its per-tenant configuration profiles."""

    __tablename__ = "channels"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(255))
    platform: Mapped[str] = mapped_column(String(64))
    language: Mapped[str] = mapped_column(String(16))
    branding_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    subtitle_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    music_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    advertisement_profile: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    publishing_schedule: Mapped[dict] = mapped_column(PortableJSON, default=dict)
    publishing_rules: Mapped[dict] = mapped_column(PortableJSON, default=dict)
