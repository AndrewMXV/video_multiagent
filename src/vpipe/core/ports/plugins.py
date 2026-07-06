"""Plugin registry + provider resolution ports (T6).

Three layers:
  * ``PluginFactory``  — knows how to build one concrete provider from config.
  * ``PluginRegistry`` — maps ``(kind, name) -> factory``; touched only by the
    composition root.
  * ``ProviderResolver`` — picks the provider port for a given tenant/channel
    config; ``name=None`` selects the profile/tenant default for that kind.

Only ``StorageProvider`` (see ``storage.py``) is built in this increment; the
other five kinds are named in ``ProviderKind`` and get their ABCs in the
increment that needs them. This module imports NOTHING from infrastructure.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from enum import StrEnum
from typing import ClassVar

from pydantic import BaseModel


class ProviderKind(StrEnum):
    """The categories of external capability a provider can supply."""

    STORAGE = "storage"
    LLM = "llm"
    STT = "stt"
    VIDEO = "video"
    PUBLISHING = "publishing"
    MUSIC = "music"


class PluginFactory(ABC):
    """Builds one concrete provider instance from a validated config.

    Concrete factories declare the three ClassVars and implement ``create``.
    ``name`` is unique within ``kind`` (e.g. ``"minio"`` for STORAGE).
    """

    kind: ClassVar[ProviderKind]
    name: ClassVar[str]
    config_model: ClassVar[type[BaseModel]]

    @abstractmethod
    def create(self, config: BaseModel) -> object:
        """Instantiate the provider from a ``config_model`` instance."""


class PluginRegistry(ABC):
    """Registry mapping ``(kind, name) -> PluginFactory``.

    Populated in the composition root; never imported by business logic.
    """

    @abstractmethod
    def register(self, factory: PluginFactory) -> None:
        """Register ``factory`` under its ``(kind, name)``."""

    @abstractmethod
    def get(self, kind: ProviderKind, name: str) -> object:
        """Return the built provider for ``(kind, name)``.

        Raises:
            ProviderNotFound: if no factory is registered for ``(kind, name)``.
        """


class ProviderResolver(ABC):
    """Selects the provider port for a given tenant/channel config."""

    @abstractmethod
    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        """Return the provider for ``kind``.

        Args:
            kind: The capability category to resolve.
            name: Provider name, or ``None`` to use the profile/tenant default.
        """
