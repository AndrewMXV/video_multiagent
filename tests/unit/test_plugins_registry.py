"""Unit tests for :class:`InMemoryPluginRegistry` (T17)."""
from __future__ import annotations

import pytest
from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation, ProviderNotFound
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.plugins.registry import InMemoryPluginRegistry


class _FakeConfig(BaseModel):
    """Minimal stand-in config; the factory under test never inspects it."""


class _FakeFactory(PluginFactory):
    kind = ProviderKind.STORAGE
    name = "fake"
    config_model = _FakeConfig

    def create(self, config: BaseModel) -> object:
        return ("created", config)


def test_get_unregistered_provider_raises_provider_not_found() -> None:
    registry = InMemoryPluginRegistry()
    with pytest.raises(ProviderNotFound):
        registry.get(ProviderKind.STORAGE, "does-not-exist")


def test_duplicate_register_raises_invariant_violation() -> None:
    registry = InMemoryPluginRegistry()
    registry.register(_FakeFactory())
    with pytest.raises(InvariantViolation):
        registry.register(_FakeFactory())
