"""Unit tests for the plugin and storage capability ports (T6).

These ports are pure seams: no infra imports, ABCs are not instantiable,
value objects are frozen + hashable.
"""
from __future__ import annotations

import inspect

import pytest


def test_object_ref_frozen_and_hashable() -> None:
    from vpipe.core.ports.storage import ObjectRef

    ref = ObjectRef(bucket="media", key="t/abc/movie.mp4")
    assert ref.bucket == "media"
    assert ref.key == "t/abc/movie.mp4"

    # frozen: attribute assignment must raise
    # frozen+slots: FrozenInstanceError (an AttributeError) or TypeError
    with pytest.raises((AttributeError, TypeError)):
        ref.bucket = "other"  # type: ignore[misc]

    # hashable + value equality (slots=True, frozen=True)
    assert hash(ref) == hash(ObjectRef(bucket="media", key="t/abc/movie.mp4"))
    assert ref == ObjectRef(bucket="media", key="t/abc/movie.mp4")
    assert ref != ObjectRef(bucket="media", key="other")
    assert {ref, ObjectRef(bucket="media", key="t/abc/movie.mp4")} == {ref}


def test_object_ref_has_slots() -> None:
    from vpipe.core.ports.storage import ObjectRef

    ref = ObjectRef(bucket="b", key="k")
    # slots=True -> no per-instance __dict__, cannot set undeclared attrs
    assert not hasattr(ref, "__dict__")
    # CPython's frozen+slots __setattr__ raises FrozenInstanceError
    # (an AttributeError subclass) for declared fields, but for an
    # *undeclared* attribute name it falls through to
    # `super(cls, self).__setattr__` and raises TypeError instead -- a known
    # CPython quirk in how slots=True rebuilds the class. Either way the
    # assignment is rejected and immutability holds.
    with pytest.raises((AttributeError, TypeError)):
        ref.extra = "nope"  # type: ignore[attr-defined]


def test_object_stat_frozen_and_optional_content_type() -> None:
    from vpipe.core.ports.storage import ObjectStat

    stat = ObjectStat(size=123, etag="deadbeef", content_type=None)
    assert stat.size == 123
    assert stat.etag == "deadbeef"
    assert stat.content_type is None

    with pytest.raises((AttributeError, TypeError)):
        stat.size = 999  # type: ignore[misc]

    assert stat == ObjectStat(size=123, etag="deadbeef", content_type=None)


def test_storage_provider_is_abstract() -> None:
    from vpipe.core.ports.storage import StorageProvider

    assert inspect.isabstract(StorageProvider)
    with pytest.raises(TypeError):
        StorageProvider()  # type: ignore[abstract]


def test_storage_provider_abstract_method_set() -> None:
    from vpipe.core.ports.storage import StorageProvider

    assert StorageProvider.__abstractmethods__ == frozenset(
        {"put", "get", "stat", "exists", "delete", "presign_get", "list_keys"}
    )


def test_provider_kind_values() -> None:
    from vpipe.core.ports.plugins import ProviderKind

    assert ProviderKind.STORAGE.value == "storage"
    assert ProviderKind.LLM.value == "llm"
    assert ProviderKind.STT.value == "stt"
    assert ProviderKind.VIDEO.value == "video"
    assert ProviderKind.PUBLISHING.value == "publishing"
    assert ProviderKind.MUSIC.value == "music"
    assert {k.value for k in ProviderKind} == {
        "storage", "llm", "stt", "video", "publishing", "music"
    }
    # StrEnum: member compares equal to its string value
    assert ProviderKind.STORAGE == "storage"


def test_plugin_factory_is_abstract() -> None:
    from vpipe.core.ports.plugins import PluginFactory

    assert inspect.isabstract(PluginFactory)
    with pytest.raises(TypeError):
        PluginFactory()  # type: ignore[abstract]
    assert "create" in PluginFactory.__abstractmethods__


def test_plugin_registry_is_abstract() -> None:
    from vpipe.core.ports.plugins import PluginRegistry

    assert inspect.isabstract(PluginRegistry)
    with pytest.raises(TypeError):
        PluginRegistry()  # type: ignore[abstract]
    assert PluginRegistry.__abstractmethods__ == frozenset({"register", "get"})


def test_provider_resolver_is_abstract() -> None:
    from vpipe.core.ports.plugins import ProviderResolver

    assert inspect.isabstract(ProviderResolver)
    with pytest.raises(TypeError):
        ProviderResolver()  # type: ignore[abstract]
    assert ProviderResolver.__abstractmethods__ == frozenset({"resolve"})


def test_concrete_plugin_factory_can_subclass() -> None:
    """A well-formed concrete factory declaring all ClassVars is instantiable."""
    from pydantic import BaseModel

    from vpipe.core.ports.plugins import PluginFactory, ProviderKind

    class _FakeConfig(BaseModel):
        root: str

    class _FakeFactory(PluginFactory):
        kind = ProviderKind.STORAGE
        name = "fake"
        config_model = _FakeConfig

        def create(self, config: BaseModel) -> object:
            return ("created", config)

    factory = _FakeFactory()
    assert factory.kind is ProviderKind.STORAGE
    assert factory.name == "fake"
    assert factory.config_model is _FakeConfig
    assert factory.create(_FakeConfig(root="/data")) == (
        "created", _FakeConfig(root="/data")
    )
