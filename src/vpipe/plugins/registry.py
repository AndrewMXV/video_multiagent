"""Concrete PluginRegistry + tenant-scoping ProviderResolver.

Named only by the composition ring (`composition/`). The registry maps
``(kind, name) -> PluginFactory``; the resolver instantiates a provider from the
tenant/config it was built with and wraps STORAGE providers so every ObjectRef
key is confined to the tenant's ``t/<tenant_id>/`` key-space. VIDEO/STT
providers operate on LOCAL paths (not tenant-scoped ObjectRefs), so they are
resolved from the same registry defaults but returned unwrapped.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import PurePosixPath

from pydantic import BaseModel

from vpipe.core.errors import CrossTenantAccess, InvariantViolation, ProviderNotFound
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import (
    PluginFactory,
    PluginRegistry,
    ProviderKind,
    ProviderResolver,
)
from vpipe.core.ports.storage import ObjectRef, ObjectStat, StorageProvider
from vpipe.core.tenancy import TenantContext

_log = get_logger("vpipe.plugins.registry")


class InMemoryPluginRegistry(PluginRegistry):
    """Hold registered plugin factories keyed by ``(kind, name)``."""

    def __init__(self) -> None:
        self._factories: dict[tuple[ProviderKind, str], PluginFactory] = {}

    def register(self, factory: PluginFactory) -> None:
        key = (factory.kind, factory.name)
        if key in self._factories:
            raise InvariantViolation(
                f"duplicate plugin factory: {factory.kind.value}/{factory.name}"
            )
        self._factories[key] = factory
        _log.info("plugin_registered", kind=factory.kind.value, name=factory.name)

    def get(self, kind: ProviderKind, name: str) -> PluginFactory:
        try:
            return self._factories[(kind, name)]
        except KeyError:
            raise ProviderNotFound(
                f"no plugin factory for {kind.value}/{name}"
            ) from None


class TenantScopedStorage(StorageProvider):
    """Decorator that prefixes every ObjectRef key with ``t/<tenant_id>/``.

    A ref already carrying THIS tenant's prefix passes through unchanged
    (idempotent); a ref carrying another tenant's prefix is re-scoped under this
    tenant, so it can never resolve to the other tenant's object.
    """

    def __init__(self, inner: StorageProvider, tenant: TenantContext) -> None:
        self._inner = inner
        self._prefix = f"t/{tenant.tenant_id}/"

    def _scope(self, ref: ObjectRef) -> ObjectRef:
        # Validate the RAW key unconditionally, before any prefix fast-path.
        # A key that happens to start with this tenant's own prefix (e.g.
        # ``t/<this_tenant>/../<other_tenant>/secret.bin``) must not be
        # allowed to skip validation — it still normalizes to another
        # tenant's subtree and the inner provider's bucket guard alone
        # would let it through.
        if (
            PurePosixPath(ref.key).is_absolute()
            or ".." in PurePosixPath(ref.key).parts
            or "\\" in ref.key
            or "\x00" in ref.key
        ):
            raise CrossTenantAccess(
                f"object key {ref.key!r} contains a path-traversal segment, "
                "backslash, or NUL byte and cannot be scoped to a tenant"
            )

        scoped = ref.key if ref.key.startswith(self._prefix) else self._prefix + ref.key

        # Belt-and-suspenders: confirm the normalized scoped key still lives
        # under this tenant's own subtree before handing it to the inner
        # provider — a defense-in-depth check against any traversal trick
        # that might slip past the checks above.
        normalized = PurePosixPath(scoped)
        prefix_parts = PurePosixPath(self._prefix.rstrip("/")).parts
        if (
            normalized.is_absolute()
            or ".." in normalized.parts
            or normalized.parts[: len(prefix_parts)] != prefix_parts
        ):
            raise CrossTenantAccess(
                f"object key {ref.key!r} escapes tenant scope {self._prefix!r}"
            )
        return ObjectRef(bucket=ref.bucket, key=scoped)

    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        return await self._inner.put(self._scope(ref), data, content_type=content_type)

    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        async for chunk in self._inner.get(self._scope(ref)):
            yield chunk

    async def stat(self, ref: ObjectRef) -> ObjectStat:
        return await self._inner.stat(self._scope(ref))

    async def exists(self, ref: ObjectRef) -> bool:
        return await self._inner.exists(self._scope(ref))

    async def delete(self, ref: ObjectRef) -> None:
        await self._inner.delete(self._scope(ref))

    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        return await self._inner.presign_get(self._scope(ref), expires_s=expires_s)

    async def list_keys(self, bucket: str, *, prefix: str) -> list[str]:
        # A prefix goes through the same validation/scoping as a key, and the
        # tenant prefix is STRIPPED from results so callers stay scope-agnostic
        # (returned keys feed straight back into get()/exists()).
        scoped = (
            self._scope(ObjectRef(bucket=bucket, key=prefix)).key
            if prefix
            else self._prefix
        )
        keys = await self._inner.list_keys(bucket, prefix=scoped)
        return [k.removeprefix(self._prefix) for k in keys]


class ConfiguredResolver(ProviderResolver):
    """Resolve provider ports from a registry using per-kind config defaults.

    ``defaults`` maps a :class:`ProviderKind` to ``(factory_name, config)``.
    ``resolve(kind, name=None)`` uses the default factory name when ``name`` is
    ``None``. Created providers are cached per ``(kind, name)``. STORAGE
    providers are returned wrapped in :class:`TenantScopedStorage`; every other
    kind (e.g. VIDEO/STT, which take local paths) is returned unwrapped.
    """

    def __init__(
        self,
        registry: PluginRegistry,
        tenant: TenantContext,
        defaults: dict[ProviderKind, tuple[str, BaseModel]],
    ) -> None:
        self._registry = registry
        self._tenant = tenant
        self._defaults = defaults
        self._cache: dict[tuple[ProviderKind, str], object] = {}

    def resolve(self, kind: ProviderKind, name: str | None = None) -> object:
        if kind not in self._defaults:
            raise ProviderNotFound(f"no default provider configured for kind {kind.value}")
        default_name, config = self._defaults[kind]
        resolved_name = name or default_name
        cache_key = (kind, resolved_name)
        provider = self._cache.get(cache_key)
        if provider is None:
            factory = self._registry.get(kind, resolved_name)
            provider = factory.create(config)  # type: ignore[attr-defined]
            self._cache[cache_key] = provider
        if kind is ProviderKind.STORAGE:
            return TenantScopedStorage(provider, self._tenant)  # type: ignore[arg-type]
        return provider
