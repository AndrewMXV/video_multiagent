"""LocalFsStorageProvider satisfies the shared storage contract."""
from __future__ import annotations

import pytest

from tests.integration._storage_contract import storage_contract_tests
from vpipe.core.errors import CrossTenantAccess
from vpipe.core.ids import new_tenant_id
from vpipe.core.ports.plugins import ProviderKind
from vpipe.core.ports.storage import ObjectRef
from vpipe.core.tenancy import TenantContext
from vpipe.plugins.registry import ConfiguredResolver, InMemoryPluginRegistry
from vpipe.plugins.storage_local_fs import (
    LocalFsConfig,
    LocalFsStorageFactory,
    LocalFsStorageProvider,
)


async def test_local_fs_satisfies_storage_contract(tmp_path):
    def make_provider() -> LocalFsStorageProvider:
        return LocalFsStorageProvider(root=str(tmp_path))

    await storage_contract_tests(make_provider)


def _resolver(registry, tenant, tmp_path) -> ConfiguredResolver:
    defaults = {ProviderKind.STORAGE: ("local_fs", LocalFsConfig(root=str(tmp_path)))}
    return ConfiguredResolver(registry, tenant, defaults)


async def test_resolver_prefixes_storage_keys_by_tenant(tmp_path):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    tenant = TenantContext(tenant_id=new_tenant_id())

    storage = _resolver(registry, tenant, tmp_path).resolve(ProviderKind.STORAGE)
    await storage.put(ObjectRef(bucket="media", key="clip.bin"), b"payload")

    # bucket preserved; key transparently prefixed with t/<tenant_id>/
    stored = tmp_path / "media" / "t" / str(tenant.tenant_id) / "clip.bin"
    assert stored.is_file()
    assert stored.read_bytes() == b"payload"

    # round-trips through the same scoped provider using the un-prefixed key
    got = b"".join([c async for c in storage.get(ObjectRef(bucket="media", key="clip.bin"))])
    assert got == b"payload"


async def test_scoped_list_keys_strips_the_tenant_prefix(tmp_path):
    """list_keys is scope-transparent: results feed straight back into get(),
    another tenant's assets never leak in, and the local-fs ``.__ct__``
    content-type sidecars are excluded."""
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    tenant_a = TenantContext(tenant_id=new_tenant_id())
    tenant_b = TenantContext(tenant_id=new_tenant_id())
    storage_a = _resolver(registry, tenant_a, tmp_path).resolve(ProviderKind.STORAGE)
    storage_b = _resolver(registry, tenant_b, tmp_path).resolve(ProviderKind.STORAGE)

    await storage_a.put(
        ObjectRef(bucket="media", key="assets/music/b.mp3"), b"x", content_type="audio/mpeg"
    )
    await storage_a.put(ObjectRef(bucket="media", key="assets/music/a.mp3"), b"x")
    await storage_a.put(ObjectRef(bucket="media", key="assets/logo.png"), b"x")
    await storage_b.put(ObjectRef(bucket="media", key="assets/music/other.mp3"), b"x")

    listed = await storage_a.list_keys("media", prefix="assets/music/")
    assert listed == ["assets/music/a.mp3", "assets/music/b.mp3"]  # no sidecar, no tenant B
    # returned keys are directly consumable by the same scoped provider
    got = b"".join([c async for c in storage_a.get(ObjectRef(bucket="media", key=listed[0]))])
    assert got == b"x"


async def test_resolver_isolates_tenants(tmp_path):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    a = TenantContext(tenant_id=new_tenant_id())
    b = TenantContext(tenant_id=new_tenant_id())

    storage_a = _resolver(registry, a, tmp_path).resolve(ProviderKind.STORAGE)
    storage_b = _resolver(registry, b, tmp_path).resolve(ProviderKind.STORAGE)

    ref = ObjectRef(bucket="media", key="secret.bin")
    await storage_a.put(ref, b"top secret")

    assert await storage_a.exists(ref) is True
    # tenant B cannot see tenant A's object via the same logical key
    assert await storage_b.exists(ref) is False
    # nor by spelling tenant A's raw prefix — it gets re-scoped under B
    raw = ObjectRef(bucket="media", key=f"t/{a.tenant_id}/secret.bin")
    assert await storage_b.exists(raw) is False


async def test_resolver_blocks_path_traversal_across_tenants(tmp_path):
    """CRITICAL: a ``..`` segment must never let one tenant reach another's
    objects, even though the traversal still normalizes to a path inside the
    shared bucket root (so the LocalFs bucket guard alone would allow it)."""
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    a = TenantContext(tenant_id=new_tenant_id())
    b = TenantContext(tenant_id=new_tenant_id())

    storage_a = _resolver(registry, a, tmp_path).resolve(ProviderKind.STORAGE)
    storage_b = _resolver(registry, b, tmp_path).resolve(ProviderKind.STORAGE)

    # Tenant B stores a secret under its own scoped resolver.
    await storage_b.put(ObjectRef(bucket="media", key="secret.bin"), b"b's secret")
    assert await storage_b.exists(ObjectRef(bucket="media", key="secret.bin")) is True

    # Tenant A attempts to reach it by escaping its own subtree with `..`.
    # This normalizes to `t/{b.tenant_id}/secret.bin` -- still inside the
    # `media` bucket root -- so it must be rejected explicitly, not merely
    # rely on the bucket-containment check.
    traversal_ref = ObjectRef(bucket="media", key=f"../{b.tenant_id}/secret.bin")

    with pytest.raises(CrossTenantAccess):
        await storage_a.exists(traversal_ref)

    with pytest.raises(CrossTenantAccess):
        async for _ in storage_a.get(traversal_ref):
            pass


@pytest.mark.parametrize(
    "bad_key",
    [
        "..",
        "../evil",
        "foo/../../evil",
        "/etc/passwd",
    ],
)
async def test_resolver_rejects_traversal_and_absolute_keys(tmp_path, bad_key):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    tenant = TenantContext(tenant_id=new_tenant_id())
    storage = _resolver(registry, tenant, tmp_path).resolve(ProviderKind.STORAGE)

    with pytest.raises(CrossTenantAccess):
        await storage.exists(ObjectRef(bucket="media", key=bad_key))


async def test_resolver_blocks_own_prefix_traversal(tmp_path):
    """RESIDUAL bug: a key that starts with the CALLER's own prefix used to
    skip validation entirely (the early ``startswith(self._prefix)``
    passthrough ran before the ``..``/absolute checks). A key like
    ``t/<a>/../<b>/secret.bin`` starts with tenant A's own prefix, so it
    passed through unvalidated and the LocalFs provider resolved it to
    tenant B's object (still inside the shared bucket root, so the bucket
    guard alone would allow it). Validation must run unconditionally on the
    raw key before any prefix fast-path."""
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    a = TenantContext(tenant_id=new_tenant_id())
    b = TenantContext(tenant_id=new_tenant_id())

    storage_a = _resolver(registry, a, tmp_path).resolve(ProviderKind.STORAGE)
    storage_b = _resolver(registry, b, tmp_path).resolve(ProviderKind.STORAGE)

    # Tenant B stores a secret under its own scoped resolver.
    await storage_b.put(ObjectRef(bucket="media", key="secret.bin"), b"b's secret")
    assert await storage_b.exists(ObjectRef(bucket="media", key="secret.bin")) is True

    # Tenant A's key starts with A's OWN prefix, so the old fast-path
    # returned it unvalidated; the embedded `..` then walks over to B's
    # subtree.
    bypass_ref = ObjectRef(bucket="media", key=f"t/{a.tenant_id}/../{b.tenant_id}/secret.bin")

    with pytest.raises(CrossTenantAccess):
        await storage_a.exists(bypass_ref)

    with pytest.raises(CrossTenantAccess):
        async for _ in storage_a.get(bypass_ref):
            pass


async def test_resolver_rejects_backslash_key(tmp_path):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    tenant = TenantContext(tenant_id=new_tenant_id())
    storage = _resolver(registry, tenant, tmp_path).resolve(ProviderKind.STORAGE)

    with pytest.raises(CrossTenantAccess):
        await storage.exists(ObjectRef(bucket="media", key="foo\\..\\evil"))


async def test_resolver_rejects_nul_key(tmp_path):
    registry = InMemoryPluginRegistry()
    registry.register(LocalFsStorageFactory())
    tenant = TenantContext(tenant_id=new_tenant_id())
    storage = _resolver(registry, tenant, tmp_path).resolve(ProviderKind.STORAGE)

    with pytest.raises(CrossTenantAccess):
        await storage.exists(ObjectRef(bucket="media", key="foo\x00evil"))
