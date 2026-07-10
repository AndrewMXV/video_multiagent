"""Storage capability port (T6).

The StorageProvider port is deliberately shaped against the *hardest* real
adapter (MinIO: streaming put/get + presigned URLs), not the local-FS stub,
so that no breaking port change is forced when the realistic adapter lands.

``ObjectRef.key`` is an OPAQUE, tenant-scoped blob key carrying no business
meaning; tenant scoping (the ``t/{tenant_id}/`` prefix) is applied by the
ProviderResolver, not here. This module imports NOTHING from infrastructure.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ObjectRef:
    """Immutable, hashable reference to a stored object.

    Attributes:
        bucket: The storage bucket / namespace.
        key: Opaque, tenant-scoped blob key. NOT a business path.
    """

    bucket: str
    key: str


@dataclass(frozen=True, slots=True)
class ObjectStat:
    """Metadata about a stored object.

    Attributes:
        size: Object size in bytes.
        etag: Provider-supplied entity tag / content hash.
        content_type: MIME type if known, else None.
    """

    size: int
    etag: str
    content_type: str | None


class StorageProvider(ABC):
    """Port for durable object storage.

    Adapters: LocalFsStorageProvider (local, T17), MinioStorageProvider
    (docker, T23). Business logic depends only on this ABC.
    """

    @abstractmethod
    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        """Store ``data`` at ``ref``; return the resulting object metadata."""

    @abstractmethod
    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        """Stream the bytes stored at ``ref``."""

    @abstractmethod
    async def stat(self, ref: ObjectRef) -> ObjectStat:
        """Return metadata for the object at ``ref``."""

    @abstractmethod
    async def exists(self, ref: ObjectRef) -> bool:
        """Return True if an object exists at ``ref``."""

    @abstractmethod
    async def delete(self, ref: ObjectRef) -> None:
        """Delete the object at ``ref`` (idempotent: no error if absent)."""

    @abstractmethod
    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        """Return a time-limited pre-signed URL granting GET access to ``ref``."""

    @abstractmethod
    async def list_keys(self, bucket: str, *, prefix: str) -> list[str]:
        """Return the sorted object keys under ``prefix`` in ``bucket``.

        Asset discovery (e.g. ``assets/music/``). Keys come back FULL — the
        same shape ``get``/``exists`` accept — sorted for determinism; an
        empty list is a normal outcome, not an error.
        """
