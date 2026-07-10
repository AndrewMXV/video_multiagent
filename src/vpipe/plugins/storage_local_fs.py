"""Local filesystem StorageProvider adapter — the local-profile default.

Objects are stored as files at ``<root>/<bucket>/<key>``. ``key`` is an opaque,
possibly slash-delimited blob key (no business meaning). The declared
content-type is persisted in a sibling sidecar file so ``stat`` can return it.
"""
from __future__ import annotations

import hashlib
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path

from pydantic import BaseModel

from vpipe.core.errors import InvariantViolation
from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.storage import ObjectRef, ObjectStat, StorageProvider

_CT_SUFFIX = ".__ct__"
_CHUNK = 65536


class LocalFsConfig(BaseModel):
    """Configuration for :class:`LocalFsStorageProvider`."""

    root: str


class LocalFsStorageProvider(StorageProvider):
    """Store objects as files under a root directory."""

    def __init__(self, root: str) -> None:
        self._root = Path(root)
        self._log = get_logger("vpipe.plugins.storage_local_fs")

    def _path(self, ref: ObjectRef) -> Path:
        """Resolve ``ref`` to a filesystem path, refusing keys that escape the bucket."""
        base = (self._root / ref.bucket).resolve()
        target = (base / ref.key).resolve()
        if target != base and not str(target).startswith(str(base) + os.sep):
            raise InvariantViolation(f"object key escapes bucket root: {ref.key!r}")
        return target

    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        path = self._path(ref)
        path.parent.mkdir(parents=True, exist_ok=True)
        hasher = hashlib.md5()
        size = 0
        with path.open("wb") as fh:
            if isinstance(data, (bytes, bytearray)):
                buf = bytes(data)
                fh.write(buf)
                hasher.update(buf)
                size += len(buf)
            else:
                async for chunk in data:
                    fh.write(chunk)
                    hasher.update(chunk)
                    size += len(chunk)
        ct_path = path.with_name(path.name + _CT_SUFFIX)
        if content_type is not None:
            ct_path.write_text(content_type)
        elif ct_path.exists():
            ct_path.unlink()
        self._log.info("stored_object", bucket=ref.bucket, key=ref.key, size=size)
        return ObjectStat(size=size, etag=hasher.hexdigest(), content_type=content_type)

    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        path = self._path(ref)
        with path.open("rb") as fh:
            while True:
                chunk = fh.read(_CHUNK)
                if not chunk:
                    break
                yield chunk

    async def stat(self, ref: ObjectRef) -> ObjectStat:
        path = self._path(ref)
        hasher = hashlib.md5()
        size = 0
        with path.open("rb") as fh:
            while True:
                chunk = fh.read(_CHUNK)
                if not chunk:
                    break
                hasher.update(chunk)
                size += len(chunk)
        ct_path = path.with_name(path.name + _CT_SUFFIX)
        content_type = ct_path.read_text() if ct_path.exists() else None
        return ObjectStat(size=size, etag=hasher.hexdigest(), content_type=content_type)

    async def exists(self, ref: ObjectRef) -> bool:
        return self._path(ref).is_file()

    async def delete(self, ref: ObjectRef) -> None:
        path = self._path(ref)
        ct_path = path.with_name(path.name + _CT_SUFFIX)
        if path.exists():
            path.unlink()
        if ct_path.exists():
            ct_path.unlink()
        self._log.info("deleted_object", bucket=ref.bucket, key=ref.key)

    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        path = self._path(ref)
        expires_at = int(time.time()) + expires_s
        return f"file://{path}?expires={expires_at}"

    async def list_keys(self, bucket: str, *, prefix: str) -> list[str]:
        # S3-style STRING-prefix semantics: walk the bucket root and filter —
        # the prefix never touches a filesystem join, so it cannot traverse.
        base = (self._root / bucket).resolve()
        if not base.is_dir():
            return []
        keys = (
            p.relative_to(base).as_posix()
            for p in base.rglob("*")
            if p.is_file() and not p.name.endswith(_CT_SUFFIX)
        )
        return sorted(k for k in keys if k.startswith(prefix))


class LocalFsStorageFactory(PluginFactory):
    """Build a :class:`LocalFsStorageProvider` from :class:`LocalFsConfig`."""

    kind = ProviderKind.STORAGE
    name = "local_fs"
    config_model = LocalFsConfig

    def create(self, config: BaseModel) -> LocalFsStorageProvider:
        if isinstance(config, LocalFsConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = LocalFsConfig.model_validate(config)
        else:
            cfg = LocalFsConfig.model_validate(config.model_dump())
        return LocalFsStorageProvider(root=cfg.root)
