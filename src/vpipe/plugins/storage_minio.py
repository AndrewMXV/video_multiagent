"""MinIO / S3-compatible StorageProvider adapter.

The ``minio`` client is synchronous, so every blocking call is offloaded with
``asyncio.to_thread`` to keep the port's async contract. ``put``/``get`` stream so
large media never fully materialises in memory beyond a single chunk on read.
"""
from __future__ import annotations

import asyncio
import io
from collections.abc import AsyncIterator
from datetime import timedelta

from minio import Minio
from minio.error import S3Error
from pydantic import BaseModel

from vpipe.core.observability import get_logger
from vpipe.core.ports.plugins import PluginFactory, ProviderKind
from vpipe.core.ports.storage import ObjectRef, ObjectStat, StorageProvider

_logger = get_logger(__name__)
_CHUNK = 32 * 1024


class MinioConfig(BaseModel):
    """Connection config for a MinIO / S3 endpoint."""

    endpoint: str
    access_key: str
    secret_key: str
    secure: bool = False
    region: str | None = None


async def _collect(data: AsyncIterator[bytes] | bytes) -> bytes:
    """Materialise a bytes payload from either raw bytes or an async byte stream."""
    if isinstance(data, (bytes, bytearray)):
        return bytes(data)
    buf = bytearray()
    async for chunk in data:
        buf.extend(chunk)
    return bytes(buf)


class MinioStorageProvider(StorageProvider):
    """StorageProvider over a MinIO/S3 bucket. Buckets are created on demand."""

    def __init__(self, config: MinioConfig) -> None:
        self._config = config
        self._client = Minio(
            config.endpoint,
            access_key=config.access_key,
            secret_key=config.secret_key,
            secure=config.secure,
            region=config.region,
        )

    async def _ensure_bucket(self, bucket: str) -> None:
        exists = await asyncio.to_thread(self._client.bucket_exists, bucket)
        if not exists:
            await asyncio.to_thread(self._client.make_bucket, bucket)

    async def put(
        self,
        ref: ObjectRef,
        data: AsyncIterator[bytes] | bytes,
        *,
        content_type: str | None = None,
    ) -> ObjectStat:
        await self._ensure_bucket(ref.bucket)
        payload = await _collect(data)
        ctype = content_type or "application/octet-stream"
        result = await asyncio.to_thread(
            self._client.put_object,
            ref.bucket,
            ref.key,
            io.BytesIO(payload),
            len(payload),
            ctype,
        )
        _logger.info("storage.put", bucket=ref.bucket, key=ref.key, size=len(payload))
        return ObjectStat(size=len(payload), etag=result.etag, content_type=ctype)

    async def get(self, ref: ObjectRef) -> AsyncIterator[bytes]:
        response = await asyncio.to_thread(self._client.get_object, ref.bucket, ref.key)
        try:
            stream = response.stream(_CHUNK)
            while True:
                chunk = await asyncio.to_thread(next, stream, None)
                if chunk is None:
                    break
                yield chunk
        finally:
            await asyncio.to_thread(response.close)
            await asyncio.to_thread(response.release_conn)

    async def stat(self, ref: ObjectRef) -> ObjectStat:
        st = await asyncio.to_thread(self._client.stat_object, ref.bucket, ref.key)
        return ObjectStat(size=st.size, etag=st.etag, content_type=st.content_type)

    async def exists(self, ref: ObjectRef) -> bool:
        try:
            await asyncio.to_thread(self._client.stat_object, ref.bucket, ref.key)
            return True
        except S3Error as exc:
            if exc.code in ("NoSuchKey", "NoSuchObject", "NoSuchBucket"):
                return False
            raise

    async def delete(self, ref: ObjectRef) -> None:
        await asyncio.to_thread(self._client.remove_object, ref.bucket, ref.key)

    async def presign_get(self, ref: ObjectRef, *, expires_s: int = 3600) -> str:
        return await asyncio.to_thread(
            self._client.presigned_get_object,
            ref.bucket,
            ref.key,
            expires=timedelta(seconds=expires_s),
        )

    async def list_keys(self, bucket: str, *, prefix: str) -> list[str]:
        def _list() -> list[str]:
            objects = self._client.list_objects(bucket, prefix=prefix, recursive=True)
            return sorted(obj.object_name for obj in objects)

        return await asyncio.to_thread(_list)


class MinioStorageFactory(PluginFactory):
    """Factory registering the MinIO storage provider under (STORAGE, "minio")."""

    kind = ProviderKind.STORAGE
    name = "minio"
    config_model = MinioConfig

    def create(self, config: BaseModel) -> object:
        if isinstance(config, MinioConfig):
            cfg = config
        elif isinstance(config, dict):
            cfg = MinioConfig.model_validate(config)
        else:
            cfg = MinioConfig.model_validate(config.model_dump())
        return MinioStorageProvider(cfg)
