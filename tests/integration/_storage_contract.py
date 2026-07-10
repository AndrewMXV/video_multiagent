"""Reusable StorageProvider contract suite (runs against local_fs and, later, minio)."""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable

from vpipe.core.ports.storage import ObjectRef, StorageProvider


async def storage_contract_tests(make_provider: Callable[[], StorageProvider]) -> None:
    """Exercise the full StorageProvider port: put/get/stat/exists/delete/presign,
    including a streaming (AsyncIterator[bytes]) put."""
    provider = make_provider()

    # --- put(bytes) returns a populated ObjectStat ---
    ref = ObjectRef(bucket="media", key="movies/abc/clip.bin")
    stat = await provider.put(ref, b"hello world", content_type="application/octet-stream")
    assert stat.size == 11
    assert stat.content_type == "application/octet-stream"
    assert stat.etag  # non-empty content hash

    # --- exists after put ---
    assert await provider.exists(ref) is True

    # --- get round-trips the exact bytes (streamed) ---
    chunks = [chunk async for chunk in provider.get(ref)]
    assert b"".join(chunks) == b"hello world"

    # --- stat matches put ---
    got = await provider.stat(ref)
    assert got.size == 11
    assert got.etag == stat.etag
    assert got.content_type == "application/octet-stream"

    # --- streaming put via an async generator ---
    async def _gen() -> AsyncIterator[bytes]:
        yield b"aaa"
        yield b"bbb"
        yield b"ccc"

    sref = ObjectRef(bucket="media", key="stream/object")
    sstat = await provider.put(sref, _gen())
    assert sstat.size == 9
    streamed = b"".join([c async for c in provider.get(sref)])
    assert streamed == b"aaabbbccc"

    # --- presign returns a non-empty URL string ---
    url = await provider.presign_get(ref, expires_s=60)
    assert isinstance(url, str) and url

    # --- list_keys: string-prefix semantics, sorted, full keys ---
    await provider.put(ObjectRef(bucket="media", key="assets/music/b.mp3"), b"x")
    await provider.put(ObjectRef(bucket="media", key="assets/music/a.mp3"), b"x")
    await provider.put(ObjectRef(bucket="media", key="assets/logo.png"), b"x")
    listed = await provider.list_keys("media", prefix="assets/music/")
    assert listed == ["assets/music/a.mp3", "assets/music/b.mp3"]
    assert await provider.list_keys("media", prefix="assets/nothing/") == []
    assert await provider.list_keys("empty-bucket", prefix="") == []

    # --- delete removes the object ---
    await provider.delete(ref)
    assert await provider.exists(ref) is False
