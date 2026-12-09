# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Rename and replace contracts for local paths and object stores."""

import hashlib

import pytest

from asanypath import AsyncPath
from asanypath.azure import AzurePath
from asanypath.gcs import GCSPath
from asanypath.s3 import S3Path


@pytest.fixture(params=["local", "s3", "gcs", "azure"])
def paths(request, tmp_path, monkeypatch):
    backend = request.param
    if backend == "local":
        return AsyncPath(tmp_path / "source"), AsyncPath(tmp_path / "destination"), None

    if backend == "s3":
        src = S3Path(
            "s3://bucket/source",
            endpoint_url="https://s3.example.test",
            aws_region="us-east-1",
            aws_access_key_id="test-key",
            aws_secret_access_key="test-secret",
        )
    elif backend == "gcs":
        src = GCSPath(
            "gs://bucket/source", endpoint_url="https://gcs.example.test", access_token="test"
        )
    else:
        src = AzurePath(
            "az://container/source",
            endpoint_url="https://azure.example.test",
            account_name="test",
            account_key="test",
        )

    objects = {}
    copies = []

    class Batcher:
        async def exists(self, *, item, **kwargs):
            return item in objects

        async def delete(self, *, item, **kwargs):
            del objects[item]

    async def write(path, data):
        objects[path._item_path] = data
        return len(data)

    async def read(path):
        return objects[path._item_path]

    async def checksums(path):
        return {"sha256": hashlib.sha256(objects[path._item_path]).hexdigest()}

    async def copy(*, pairs, **kwargs):
        for source, destination in pairs:
            copies.append((source, destination))
            objects[destination] = objects[source]

    cls = type(src)
    monkeypatch.setattr(cls, "_get_batcher", lambda self: Batcher())
    monkeypatch.setattr(cls, "_copy_batch_fn", staticmethod(copy))
    monkeypatch.setattr(cls, "write_bytes", write)
    monkeypatch.setattr(cls, "read_bytes", read)
    monkeypatch.setattr(cls, "checksums", checksums)
    return src, src.with_name("destination"), copies


@pytest.mark.parametrize("operation", ["rename", "replace"])
async def test_move_to_missing_destination(paths, operation):
    src, dst, copies = paths
    await src.write_bytes(b"source")

    result = await getattr(src, operation)(str(dst))

    assert str(result) == str(dst)
    assert await dst.read_bytes() == b"source"
    assert not await src.is_file()
    if copies is not None:
        assert copies == [("source", "destination")]


async def test_rename_rejects_different_destination_without_force(paths):
    src, dst, copies = paths
    await src.write_bytes(b"source")
    await dst.write_bytes(b"destination")

    with pytest.raises(FileExistsError):
        await src.rename(str(dst))

    assert await src.read_bytes() == b"source"
    assert await dst.read_bytes() == b"destination"
    if copies is not None:
        assert not copies


@pytest.mark.parametrize("operation", ["rename", "replace"])
async def test_overwrite_destination(paths, operation):
    src, dst, copies = paths
    await src.write_bytes(b"source")
    await dst.write_bytes(b"destination")

    if operation == "rename":
        result = await src.rename(str(dst), force=True)
    else:
        result = await src.replace(str(dst))

    assert str(result) == str(dst)
    assert await dst.read_bytes() == b"source"
    assert not await src.is_file()
    if copies is not None:
        assert copies == [("source", "destination")]


async def test_rename_identical_destination_removes_source_without_copy(paths):
    src, dst, copies = paths
    await src.write_bytes(b"same")
    await dst.write_bytes(b"same")

    result = await src.rename(str(dst))

    assert str(result) == str(dst)
    assert await dst.read_bytes() == b"same"
    assert not await src.is_file()
    if copies is not None:
        assert not copies


async def test_rename_same_path_does_not_remove_source(paths):
    src, _, copies = paths
    await src.write_bytes(b"source")

    result = await src.rename(str(src))

    assert str(result) == str(src)
    assert await src.read_bytes() == b"source"
    if copies is not None:
        assert not copies
