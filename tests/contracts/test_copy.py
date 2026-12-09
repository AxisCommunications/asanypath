# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Cross-backend copy behavior."""

from unittest.mock import AsyncMock

import pytest

from asanypath import TransferBudget
from asanypath.common import DirEntry
from asanypath.options import BackendOptions
from asanypath.s3 import S3Path
from tests.helpers import make_azure_path, make_s3path


@pytest.mark.parametrize("recursive", [False, True])
async def test_cross_backend_copy_uses_spooled_upload(recursive, monkeypatch):
    source = make_s3path()
    destination = make_azure_path()
    options = BackendOptions(headers={"Content-Type": "application/octet-stream"})
    received = []

    async def upload(self, fileobj, size, **kwargs):
        assert fileobj._rolled
        assert size == 12
        assert kwargs == {"chunk_size": 4, "backend_options": options}
        received.append(fileobj.read())

    monkeypatch.setattr("asanypath.cloud.SPOOL_MAX_SIZE", 4)
    monkeypatch.setattr(S3Path, "is_dir", AsyncMock(return_value=False))
    monkeypatch.setattr(
        S3Path,
        "_fetch_listing",
        AsyncMock(side_effect=AssertionError("Unexpected listing request")),
    )
    monkeypatch.setattr(source, "iter_bytes", lambda _: chunks())
    monkeypatch.setattr(type(destination), "is_file", AsyncMock(return_value=False))
    monkeypatch.setattr(type(destination), "_upload_buffer", upload)
    monkeypatch.setattr(type(destination), "write_bytes", AsyncMock(side_effect=AssertionError))

    async def chunks():
        for chunk in (b"abcd", b"efgh", b"ijkl"):
            yield chunk

    if recursive:
        child = source / "child"
        monkeypatch.setattr(child, "iter_bytes", lambda _: chunks())

        async def children():
            yield DirEntry(child, is_dir=False)

        monkeypatch.setattr(source, "is_dir", AsyncMock(return_value=True))
        monkeypatch.setattr(source, "scandir", children)
    with TransferBudget(min_range_size=8):
        await source.copy(
            destination, recursive=recursive, chunk_size=4, destination_backend_options=options
        )
    assert received == [b"abcdefghijkl"]
