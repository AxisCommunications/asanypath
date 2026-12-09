# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""S3 multipart upload behavior."""

import asyncio
from io import BytesIO
from unittest.mock import AsyncMock, patch

import pytest

from asanypath import TransferBudget
from tests.helpers import make_s3path


async def test_s3_completes_out_of_order_parts_in_source_order():
    path = make_s3path()
    finished = []
    last = asyncio.Event()

    async def upload(*, part_number, data, **kwargs):
        if part_number == 1:
            await last.wait()
        if part_number == 3:
            last.set()
        finished.append(part_number)
        return f"etag-{part_number}"

    complete = AsyncMock()
    abort = AsyncMock()
    with (
        TransferBudget(floor=3),
        patch("asanypath.s3.s3_create_multipart", AsyncMock(return_value="upload-id")),
        patch("asanypath.s3.s3_upload_part", upload),
        patch("asanypath.s3.s3_complete_multipart", complete),
        patch("asanypath.s3.s3_abort_multipart", abort),
    ):
        await asyncio.wait_for(path._multipart_upload(BytesIO(b"abcdef"), 2, size=6), 2)
    assert finished.index(3) < finished.index(1)
    assert complete.await_args.kwargs["parts"] == [(1, "etag-1"), (2, "etag-2"), (3, "etag-3")]
    abort.assert_not_awaited()


@pytest.mark.parametrize("failure", ["part", "complete", "cancel"])
async def test_s3_abort_happens_after_workers_settle(failure):
    path = make_s3path()
    active = 0
    started = asyncio.Event()
    complete = AsyncMock(side_effect=OSError("complete failed") if failure == "complete" else None)

    async def upload(*, part_number, **kwargs):
        nonlocal active
        active += 1
        if active == 2:
            started.set()
        try:
            if failure == "complete":
                return "etag"
            if failure == "part" and part_number == 1:
                await started.wait()
                raise OSError("part failed")
            await asyncio.Event().wait()
        finally:
            active -= 1

    async def abort(**kwargs):
        assert active == 0

    abort_mock = AsyncMock(side_effect=abort)
    with (
        TransferBudget(floor=2),
        patch("asanypath.s3.s3_create_multipart", AsyncMock(return_value="upload-id")),
        patch("asanypath.s3.s3_upload_part", upload),
        patch("asanypath.s3.s3_complete_multipart", complete),
        patch("asanypath.s3.s3_abort_multipart", abort_mock),
    ):
        task = asyncio.create_task(path._multipart_upload(BytesIO(b"abcdef"), 2, size=6))
        if failure == "cancel":
            await asyncio.wait_for(started.wait(), 2)
            task.cancel()
        with pytest.raises(asyncio.CancelledError if failure == "cancel" else OSError):
            await asyncio.wait_for(task, 2)
    abort_mock.assert_awaited_once()
    if failure != "complete":
        complete.assert_not_awaited()


async def test_s3_cancel_during_initiation_still_aborts():
    path = make_s3path()
    started = asyncio.Event()
    release = asyncio.Event()

    async def create(**kwargs):
        started.set()
        await release.wait()
        return "late-upload-id"

    abort = AsyncMock()
    upload = AsyncMock()
    with (
        patch("asanypath.s3.s3_create_multipart", create),
        patch("asanypath.s3.s3_upload_part", upload),
        patch("asanypath.s3.s3_abort_multipart", abort),
    ):
        task = asyncio.create_task(path._multipart_upload(BytesIO(b"abcdef"), 2, size=6))
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
    assert abort.await_args.kwargs["upload_id"] == "late-upload-id"
    upload.assert_not_awaited()


async def test_s3_abort_failure_is_logged_without_masking_original(caplog):
    path = make_s3path()
    with (
        patch("asanypath.s3.s3_create_multipart", AsyncMock(return_value="upload-id")),
        patch("asanypath.s3.s3_upload_part", AsyncMock(side_effect=OSError("part failed"))),
        patch("asanypath.s3.s3_abort_multipart", AsyncMock(side_effect=OSError("abort failed"))),
        pytest.raises(OSError, match="part failed"),
    ):
        await path._multipart_upload(BytesIO(b"abcdef"), 2, size=6)
    assert "Failed to abort S3 multipart upload" in caplog.text
