# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

import asyncio
import threading
from io import BytesIO
from unittest.mock import AsyncMock

import pytest

from asanypath import TransferBudget
from asanypath._transfer import iter_transfer_chunks, upload_parts


@pytest.mark.parametrize("floor, cap, concurrency", [(1, 8, 1), (3, 8, 3), (8, 2, 2)])
async def test_upload_overlap_and_buffer_backpressure(floor, cap, concurrency):
    data = bytes(range(40))
    file = BytesIO(data)
    full = asyncio.Event()
    release = asyncio.Event()
    active = 0
    peak = 0
    received = {}

    async def upload(number, chunk):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        received[number] = chunk
        if active == concurrency:
            full.set()
        try:
            await release.wait()
            return number
        finally:
            active -= 1

    with TransferBudget(floor=floor, ceiling=floor, per_file_cap=cap) as budget:
        task = asyncio.create_task(upload_parts(file, len(data), 4, upload))
        try:
            await asyncio.wait_for(full.wait(), 2)
            assert file.tell() == 4 * concurrency
            assert peak == concurrency
        finally:
            release.set()
        assert await asyncio.wait_for(task, 2) == list(range(1, 11))
        assert budget.active_files == 0
    assert b"".join(received[number] for number in sorted(received)) == data


async def test_upload_refills_without_waiting_for_slowest_part():
    first_started = asyncio.Event()
    later_finished = asyncio.Event()
    release = asyncio.Event()

    async def upload(number, chunk):
        if number == 1:
            first_started.set()
            await release.wait()
        elif number == 8:
            later_finished.set()
        return number

    with TransferBudget(floor=2, ceiling=2):
        task = asyncio.create_task(upload_parts(BytesIO(b"x" * 32), 32, 4, upload))
        try:
            await asyncio.wait_for(first_started.wait(), 2)
            await asyncio.wait_for(later_finished.wait(), 2)
            assert not task.done()
        finally:
            release.set()
        assert await asyncio.wait_for(task, 2) == list(range(1, 9))


async def test_many_uploads_share_global_buffer_ceiling():
    full = asyncio.Event()
    release = asyncio.Event()
    files = [BytesIO(b"x" * 40) for _ in range(6)]
    active = 0
    peak = 0

    async def upload(number, chunk):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 3:
            full.set()
        try:
            await release.wait()
        finally:
            active -= 1

    with TransferBudget(floor=3, ceiling=3) as budget:
        tasks = [asyncio.create_task(upload_parts(file, 40, 4, upload)) for file in files]
        try:
            await asyncio.wait_for(full.wait(), 2)
            assert sum(file.tell() for file in files) == 12
        finally:
            release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 2)
        assert budget.active_files == 0
    assert peak == 3
    assert active == 0


async def test_range_reads_and_uploads_share_capacity():
    from types import SimpleNamespace

    active = 0
    peak = 0
    full = asyncio.Event()
    release = asyncio.Event()

    async def request():
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 4:
            full.set()
        try:
            await release.wait()
        finally:
            active -= 1

    async def upload(number, chunk):
        await request()

    async def read(start, end):
        await request()
        return b"x" * (end - start + 1)

    source = SimpleNamespace(
        _supports_range_read=True,
        stat=AsyncMock(return_value=SimpleNamespace(st_size=40)),
        _range_read=read,
    )

    async def download():
        return b"".join([chunk async for chunk in iter_transfer_chunks(source, chunk_size=4)])

    with TransferBudget(floor=4, ceiling=4, min_range_size=4) as budget:
        tasks = [
            asyncio.create_task(download()),
            asyncio.create_task(upload_parts(BytesIO(b"x" * 40), 40, 4, upload)),
        ]
        try:
            await asyncio.wait_for(full.wait(), 2)
            assert peak == 4
        finally:
            release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 2)
        assert budget.active_files == 0
    assert peak == 4


@pytest.mark.parametrize("failure", ["error", "cancel"])
async def test_upload_failure_settles_workers_and_releases_slots(failure):
    started = asyncio.Event()
    active = 0

    async def upload(number, chunk):
        nonlocal active
        active += 1
        if active == 2:
            started.set()
        try:
            if number == 1 and failure == "error":
                await started.wait()
                raise OSError("part failed")
            await asyncio.Event().wait()
        finally:
            active -= 1

    with TransferBudget(floor=2, ceiling=2) as budget:
        task = asyncio.create_task(upload_parts(BytesIO(b"x" * 40), 40, 4, upload))
        await asyncio.wait_for(started.wait(), 2)
        if failure == "cancel":
            task.cancel()
        with pytest.raises(asyncio.CancelledError if failure == "cancel" else OSError):
            await asyncio.wait_for(task, 2)
        assert active == 0
        assert budget.active_files == 0
        assert await upload_parts(BytesIO(b"ok"), 2, 4, AsyncMock(return_value="ok")) == ["ok"]


async def test_cancel_during_disk_read_joins_thread_before_returning():
    started = threading.Event()
    release = threading.Event()
    read_finished = threading.Event()

    class SlowFile(BytesIO):
        def read(self, size=-1):
            started.set()
            assert release.wait(5)
            data = super().read(size)
            read_finished.set()
            return data

    file = SlowFile(b"data")
    upload = AsyncMock()
    task = asyncio.create_task(upload_parts(file, 4, 4, upload))
    try:
        assert await asyncio.to_thread(started.wait, 2)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert read_finished.is_set()
    upload.assert_not_awaited()
    file.close()


async def test_upload_read_error_and_invalid_part_size():
    class BrokenFile(BytesIO):
        def read(self, size=-1):
            raise OSError("disk read failed")

    upload = AsyncMock()
    with pytest.raises(OSError, match="disk read failed"):
        await upload_parts(BrokenFile(), 4, 4, upload)
    with pytest.raises(ValueError, match="positive"):
        await upload_parts(BytesIO(), 0, 0, upload)
    upload.assert_not_awaited()
