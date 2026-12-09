# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Azure block upload behavior."""

import asyncio
from io import BytesIO
from unittest.mock import AsyncMock, patch

import pytest

from asanypath import TransferBudget
from tests.helpers import make_azure_path


async def test_azure_concurrent_blocks_commit_in_source_order_and_use_unique_ids():
    path = make_azure_path()
    completed = []
    commits = []
    final = asyncio.Event()

    async def upload(*, block_id, data, **kwargs):
        if data == b"ab":
            await final.wait()
        if data == b"ef":
            final.set()
        completed.append(block_id)

    async def commit(*, block_ids, **kwargs):
        commits.append(block_ids)

    with (
        TransferBudget(floor=3),
        patch("asanypath.azure.az_put_block", upload),
        patch("asanypath.azure.az_put_block_list", commit),
    ):
        await asyncio.wait_for(path._block_upload(BytesIO(b"abcdef"), 2, size=6), 2)
        await asyncio.wait_for(path._block_upload(BytesIO(b"abcdef"), 2, size=6), 2)
    assert commits[0][0] != completed[0]
    assert not set(commits[0]) & set(commits[1])
    assert all(ids == sorted(ids) for ids in commits)
    assert len({len(block_id) for ids in commits for block_id in ids}) == 1


@pytest.mark.parametrize("cancel", [False, True])
async def test_azure_failure_never_commits_partial_blob(cancel):
    path = make_azure_path()
    started = asyncio.Event()
    active = 0

    async def upload(**kwargs):
        nonlocal active
        active += 1
        started.set()
        try:
            if not cancel:
                raise OSError("stage failed")
            await asyncio.Event().wait()
        finally:
            active -= 1

    commit = AsyncMock()
    with (
        patch("asanypath.azure.az_put_block", upload),
        patch("asanypath.azure.az_put_block_list", commit),
    ):
        task = asyncio.create_task(path._block_upload(BytesIO(b"abcdef"), 2, size=6))
        if cancel:
            await asyncio.wait_for(started.wait(), 2)
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel else OSError):
            await asyncio.wait_for(task, 2)
    assert active == 0
    commit.assert_not_awaited()
