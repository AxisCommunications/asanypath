# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""GCS resumable upload behavior."""

import asyncio
from io import BytesIO
from unittest.mock import AsyncMock, patch

from asanypath import TransferBudget
from tests.helpers import make_gcs_path


async def test_gcs_resumable_session_remains_sequential():
    path = make_gcs_path()
    active = 0
    offsets = []

    async def upload(*, offset, **kwargs):
        nonlocal active
        active += 1
        try:
            assert active == 1
            await asyncio.sleep(0)
            offsets.append(offset)
        finally:
            active -= 1

    with (
        TransferBudget(floor=4),
        patch("asanypath.gcs.gcs_start_resumable", AsyncMock(return_value="session")),
        patch("asanypath.gcs.gcs_upload_chunk", upload),
    ):
        await path._resumable_upload(BytesIO(b"abcdef"), 6, 2)
    assert offsets == [0, 2, 4]
