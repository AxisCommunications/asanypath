# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

import asyncio
import os
from os.path import expanduser
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import msgspec
import pytest

from asanypath.artifactory import ArtifactoryPath
from asanypath.azure import AzurePath
from asanypath.cloud import CloudPathMixin, _CloudFile, _CloudRawIO
from asanypath.common import DirEntry
from asanypath.gcs import GCSPath
from asanypath.options import AccessPolicyPatch, BackendOptions
from asanypath.s3 import S3Path


@pytest.mark.parametrize(
    "size, files, expected_peak", [(4, 1, 1), (32, 1, 4), (32, 2, 2), (32, 4, 1)]
)
async def test_transfer_ranges_size_and_file_budget(size, files, expected_peak):
    from asanypath._transfer import TransferBudget, iter_transfer_chunks

    data = bytes(range(size))
    active = 0
    peak = 0

    async def read_range(start, end):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        active -= 1
        return data[start : end + 1]

    src = SimpleNamespace(
        _supports_range_read=True,
        stat=AsyncMock(return_value=SimpleNamespace(st_size=size)),
        _range_read=read_range,
        read_bytes=AsyncMock(return_value=data),
    )
    budget = TransferBudget(floor=4, ceiling=8, min_range_size=8)
    budget.active_files = files - 1
    with budget:
        chunks = [
            chunk async for chunk in iter_transfer_chunks(src, chunk_size=8 if size >= 16 else None)
        ]

    assert b"".join(chunks) == data
    assert peak == expected_peak if size >= 16 else peak == 0
    if size < 16:
        src.read_bytes.assert_awaited_once()
    assert budget.active_files == files - 1


async def test_transfer_ranges_reject_short_reads():
    from asanypath._transfer import TransferBudget, iter_transfer_chunks

    src = SimpleNamespace(
        _supports_range_read=True,
        stat=AsyncMock(return_value=SimpleNamespace(st_size=32)),
        _range_read=AsyncMock(return_value=b"short"),
    )
    with TransferBudget(floor=4, min_range_size=8):
        with pytest.raises(OSError, match="range"):
            _ = [chunk async for chunk in iter_transfer_chunks(src, chunk_size=8)]


@pytest.mark.parametrize("atomic, chunk_size", [(False, None), (False, 8), (True, 8)])
async def test_cloud_copy_uses_parallel_ranges(
    cloud_path, tmp_path, monkeypatch, atomic, chunk_size
):
    from asanypath import AsAnyPath
    from asanypath._transfer import TransferBudget

    data = bytes(range(32))
    active = 0
    peak = 0
    updates = []
    done = AsyncMock()

    async def read_range(start, end):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        active -= 1
        return data[start : end + 1]

    async def on_progress(delta, transferred, src, dst):
        updates.append((delta, transferred))

    monkeypatch.setattr(cloud_path, "stat", AsyncMock(return_value=SimpleNamespace(st_size=32)))
    monkeypatch.setattr(cloud_path, "is_dir", AsyncMock(return_value=False))
    monkeypatch.setattr(cloud_path, "_range_read", read_range)
    monkeypatch.setattr(
        cloud_path, "read_bytes", AsyncMock(side_effect=AssertionError("whole read"))
    )
    dst = AsAnyPath(tmp_path / "copied.bin")
    with TransferBudget(floor=4, min_range_size=8):
        await cloud_path.copy(
            dst, atomic=atomic, chunk_size=chunk_size, on_progress=on_progress, on_done=done
        )

    assert await dst.read_bytes() == data
    assert peak == 4
    assert updates == [(8, 8), (8, 16), (8, 24), (8, 32)]
    done.assert_awaited_once_with(cloud_path, dst, 32, True, None)


async def test_cloud_move_to_local_removes_source_after_copy(cloud_path, tmp_path, monkeypatch):
    from asanypath import AsAnyPath

    monkeypatch.setattr(cloud_path, "stat", AsyncMock(return_value=SimpleNamespace(st_size=4)))
    monkeypatch.setattr(cloud_path, "is_dir", AsyncMock(return_value=False))
    monkeypatch.setattr(cloud_path, "read_bytes", AsyncMock(return_value=b"data"))
    unlink = AsyncMock()
    monkeypatch.setattr(cloud_path, "unlink", unlink)
    dst = AsAnyPath(tmp_path / "moved.bin")
    done = AsyncMock()
    await cloud_path.copy(dst, remove_src=True, on_done=done)

    assert await dst.read_bytes() == b"data"
    unlink.assert_awaited_once()
    done.assert_awaited_once_with(cloud_path, dst, 4, True, None)


async def test_transfer_cancellation_cleans_up_range_workers():
    from asanypath import TransferBudget
    from asanypath._transfer import iter_transfer_chunks

    started = asyncio.Event()
    active = 0

    async def read_range(start, end):
        nonlocal active
        active += 1
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            active -= 1

    src = SimpleNamespace(
        _supports_range_read=True,
        stat=AsyncMock(return_value=SimpleNamespace(st_size=32)),
        _range_read=read_range,
    )

    async def consume():
        return [chunk async for chunk in iter_transfer_chunks(src)]

    with TransferBudget(floor=4, min_range_size=8) as budget:
        task = asyncio.create_task(consume())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert active == 0
        assert budget.active_files == 0


async def test_ranged_move_source_change_preserves_atomic_destination(
    cloud_path, tmp_path, monkeypatch
):
    from asanypath import AsAnyPath, TransferBudget

    dst = AsAnyPath(tmp_path / "existing.bin")
    await dst.write_bytes(b"old")
    monkeypatch.setattr(cloud_path, "is_dir", AsyncMock(return_value=False))
    monkeypatch.setattr(cloud_path, "checksums", AsyncMock(return_value={"sha256": "different"}))
    monkeypatch.setattr(
        cloud_path,
        "stat",
        AsyncMock(
            side_effect=[
                SimpleNamespace(st_size=32, st_mtime=1),
                SimpleNamespace(st_size=32, st_mtime=2),
            ]
        ),
    )
    monkeypatch.setattr(cloud_path, "_range_read", AsyncMock(return_value=b"x" * 8))
    unlink = AsyncMock()
    monkeypatch.setattr(cloud_path, "unlink", unlink)
    done = AsyncMock()
    with TransferBudget(floor=4, min_range_size=8):
        with pytest.raises(OSError, match="Source changed"):
            await cloud_path.copy(dst, force=True, atomic=True, remove_src=True, on_done=done)

    assert await dst.read_bytes() == b"old"
    assert not list(tmp_path.glob(".existing.bin.tmp-*"))
    unlink.assert_not_awaited()
    assert done.await_args.args[3] is False


async def test_cloud_range_pins_source_version(cloud_path):
    native = AsyncMock(return_value=b"data")
    with patch("asanypath_native.range_read", native):
        assert await cloud_path._range_read(0, 3, etag='"v1"', version_id="123") == b"data"
    if isinstance(cloud_path, GCSPath):
        assert native.await_args.kwargs["if_generation_match"] == "123"
        assert "if_match" not in native.await_args.kwargs
    else:
        assert native.await_args.kwargs["if_match"] == '"v1"'


async def test_cloud_transfer_stat_exposes_snapshot_metadata(cloud_path):
    if isinstance(cloud_path, GCSPath):
        with patch(
            "asanypath.gcs.gcs_head", AsyncMock(return_value={"size": "32", "generation": "123"})
        ):
            metadata = await cloud_path._transfer_stat()
        assert metadata.version_id == "123"
    elif isinstance(cloud_path, ArtifactoryPath):
        cloud_path._cached_info = {"st_size": 1}
        info = AsyncMock(return_value={"size": "32", "checksum_sha1": "abc"})
        with patch("asanypath.artifactory.art_storage_info", info):
            metadata = await cloud_path._transfer_stat()
        assert metadata.st_size == 32
        assert metadata.checksums == {"sha1": "abc"}
        info.assert_awaited_once()
    else:
        batcher = SimpleNamespace(
            head=AsyncMock(return_value={"Content-Length": "32", "ETag": '"v1"'})
        )
        with patch.object(cloud_path, "_get_batcher", return_value=batcher):
            metadata = await cloud_path._transfer_stat()
        assert metadata.etag == '"v1"'


async def test_native_range_requests_pin_version_on_wire(cloud_path, tmp_path, monkeypatch):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import parse_qs, urlsplit

    from asanypath import AsAnyPath, TransferBudget

    if isinstance(cloud_path, ArtifactoryPath):
        pytest.skip("Native Artifactory content URLs require HTTPS")
    data = bytes(range(32))
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((dict(self.headers), parse_qs(urlsplit(self.path).query)))
            start, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
            self.send_response(206)
            self.send_header("Content-Length", str(end - start + 1))
            self.send_header("Content-Range", f"bytes {start}-{end}/32")
            self.end_headers()
            self.wfile.write(data[start : end + 1])

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    endpoint = f"http://127.0.0.1:{server.server_port}"
    kwargs = dict(await cloud_path._get_native_kwargs())
    kwargs["base_url" if isinstance(cloud_path, ArtifactoryPath) else "endpoint"] = endpoint
    monkeypatch.setattr(cloud_path, "_get_native_kwargs", AsyncMock(return_value=kwargs))
    monkeypatch.setattr(cloud_path, "is_dir", AsyncMock(return_value=False))
    monkeypatch.setattr(
        cloud_path,
        "stat",
        AsyncMock(return_value=SimpleNamespace(st_size=32, etag='"v1"', version_id="123")),
    )
    try:
        with TransferBudget(floor=4, min_range_size=8):
            dst = AsAnyPath(tmp_path / "native.bin")
            await cloud_path.copy(dst)
        assert await dst.read_bytes() == data
        assert len(requests) == 4
        for headers, query in requests:
            if isinstance(cloud_path, GCSPath):
                assert query["ifGenerationMatch"] == ["123"]
                assert not any(key.lower() == "x-asanypath-generation-match" for key in headers)
            else:
                assert (
                    next(value for key, value in headers.items() if key.lower() == "if-match")
                    == '"v1"'
                )
    finally:
        await asyncio.to_thread(server.shutdown)
        server.server_close()
        thread.join()


async def test_copy_callback_failure_closes_range_reader(cloud_path, tmp_path, monkeypatch):
    from asanypath import AsAnyPath, TransferBudget

    monkeypatch.setattr(cloud_path, "is_dir", AsyncMock(return_value=False))
    monkeypatch.setattr(cloud_path, "stat", AsyncMock(return_value=SimpleNamespace(st_size=32)))
    monkeypatch.setattr(cloud_path, "_range_read", AsyncMock(return_value=b"x" * 8))
    callback = AsyncMock(side_effect=RuntimeError("callback failed"))
    with TransferBudget(floor=4, min_range_size=8) as budget:
        with pytest.raises(RuntimeError, match="callback failed"):
            await cloud_path.copy(
                AsAnyPath(tmp_path / "copy.bin"), atomic=True, on_progress=callback
            )
        assert budget.active_files == 0
    assert not list(tmp_path.glob(".copy.bin.tmp-*"))


async def test_transfer_budget_contexts_are_task_local():
    from asanypath import TransferBudget
    from asanypath._transfer import _transfer_budget

    budget = TransferBudget()
    first_entered = asyncio.Event()
    second_entered = asyncio.Event()
    first_left = asyncio.Event()

    async def first():
        with budget:
            first_entered.set()
            await second_entered.wait()
            assert _transfer_budget.get() is budget
        first_left.set()
        assert _transfer_budget.get() is None

    async def second():
        await first_entered.wait()
        with budget:
            second_entered.set()
            await first_left.wait()
            assert _transfer_budget.get() is budget
        assert _transfer_budget.get() is None

    await asyncio.wait_for(asyncio.gather(first(), second()), 1)


async def test_sequential_chunks_release_slot_before_callbacks():
    from asanypath import TransferBudget
    from asanypath._transfer import iter_transfer_chunks

    async def chunks(chunk_size):
        yield b"ab"
        yield b"cd"

    src = SimpleNamespace(
        _supports_range_read=True,
        iter_bytes=chunks,
        stat=AsyncMock(return_value=SimpleNamespace(st_size=4)),
        read_bytes=AsyncMock(return_value=b"abcd"),
    )

    async def consume():
        async for chunk in iter_transfer_chunks(src, chunk_size=2):
            assert b"".join([inner async for inner in iter_transfer_chunks(src)]) == b"abcd"

    with TransferBudget(floor=1, ceiling=1, min_range_size=8):
        await asyncio.wait_for(consume(), 1)


# ---------------------------------------------------------------------------
# Test shared CloudPathMixin methods across all concrete backends.
# These test inherited behavior — if they pass for one backend, they pass for all.
# We parametrize to confirm no backend accidentally breaks the contract.
# ---------------------------------------------------------------------------

_BACKENDS = [
    pytest.param(
        lambda path: S3Path(
            path,
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        ),
        id="s3",
    ),
    pytest.param(
        lambda path: GCSPath(
            path, endpoint_url="https://storage.googleapis.com", access_token="tok"
        ),
        id="gcs",
    ),
    pytest.param(
        lambda path: AzurePath(
            path,
            account_name="dev",
            account_key="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
            endpoint_url="https://dev.blob.core.windows.net",
        ),
        id="azure",
    ),
    pytest.param(
        lambda path: ArtifactoryPath(path, token="tok"),
        id="artifactory",
    ),
]


def _make(factory, scheme, path="bucket/nested/file.txt"):
    return factory(f"{scheme}://{path}")


@pytest.fixture(params=_BACKENDS)
def cloud_path(request):
    """A cloud path instance from each backend."""
    factory = request.param
    backend = ("s3", "gcs", "azure", "artifactory")[request.param_index]
    if backend == "s3":
        return factory("s3://bucket/nested/file.txt")
    elif backend == "gcs":
        return factory("gs://bucket/nested/file.txt")
    elif backend == "azure":
        return factory("az://container/nested/file.txt")
    elif backend == "artifactory":
        return factory("art://host/artifactory/repo/file.txt")


class TestCloudPathShared:
    """Test CloudPathMixin concrete methods via real backend instances."""

    @pytest.mark.parametrize(
        ("object_exists", "is_dir", "expected", "listed"),
        [(True, None, True, False), (False, True, True, True), (False, False, False, True)],
        ids=["object", "non_empty_prefix", "missing"],
    )
    async def test_exists_covers_objects_and_directories(
        self, cloud_path, object_exists, is_dir, expected, listed
    ):
        cls = type(cloud_path)
        with (
            patch.object(cls, "_object_exists", new=AsyncMock(return_value=object_exists)),
            patch.object(cls, "is_dir", new=AsyncMock(return_value=is_dir)) as is_dir_mock,
        ):
            assert await cloud_path.exists() is expected
        assert is_dir_mock.await_count == int(listed)

    @pytest.mark.parametrize("object_exists", [True, False])
    async def test_is_file_is_an_object_even_when_also_a_directory(self, cloud_path, object_exists):
        if isinstance(cloud_path, ArtifactoryPath):
            pytest.skip("Artifactory has real folders")
        cls = type(cloud_path)
        with (
            patch.object(cls, "_object_exists", new=AsyncMock(return_value=object_exists)),
            patch.object(cls, "is_dir", new=AsyncMock(return_value=True)) as is_dir_mock,
        ):
            assert await cloud_path.is_file() is object_exists
        is_dir_mock.assert_not_awaited()

    def test_home(self, cloud_path, monkeypatch):
        # home() is a fresh path on another host; it must not reuse the
        # fixture's token, so provide an ambient one.
        monkeypatch.setattr(type(cloud_path), "_env_token", lambda self: "ambient", raising=False)
        h = type(cloud_path).home()
        assert expanduser("~") in h.as_posix()

    def test_is_absolute(self, cloud_path):
        assert cloud_path.is_absolute() is True

    def test_is_block_device(self, cloud_path):
        assert cloud_path.is_block_device() is False

    def test_is_char_device(self, cloud_path):
        assert cloud_path.is_char_device() is False

    def test_is_fifo(self, cloud_path):
        assert cloud_path.is_fifo() is False

    def test_is_junction(self, cloud_path):
        assert cloud_path.is_junction() is False

    def test_is_mount(self, cloud_path):
        assert cloud_path.is_mount() is False

    def test_is_reserved(self, cloud_path):
        assert cloud_path.is_reserved() is False

    def test_is_socket(self, cloud_path):
        assert cloud_path.is_socket() is False

    def test_is_symlink(self, cloud_path):
        assert cloud_path.is_symlink() is False

    def test_expanduser(self, cloud_path):
        assert cloud_path.expanduser() == cloud_path

    def test_resolve(self, cloud_path):
        assert cloud_path.resolve() == cloud_path

    def test_samefile(self, cloud_path):
        assert cloud_path.samefile(cloud_path)

    def test_bytes(self, cloud_path):
        assert bytes(cloud_path) == str(cloud_path).encode()

    def test_fspath_raises(self, cloud_path):
        with pytest.raises(TypeError):
            cloud_path.__fspath__()

    async def test_artifactory_access_policy_requires_target(self, cloud_path):
        if not isinstance(cloud_path, (S3Path, GCSPath, AzurePath)):
            with pytest.raises(ValueError, match="permission_target"):
                await cloud_path.get_access_policy()
            with pytest.raises(ValueError, match="permission_target"):
                await cloud_path.update_access_policy(AccessPolicyPatch())


# ---------------------------------------------------------------------------
# Tests for specific CloudPathMixin branches not hit by parametrized tests
# ---------------------------------------------------------------------------


def _make_s3():
    return S3Path(
        "s3://bucket/file.txt",
        endpoint_url="https://s3.amazonaws.com",
        aws_region="us-east-1",
        aws_access_key_id="AKID",
        aws_secret_access_key="SECRET",
    )


class TestGetBatcher:
    def test_raises_when_ops_missing(self):
        """CloudPathMixin._get_batcher raises when _batcher_key_fn or _batcher_ops is None."""

        class BareCloud(CloudPathMixin):
            protocol = "bare"
            _batcher_key_fn = None
            _batcher_ops = None

            @property
            def _native_kwargs(self):
                return {}

        p = BareCloud("bare://host/path")
        with pytest.raises(NotImplementedError, match="must define _batcher_key_fn"):
            p._get_batcher()


class TestEnvConfigSetter:
    def test_env_config_setter(self):
        from types import SimpleNamespace

        p = _make_s3()
        ns = SimpleNamespace(test=True)
        p.env_config = ns
        assert p.env_config.test is True
        # Reset
        p.env_config = None


class TestFetchListing:
    async def test_not_a_directory(self):
        p = _make_s3()
        batcher = AsyncMock()
        batcher.list = AsyncMock(side_effect=FileNotFoundError)
        with patch.object(p, "_get_batcher", return_value=batcher):
            with pytest.raises(NotADirectoryError):
                await p._fetch_listing()


class TestBackendOptions:
    async def test_write_bytes_keeps_options_with_upload_item(self):
        path = _make_s3()
        batcher = AsyncMock()
        options = BackendOptions(headers={"x-amz-meta-source": "etl"})

        with patch.object(path, "_get_batcher", return_value=batcher):
            assert await path.write_bytes(b"payload", backend_options=options) == 7

        batcher.put.assert_awaited_once_with(
            item=(path._item_path, b"payload", msgspec.json.encode(options).decode()),
            **path._native_kwargs,
        )

    async def test_open_write_passes_options_on_close(self):
        path = _make_s3()
        options = BackendOptions(provider={"storage_class": "STANDARD_IA"})
        write_bytes = AsyncMock()

        with patch.object(type(path), "write_bytes", new=write_bytes):
            async with path.open("wb", backend_options=options) as file:
                file.write(b"payload")

        write_bytes.assert_awaited_once_with(b"payload", backend_options=options)


class TestCopyCallbacks:
    async def test_copy_rejects_different_existing_destination_without_force(self):
        src = _make_s3()
        dst = S3Path(
            "s3://bucket/dst.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )

        with (
            patch.object(src, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(dst, "is_file", new=AsyncMock(return_value=True)),
            patch.object(src, "checksums", new=AsyncMock(return_value={"sha256": "src"})),
            patch.object(dst, "checksums", new=AsyncMock(return_value={"sha256": "dst"})),
            patch.object(type(dst), "write_bytes", new=AsyncMock()) as write_bytes,
        ):
            with pytest.raises(FileExistsError):
                await src.copy(dst)

        write_bytes.assert_not_awaited()

    async def test_copy_skips_identical_existing_destination(self):
        src = _make_s3()
        dst = S3Path(
            "s3://bucket/dst.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )

        with (
            patch.object(src, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(dst, "is_file", new=AsyncMock(return_value=True)),
            patch.object(src, "checksums", new=AsyncMock(return_value={"sha256": "same"})),
            patch.object(dst, "checksums", new=AsyncMock(return_value={"sha256": "same"})),
            patch.object(type(dst), "write_bytes", new=AsyncMock()) as write_bytes,
        ):
            assert await src.copy(dst) == dst

        write_bytes.assert_not_awaited()

    async def test_copy_force_overwrites_different_existing_destination(self):
        src = _make_s3()
        dst = S3Path(
            "s3://bucket/dst.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )

        with (
            patch.object(src, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(dst, "is_file", new=AsyncMock(return_value=True)),
            patch.object(src, "checksums", new=AsyncMock(return_value={"sha256": "src"})),
            patch.object(dst, "checksums", new=AsyncMock(return_value={"sha256": "dst"})),
            patch.object(S3Path, "_copy_batch_fn", AsyncMock()) as copy_fn,
        ):
            assert await src.copy(dst, force=True) == dst

        copy_fn.assert_awaited_once()

    async def test_copy_to_pathlib_destination_uses_local_backend(self, tmp_path):
        src = _make_s3()
        dst = tmp_path / "download.txt"

        with (
            patch.object(src, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(src, "read_bytes", new=AsyncMock(return_value=b"payload")),
        ):
            copied = await src.copy(dst)

        assert str(copied) == str(dst)
        assert dst.read_bytes() == b"payload"

    async def test_chunked_copy_to_pathlib_destination_is_byte_exact(self, cloud_path, tmp_path):
        data = b"0123456789"

        async def range_read(start, end):
            return data[start : end + 1]

        with (
            patch.object(type(cloud_path), "is_dir", new=AsyncMock(return_value=False)),
            patch.object(
                type(cloud_path),
                "stat",
                new=AsyncMock(return_value=SimpleNamespace(st_size=len(data))),
            ),
            patch.object(type(cloud_path), "_range_read", new=AsyncMock(side_effect=range_read)),
        ):
            await cloud_path.copy(tmp_path / "download.bin", chunk_size=4)

        assert (tmp_path / "download.bin").read_bytes() == data

    async def test_copy_atomic_to_pathlib_destination_preserves_existing_on_failure(
        self, tmp_path, monkeypatch
    ):
        src = _make_s3()
        dst = tmp_path / "download.txt"
        dst.write_bytes(b"old")

        def fail_replace(self, target):
            raise OSError("commit failed")

        monkeypatch.setattr(type(dst), "replace", fail_replace)

        with (
            patch.object(src, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(src, "checksums", new=AsyncMock(return_value={"sha256": "new"})),
            patch.object(src, "read_bytes", new=AsyncMock(return_value=b"new")),
        ):
            with pytest.raises(OSError, match="commit failed"):
                await src.copy(dst, atomic=True, force=True)

        assert dst.read_bytes() == b"old"
        assert not list(tmp_path.glob(".download.txt.tmp-*"))

    async def test_copy_atomic_to_cloud_destination_is_unsupported(self):
        src = _make_s3()
        dst = S3Path(
            "s3://other-bucket/dst.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )

        with pytest.raises(NotImplementedError, match="atomic"):
            await src.copy(dst, atomic=True)

    async def test_copy_callbacks(self):
        src = _make_s3()
        dst = S3Path(
            "s3://bucket/dst.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )

        progress_calls: list[tuple[int, int]] = []
        done_calls: list[tuple[int, bool, str | None]] = []

        def on_progress(delta: int, transferred: int, src_path, dst_path) -> None:
            assert src_path == src
            assert dst_path == dst
            progress_calls.append((delta, transferred))

        async def on_done(src_path, dst_path, transferred: int, ok: bool, error):
            assert src_path == src
            assert dst_path == dst
            done_calls.append((transferred, ok, None if error is None else type(error).__name__))

        with (
            patch.object(type(src), "is_dir", new=AsyncMock(return_value=False)),
            patch.object(type(src), "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "_copy_batch_fn", AsyncMock()),
            patch.object(type(dst), "stat", new=AsyncMock(return_value=SimpleNamespace(st_size=7))),
        ):
            await src.copy(dst, on_progress=on_progress, on_done=on_done)

        assert progress_calls[-1] == (7, 7)
        assert done_calls == [(7, True, None)]


class TestRecursiveCopy:
    @pytest.fixture
    def tree(self, monkeypatch):
        src = _make_s3().parent
        files = [src / f"file{i}.txt" for i in range(12)]
        subdir = src / "sub"
        files.append(subdir / "nested.txt")
        listings = {
            str(src): [
                *((str(path), False, 7, None) for path in files[:-1]),
                (str(subdir), True, None, None),
                (str(src / "empty"), True, None, None),
            ],
            str(subdir): [(str(files[-1]), False, 7, None)],
            str(src / "empty"): [],
        }

        async def fetch_listing(path):
            return listings[str(path)]

        async def is_dir(path):
            assert path == src, "Listed entries should not need directory probes"
            return True

        monkeypatch.setattr(S3Path, "_fetch_listing", fetch_listing)
        monkeypatch.setattr(S3Path, "is_dir", is_dir)
        return src, files

    @pytest.mark.parametrize("concurrency", [None, 1, 3])
    async def test_bounded_copy_reuses_listing_and_checks_destination_once(
        self, tree, tmp_path, monkeypatch, concurrency
    ):
        from asanypath.local import AsyncPath

        src, files = tree
        active = peak = 0
        reads = []
        probes = []
        original_is_file = AsyncPath.is_file

        async def is_file(path):
            probes.append(str(path))
            return await original_is_file(path)

        async def read_bytes(path):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                await asyncio.sleep(0.001)
                reads.append(path)
                return b"payload"
            finally:
                active -= 1

        monkeypatch.setattr(S3Path, "read_bytes", read_bytes)
        monkeypatch.setattr(AsyncPath, "is_file", is_file)
        progress = []
        done = []

        async def on_progress(delta, total, source, destination):
            assert source is src
            assert str(destination) == str(tmp_path)
            progress.append((delta, total))
            await asyncio.sleep(0)
            assert progress[-1] == (delta, total), "Progress callbacks must not overlap"

        def on_done(source, destination, total, ok, error):
            done.append((total, ok, error))

        kwargs = {} if concurrency is None else {"concurrency": concurrency}
        result = await src.copy(
            tmp_path,
            recursive=True,
            chunk_size=0,
            on_progress=on_progress,
            on_done=on_done,
            **kwargs,
        )

        assert str(result) == str(tmp_path)
        assert peak == (min(12, os.cpu_count() or 1) if concurrency is None else concurrency)
        assert set(reads) == set(files)
        if concurrency == 1:
            assert reads == files
        assert len(probes) == len(files)
        assert len(set(probes)) == len(files)
        assert (tmp_path / "empty").is_dir()
        for path in files:
            assert (tmp_path / path.relative_to(src)).read_bytes() == b"payload"
        assert progress == [(7, 7 * i) for i in range(1, len(files) + 1)]
        assert done == [(7 * len(files), True, None)]

    @pytest.mark.parametrize("cancel", [False, True])
    async def test_failure_or_cancellation_joins_workers(self, tree, tmp_path, monkeypatch, cancel):
        src, _ = tree
        started = asyncio.Event()
        blocked = asyncio.Event()
        active = 0
        finished = []
        yielded = []
        done = []
        failure = OSError("read failed")
        original_scandir = S3Path.scandir

        async def scandir(path):
            async for entry in original_scandir(path):
                yielded.append(entry.path)
                yield entry

        async def read_bytes(path):
            nonlocal active
            active += 1
            if active == 3:
                started.set()
            try:
                await started.wait()
                if path.name == "file0.txt" and not cancel:
                    raise failure
                await blocked.wait()
                return b"payload"
            finally:
                active -= 1
                finished.append(path)

        monkeypatch.setattr(S3Path, "read_bytes", read_bytes)
        monkeypatch.setattr(S3Path, "scandir", scandir)
        unlink = AsyncMock()
        monkeypatch.setattr(S3Path, "unlink", unlink)
        rmdir = AsyncMock()
        monkeypatch.setattr(S3Path, "rmdir", rmdir)

        task = asyncio.create_task(
            src.copy(
                tmp_path,
                recursive=True,
                concurrency=3,
                chunk_size=0,
                atomic=True,
                remove_src=True,
                on_done=lambda *args: done.append(args),
            )
        )
        await asyncio.wait_for(started.wait(), timeout=2)
        if cancel:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel else OSError) as exc:
            await asyncio.wait_for(task, timeout=2)

        assert active == 0
        assert len(finished) == 3
        assert len(yielded) <= 7  # Three active, three queued, one waiting for queue space.
        assert not list(tmp_path.rglob(".*.tmp-*"))
        assert len(done) == 1
        assert done[0][3] is False
        if cancel:
            assert isinstance(done[0][4], asyncio.CancelledError)
        else:
            assert done[0][4] is exc.value
            assert exc.value is failure
        unlink.assert_not_awaited()
        rmdir.assert_not_awaited()

    @pytest.mark.parametrize("force, identical", [(False, False), (False, True), (True, False)])
    async def test_existing_destination_and_move(
        self, tree, tmp_path, monkeypatch, force, identical
    ):
        src, files = tree
        for path in files:
            destination = tmp_path / path.relative_to(src)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(b"payload" if identical else b"old")
        monkeypatch.setattr(S3Path, "read_bytes", AsyncMock(return_value=b"payload"))
        monkeypatch.setattr(S3Path, "checksums", AsyncMock(return_value={}))
        unlink = AsyncMock()
        monkeypatch.setattr(S3Path, "unlink", unlink)
        rmdir = AsyncMock()
        monkeypatch.setattr(S3Path, "rmdir", rmdir)

        if not force and not identical:
            with pytest.raises(FileExistsError):
                await src.copy(tmp_path, recursive=True, remove_src=True, chunk_size=0)
            unlink.assert_not_awaited()
            rmdir.assert_not_awaited()
        else:
            await src.copy(tmp_path, recursive=True, force=force, remove_src=True, chunk_size=0)
            assert unlink.await_count == len(files)
            rmdir.assert_awaited_once()
            for path in files:
                assert (tmp_path / path.relative_to(src)).read_bytes() == b"payload"

    @pytest.mark.parametrize("concurrency", [0, -1, 1.5, True])
    async def test_invalid_concurrency(self, concurrency, tmp_path):
        with pytest.raises(ValueError, match="concurrency"):
            await _make_s3().copy(tmp_path, recursive=True, concurrency=concurrency)

    @pytest.mark.parametrize("server_side", [False, True])
    async def test_remote_destination_preserves_options_and_move(
        self, tree, monkeypatch, server_side
    ):
        src, files = tree
        dst = src._spawn("s3://bucket/target" if server_side else "s3://other/target")
        options = BackendOptions(headers={"x-amz-meta-source": "test"})
        monkeypatch.setattr(S3Path, "mkdir", AsyncMock())
        monkeypatch.setattr(S3Path, "is_file", AsyncMock(return_value=False))
        unlink = AsyncMock()
        monkeypatch.setattr(S3Path, "unlink", unlink)
        rmdir = AsyncMock()
        monkeypatch.setattr(S3Path, "rmdir", rmdir)
        copies = []

        async def copy(path, target, **kwargs):
            copies.append((path, target, kwargs))
            await asyncio.sleep(0)
            return 7

        monkeypatch.setattr(S3Path, "_server_side_copy" if server_side else "_copy_to_remote", copy)
        assert (
            await src.copy(
                dst, recursive=True, remove_src=True, destination_backend_options=options
            )
            is dst
        )

        assert {path for path, _, _ in copies} == set(files)
        for path, target, kwargs in copies:
            assert str(target) == str(dst / path.relative_to(src))
            assert kwargs == (
                {"want_size": False, "destination_backend_options": options}
                if server_side
                else {"chunk_size": None, "backend_options": options}
            )
        assert unlink.await_count == len(files)
        rmdir.assert_awaited_once()

    @pytest.mark.parametrize("origin", ["listing", "callback"])
    async def test_listing_or_callback_error_cancels_active_copies(
        self, tree, tmp_path, monkeypatch, origin
    ):
        src, _ = tree
        started = asyncio.Event()
        blocked = asyncio.Event()
        active = 0
        done = []
        failure = OSError(f"{origin} failed")
        original_fetch = S3Path._fetch_listing

        async def fetch_listing(path):
            if path.name == "sub":
                await started.wait()
                raise failure
            rows = await original_fetch(path)
            return [*rows[:3], rows[-2]] if path == src else rows

        async def read_bytes(path):
            nonlocal active
            active += 1
            if active == 3:
                started.set()
            try:
                await started.wait()
                if origin == "callback" and path.name == "file0.txt":
                    return b"payload"
                await blocked.wait()
            finally:
                active -= 1

        def progress(*args):
            raise failure

        if origin == "listing":
            # Reach the subdirectory listing while file transfers are blocked.
            monkeypatch.setattr(S3Path, "_fetch_listing", fetch_listing)
        monkeypatch.setattr(S3Path, "read_bytes", read_bytes)
        with pytest.raises(OSError) as exc:
            await asyncio.wait_for(
                src.copy(
                    tmp_path,
                    recursive=True,
                    concurrency=3,
                    chunk_size=0,
                    on_progress=progress if origin == "callback" else None,
                    on_done=lambda *args: done.append(args),
                ),
                timeout=2,
            )
        assert exc.value is failure
        assert active == 0
        assert len(done) == 1
        assert done[0][3:] == (False, failure)


class TestRenameReplaceCallbacks:
    async def test_rename_callbacks_called(self):
        src = _make_s3()
        progress_calls: list[tuple[int, int]] = []
        done_calls: list[tuple[int, bool, str | None]] = []

        def on_progress(delta: int, transferred: int, src_path, dst_path) -> None:
            progress_calls.append((delta, transferred))

        async def on_done(src_path, dst_path, transferred: int, ok: bool, error):
            done_calls.append((transferred, ok, None if error is None else type(error).__name__))

        with (
            patch.object(type(src), "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "_copy_batch_fn", AsyncMock()),
            patch.object(S3Path, "stat", new=AsyncMock(return_value=SimpleNamespace(st_size=7))),
            patch.object(type(src), "unlink", new=AsyncMock(return_value=None)),
        ):
            out = await src.rename("s3://bucket/new.txt", on_progress=on_progress, on_done=on_done)

        assert str(out) == "s3://bucket/new.txt"
        assert progress_calls == [(7, 7)]
        assert done_calls == [(7, True, None)]

    async def test_replace_callbacks_called(self):
        src = _make_s3()
        progress_calls: list[tuple[int, int]] = []
        done_calls: list[tuple[int, bool, str | None]] = []

        def on_progress(delta: int, transferred: int, src_path, dst_path) -> None:
            progress_calls.append((delta, transferred))

        async def on_done(src_path, dst_path, transferred: int, ok: bool, error):
            done_calls.append((transferred, ok, None if error is None else type(error).__name__))

        with (
            patch.object(type(src), "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "_copy_batch_fn", AsyncMock()),
            patch.object(S3Path, "stat", new=AsyncMock(return_value=SimpleNamespace(st_size=7))),
            patch.object(type(src), "unlink", new=AsyncMock(return_value=None)),
        ):
            out = await src.replace(
                "s3://bucket/replaced.txt",
                on_progress=on_progress,
                on_done=on_done,
            )

        assert str(out) == "s3://bucket/replaced.txt"
        assert progress_calls == [(7, 7)]
        assert done_calls == [(7, True, None)]

    async def test_move_callbacks_called(self):
        src = _make_s3()
        progress_calls: list[tuple[int, int]] = []
        done_calls: list[tuple[int, bool, str | None]] = []

        def on_progress(delta: int, transferred: int, src_path, dst_path) -> None:
            progress_calls.append((delta, transferred))

        async def on_done(src_path, dst_path, transferred: int, ok: bool, error):
            done_calls.append((transferred, ok, None if error is None else type(error).__name__))

        with (
            patch.object(type(src), "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "_copy_batch_fn", AsyncMock()),
            patch.object(S3Path, "stat", new=AsyncMock(return_value=SimpleNamespace(st_size=7))),
            patch.object(type(src), "unlink", new=AsyncMock(return_value=None)),
        ):
            out = await src.move("s3://bucket/moved.txt", on_progress=on_progress, on_done=on_done)

        assert str(out) == "s3://bucket/moved.txt"
        assert progress_calls == [(7, 7)]
        assert done_calls == [(7, True, None)]


class TestIterdirCache:
    async def test_cache_hit(self):
        p = _make_s3()
        # Pre-populate cache with a recent entry
        import time

        type(p)._listing_cache[str(p)] = {
            p._identity_fingerprint(): (
                time.monotonic(),
                [
                    (f"{p}/a.txt", False, 3, "2024-01-02T03:04:05.000Z"),
                    (f"{p}/b", True, None, None),
                ],
            )
        }
        results = [child async for child in p.iterdir()]
        assert len(results) == 2
        assert results[0].name == "a.txt"
        entries = [e async for e in p.scandir(stat=True)]
        assert entries[0].is_dir is False and entries[0].size == 3
        assert entries[0].mtime == 1704164645.0
        assert entries[1].is_dir is True and entries[1].size is None
        # Clean up
        type(p)._listing_cache.clear()


class TestRglob:
    async def test_recursive_descent(self):
        p = _make_s3()
        child_file = _make_s3()
        child_file._path = S3Path(
            "s3://bucket/sub/match.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )._path

        child_dir = _make_s3()
        child_dir._path = S3Path(
            "s3://bucket/sub",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )._path

        grandchild = _make_s3()
        grandchild._path = S3Path(
            "s3://bucket/sub/deep.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )._path

        async def fake_iterdir_root(**kw):
            yield child_dir

        async def fake_iterdir_sub(**kw):
            yield grandchild

        with (
            patch.object(type(p), "iterdir", fake_iterdir_root),
            patch.object(child_dir, "is_dir", new=AsyncMock(return_value=True)),
        ):

            async def patched_rglob(self_inner, pattern, *, case_sensitive=None):
                # Simulate one level deep
                import fnmatch as fn

                if fn.fnmatch(grandchild.name, pattern):
                    yield grandchild

            with patch.object(type(child_dir), "rglob", patched_rglob):
                results = [r async for r in p.rglob("*.txt")]
            assert any("deep.txt" in str(r) for r in results)


class TestWalk:
    async def test_walk_probes_unclassified_entries(self):
        """walk() falls back to is_dir() for entries the listing left unclassified."""
        p = _make_s3()
        child = _make_s3()
        child._path = S3Path(
            "s3://bucket/child.txt",
            endpoint_url="https://s3.amazonaws.com",
            aws_region="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="SECRET",
        )._path
        is_dir = AsyncMock(return_value=False)

        async def fake_list_entries(self_inner, **kw):
            return [DirEntry(child)]

        with (
            patch.object(type(p), "_list_entries", fake_list_entries),
            patch.object(child, "is_dir", new=is_dir),
        ):
            results = [r async for r in p.walk()]
        assert len(results) == 1
        root, dirs, files = results[0]
        assert files == ["child.txt"]
        assert dirs == []
        is_dir.assert_awaited_once()


class TestCloudTextIO:
    """Cloud text I/O must accept the same options as local/pathlib (one-way contract)."""

    async def test_write_text_honors_newline(self, cloud_path):
        mock_wb = AsyncMock(return_value=0)
        with patch.object(type(cloud_path), "write_bytes", new=mock_wb):
            await cloud_path.write_text("a\nb", newline="\r\n")
        assert mock_wb.call_args[0][0] == b"a\r\nb"

    async def test_write_text_honors_errors(self, cloud_path):
        mock_wb = AsyncMock(return_value=0)
        with patch.object(type(cloud_path), "write_bytes", new=mock_wb):
            await cloud_path.write_text("a\u00e9", encoding="ascii", errors="ignore")
        assert mock_wb.call_args[0][0] == b"a"

    async def test_read_text_universal_newline_default(self, cloud_path):
        with patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=b"a\r\nb")):
            assert await cloud_path.read_text() == "a\nb"

    async def test_read_text_newline_disabled(self, cloud_path):
        with patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=b"a\r\nb")):
            assert await cloud_path.read_text(newline="") == "a\r\nb"


# ---------------------------------------------------------------------------
# _CloudFile tests
# ---------------------------------------------------------------------------


class TestCloudFileOpen:
    """Test CloudPathMixin.open() returns a usable file-like object."""

    def test_open_returns_cloud_file(self, cloud_path):
        cf = cloud_path.open("rb")
        assert hasattr(cf, "__enter__")
        assert hasattr(cf, "__exit__")
        assert hasattr(cf, "__aenter__")
        assert hasattr(cf, "__aexit__")

    async def test_open_read_bytes_async(self, cloud_path):
        content = b"hello cloud"
        with patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=content)):
            async with cloud_path.open("rb") as f:
                assert f.read() == content

    async def test_open_read_text_async(self, cloud_path):
        content = b"hello text"
        with patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=content)):
            async with cloud_path.open("r") as f:
                assert f.read() == "hello text"

    async def test_open_write_bytes_async(self, cloud_path):
        mock_write = AsyncMock()
        with patch.object(type(cloud_path), "write_bytes", new=mock_write):
            async with cloud_path.open("wb") as f:
                f.write(b"new data")
        mock_write.assert_awaited_once_with(b"new data")

    async def test_open_write_text_async(self, cloud_path):
        mock_write = AsyncMock()
        with patch.object(type(cloud_path), "write_bytes", new=mock_write):
            async with cloud_path.open("w") as f:
                f.write("text data")
        mock_write.assert_awaited_once()
        written = mock_write.call_args[0][0]
        assert b"text data" in written

    async def test_open_write_spills_to_disk(self, cloud_path):
        # Writes past the spool threshold roll onto disk (bounded memory) yet the
        # full payload is handed to _upload_buffer intact on close.
        from asanypath.cloud import _CloudFile

        payload = b"x" * (_CloudFile._SPOOL_MAX_SIZE + 4096)
        captured = {}

        async def fake_upload(self, fileobj, size, *, backend_options=None, chunk_size=None):
            captured["rolled"] = fileobj._rolled
            captured["size"] = size
            captured["data"] = fileobj.read()

        with patch.object(type(cloud_path), "_upload_buffer", fake_upload):
            async with cloud_path.open("wb") as f:
                f.write(payload)
        assert captured["rolled"] is True  # SpooledTemporaryFile spilled to disk
        assert captured["size"] == len(payload)
        assert captured["data"] == payload
        assert f.closed  # temp file released on exit

    async def test_iter_bytes_uses_range_reads(self, cloud_path):
        with (
            patch.object(type(cloud_path), "_supports_range_read", True),
            patch.object(
                type(cloud_path),
                "_range_read",
                new=AsyncMock(side_effect=[b"0123", b"4567", b"89"]),
            ) as mock_range_read,
            patch.object(type(cloud_path), "stat", new=AsyncMock()) as mock_stat,
            patch.object(type(cloud_path), "read_bytes", new=AsyncMock()) as mock_read_bytes,
        ):
            chunks = [chunk async for chunk in cloud_path.iter_bytes(4)]
        assert chunks == [b"0123", b"4567", b"89"]
        # Sequential windows until a short read; no size probe (stat) needed.
        assert [args.args for args in mock_range_read.await_args_list] == [(0, 3), (4, 7), (8, 11)]
        mock_stat.assert_not_awaited()
        mock_read_bytes.assert_not_awaited()

    async def test_iter_bytes_single_chunk(self, cloud_path):
        with (
            patch.object(type(cloud_path), "_supports_range_read", True),
            patch.object(
                type(cloud_path), "_range_read", new=AsyncMock(return_value=b"abc")
            ) as mock_range_read,
            patch.object(type(cloud_path), "stat", new=AsyncMock()) as mock_stat,
            patch.object(type(cloud_path), "read_bytes", new=AsyncMock()) as mock_read_bytes,
        ):
            chunks = [chunk async for chunk in cloud_path.iter_bytes(8)]
        assert chunks == [b"abc"]
        assert mock_range_read.await_count == 1  # short read -> stop, no extra request
        mock_stat.assert_not_awaited()
        mock_read_bytes.assert_not_awaited()

    async def test_iter_bytes_stops_on_empty_past_eof(self, cloud_path):
        # Exact-multiple object: the window past EOF returns empty (416 -> b"").
        with (
            patch.object(type(cloud_path), "_supports_range_read", True),
            patch.object(
                type(cloud_path), "_range_read", new=AsyncMock(side_effect=[b"0123", b"4567", b""])
            ),
        ):
            chunks = [chunk async for chunk in cloud_path.iter_bytes(4)]
        assert chunks == [b"0123", b"4567"]

    async def test_iter_bytes_falls_back_without_range_read(self, cloud_path):
        with (
            patch.object(type(cloud_path), "_supports_range_read", False),
            patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=b"0123456789")),
        ):
            chunks = [chunk async for chunk in cloud_path.iter_bytes(4)]
        assert chunks == [b"0123", b"4567", b"89"]

    async def test_iter_bytes_default_chunk_size(self, cloud_path):
        with (
            patch.object(type(cloud_path), "_supports_range_read", True),
            patch.object(type(cloud_path), "_range_read", new=AsyncMock(return_value=b"xy")),
        ):
            chunks = [chunk async for chunk in cloud_path.iter_bytes()]
        assert chunks == [b"xy"]

    async def test_iter_bytes_rejects_invalid_chunk_size(self, cloud_path):
        with pytest.raises(ValueError, match="chunk_size"):
            _ = [chunk async for chunk in cloud_path.iter_bytes(0)]


class _RangePath:
    def __init__(self, data: bytes):
        self._data = data

    async def _range_read(self, start: int, end: int) -> bytes:
        return self._data[start : end + 1]


class TestCloudRawIO:
    def test_readinto_seek_tell(self):
        raw = _CloudRawIO(_RangePath(b"abcdef"), 6)
        buf = bytearray(3)
        n = raw.readinto(buf)
        assert n == 3
        assert bytes(buf) == b"abc"
        assert raw.tell() == 3
        assert raw.seek(-1, 1) == 2
        assert raw.seek(-1, 2) == 5
        eof = bytearray(10)
        n2 = raw.readinto(eof)
        assert n2 == 1
        assert bytes(eof[:1]) == b"f"


class TestCloudFileHelpers:
    def test_chunk_size_and_get_size(self):
        p = _make_s3()
        cf = _CloudFile(p, "rb", -1, None, None, None)
        assert cf._chunk_size == cf._DEFAULT_CHUNK
        assert cf._get_size({"Content-Length": "123"}) == 123
        assert cf._get_size({"Content-Length": "bad"}) is None
        assert cf._get_size({"X": "1"}) is None

    def test_make_reader_unbuffered_text_raises(self):
        p = _make_s3()
        cf = _CloudFile(p, "r", 0, None, None, None)
        with pytest.raises(ValueError):
            cf._make_reader(10)

    async def test_rmdir_non_recursive_non_empty_raises(self):
        p = _make_s3()
        child = _make_s3()

        async def fake_iterdir(**kwargs):
            yield child

        with patch.object(p, "iterdir", fake_iterdir):
            with pytest.raises(OSError):
                await p.rmdir(recursive=False)

    @pytest.mark.parametrize(
        "make,module,func,uri,expected",
        [
            (
                _BACKENDS[0].values[0],
                "s3",
                "s3_delete_tree",
                "s3://bucket/dir/",
                {"bucket": "bucket"},
            ),
            (
                _BACKENDS[1].values[0],
                "gcs",
                "gcs_delete_tree",
                "gs://bucket/dir/",
                {"bucket": "bucket", "access_token": "tok"},
            ),
            (
                _BACKENDS[2].values[0],
                "azure",
                "az_delete_tree",
                "az://box/dir/",
                {"container": "box", "account_name": "dev"},
            ),
        ],
        ids=["s3", "gcs", "azure"],
    )
    async def test_rmdir_recursive_is_one_native_tree_delete(
        self, make, module, func, uri, expected
    ):
        p = make(uri)
        with patch(f"asanypath.{module}.{func}", new=AsyncMock(return_value=[])) as native:
            await p.rmdir(recursive=True)
        native.assert_awaited_once()
        kwargs = native.await_args.kwargs
        assert kwargs["prefix"] == "dir"
        assert kwargs.items() >= expected.items()

    async def test_rmdir_recursive_drops_cached_listings_below(self):
        p = _make_s3()._spawn("s3://bucket/dir")
        cache = type(p)._listing_cache
        for uri in ("s3://bucket/dir", "s3://bucket/dir/sub", "s3://bucket/dirx", "s3://bucket"):
            cache[uri] = {"id": (0.0, [])}
        with patch("asanypath.s3.s3_delete_tree", new=AsyncMock(return_value=[])):
            await p.rmdir(recursive=True)
        assert sorted(cache) == ["s3://bucket", "s3://bucket/dirx"]

    async def test_rmdir_recursive_warns_about_keys_left(self, caplog):
        p = _make_s3()._spawn("s3://bucket/dir")
        left = AsyncMock(return_value=["dir/../outside.txt"])
        with patch("asanypath.s3.s3_delete_tree", new=left), caplog.at_level("WARNING"):
            await p.rmdir(recursive=True)
        assert "'dir/../outside.txt'" in caplog.text

    async def test_rmdir_recursive_raises_backend_errors(self):
        p = _make_s3()._spawn("s3://bucket/dir")
        failing = AsyncMock(side_effect=PermissionError("denied"))
        with patch("asanypath.s3.s3_delete_tree", new=failing), pytest.raises(PermissionError):
            await p.rmdir(recursive=True)

    async def test_rmdir_recursive_at_service_root_covers_every_bucket(self):
        root = _make_s3()._spawn("s3://")
        containers = AsyncMock(return_value=["s3://alpha", "s3://beta"])
        native = AsyncMock(return_value=[])
        with (
            patch.object(S3Path, "_list_containers", new=containers),
            patch("asanypath.s3.s3_delete_tree", new=native),
        ):
            await root.rmdir(recursive=True)
        assert sorted(c.kwargs["bucket"] for c in native.await_args_list) == ["alpha", "beta"]
        assert {c.kwargs["prefix"] for c in native.await_args_list} == {""}

    async def test_open_no_upload_on_exception(self, cloud_path):
        mock_write = AsyncMock()
        with (
            patch.object(type(cloud_path), "write_bytes", new=mock_write),
            pytest.raises(ValueError),
        ):
            async with cloud_path.open("wb") as f:
                f.write(b"partial")
                raise ValueError("abort")
        mock_write.assert_not_awaited()

    def test_open_read_sync(self, cloud_path):
        content = b"sync read"
        with patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=content)):
            with cloud_path.open("rb") as f:
                assert f.read() == content

    def test_open_write_sync(self, cloud_path):
        mock_write = AsyncMock()
        with patch.object(type(cloud_path), "write_bytes", new=mock_write):
            with cloud_path.open("wb") as f:
                f.write(b"sync write")
        mock_write.assert_awaited_once_with(b"sync write")

    async def test_open_seek_async(self, cloud_path):
        content = b"0123456789"
        with patch.object(type(cloud_path), "read_bytes", new=AsyncMock(return_value=content)):
            async with cloud_path.open("rb") as f:
                f.seek(5)
                assert f.read() == b"56789"


# ---------------------------------------------------------------------------
# Native server-side copy dispatch (same-backend uses native, else falls back)
# ---------------------------------------------------------------------------


def _s3(path: str) -> S3Path:
    return S3Path(
        path,
        endpoint_url="https://s3.amazonaws.com",
        aws_region="us-east-1",
        aws_access_key_id="AKID",
        aws_secret_access_key="SECRET",
    )


class TestServerSideCopy:
    async def test_same_backend_copy_uses_native(self):
        src, dst = _s3("s3://bucket/a.txt"), _s3("s3://bucket/b.txt")
        copy_fn = AsyncMock()
        with (
            patch.object(S3Path, "_copy_batch_fn", copy_fn),
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
            patch.object(
                S3Path, "read_bytes", new=AsyncMock(side_effect=AssertionError("no download"))
            ),
        ):
            result = await src.copy(dst)
        assert str(result) == "s3://bucket/b.txt"
        copy_fn.assert_awaited_once()
        assert copy_fn.call_args.kwargs["pairs"] == [("a.txt", "b.txt")]

    async def test_same_backend_copy_always_passes_options_json(self):
        """Native copy binding requires options_json; pass None when unset."""
        src, dst = _s3("s3://bucket/a.txt"), _s3("s3://bucket/b.txt")
        copy_fn = AsyncMock()
        with (
            patch.object(S3Path, "_copy_batch_fn", copy_fn),
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
        ):
            await src.copy(dst)
        assert "options_json" in copy_fn.call_args.kwargs
        assert copy_fn.call_args.kwargs["options_json"] is None

    async def test_same_backend_copy_passes_destination_options(self):
        src, dst = _s3("s3://bucket/a.txt"), _s3("s3://bucket/b.txt")
        copy_fn = AsyncMock()
        options = BackendOptions(headers={"x-amz-meta-source": "etl"})
        with (
            patch.object(S3Path, "_copy_batch_fn", copy_fn),
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
        ):
            await src.copy(dst, destination_backend_options=options)

        assert copy_fn.call_args.kwargs["options_json"] == msgspec.json.encode(options).decode()

    async def test_cross_bucket_copy_falls_back(self):
        src, dst = _s3("s3://bucket1/a.txt"), _s3("s3://bucket2/b.txt")
        copy_fn = AsyncMock()
        write = AsyncMock(return_value=4)
        with (
            patch.object(S3Path, "_copy_batch_fn", copy_fn),
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "read_bytes", new=AsyncMock(return_value=b"data")),
            patch.object(S3Path, "write_bytes", new=write),
        ):
            await src.copy(dst)
        copy_fn.assert_not_awaited()
        write.assert_awaited_once()

    async def test_cross_bucket_copy_passes_destination_options_to_write(self):
        src, dst = _s3("s3://bucket1/a.txt"), _s3("s3://bucket2/b.txt")
        options = BackendOptions(headers={"x-amz-meta-source": "etl"})
        write = AsyncMock(return_value=4)
        with (
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "read_bytes", new=AsyncMock(return_value=b"data")),
            patch.object(S3Path, "write_bytes", new=write),
        ):
            await src.copy(dst, destination_backend_options=options)

        write.assert_awaited_once_with(b"data", backend_options=options)

    async def test_copy_rejects_destination_options_for_local_destination(self, tmp_path):
        src = _s3("s3://bucket/a.txt")
        with pytest.raises(ValueError, match="cloud destination"):
            await src.copy(
                tmp_path / "b.txt",
                atomic=True,
                destination_backend_options=BackendOptions(headers={"x-meta": "value"}),
            )

    async def test_rename_uses_native(self):
        src = _s3("s3://bucket/a.txt")
        copy_fn = AsyncMock()
        with (
            patch.object(S3Path, "_copy_batch_fn", copy_fn),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "unlink", new=AsyncMock()),
            patch.object(
                S3Path, "read_bytes", new=AsyncMock(side_effect=AssertionError("no download"))
            ),
        ):
            result = await src.rename("s3://bucket/b.txt")
        assert str(result) == "s3://bucket/b.txt"
        copy_fn.assert_awaited_once()

    async def test_atomic_same_backend_allowed(self):
        src, dst = _s3("s3://bucket/a.txt"), _s3("s3://bucket/b.txt")
        copy_fn = AsyncMock()
        with (
            patch.object(S3Path, "_copy_batch_fn", copy_fn),
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
        ):
            await src.copy(dst, atomic=True)
        copy_fn.assert_awaited_once()

    async def test_atomic_cross_bucket_raises(self):
        src, dst = _s3("s3://bucket1/a.txt"), _s3("s3://bucket2/b.txt")
        with pytest.raises(NotImplementedError, match="atomic"):
            await src.copy(dst, atomic=True)

    async def test_chunk_size_cross_backend_controls_reads_and_uploads(self):
        src, dst = _s3("s3://bucket1/a.txt"), _s3("s3://bucket2/b.txt")
        with (
            patch.object(S3Path, "is_dir", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "is_file", new=AsyncMock(return_value=False)),
            patch.object(S3Path, "_range_read", new=AsyncMock(return_value=b"data")) as read,
            patch.object(S3Path, "write_bytes", new=AsyncMock(return_value=4)),
        ):
            await src.copy(dst, chunk_size=1024)
        read.assert_awaited_once_with(0, 1023)
