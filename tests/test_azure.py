# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Tests for AzurePath implementation."""

from __future__ import annotations

import base64
import hmac
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, quote, urlsplit

import asanypath_native as native
import msgspec
import pytest

from asanypath import AccessGrant, AccessPolicyPatch
from asanypath.azure import AzurePath
from tests.conftest import classtest_factory

testbase = classtest_factory("_TestAzurePath", AzurePath)


def _rows(*uris: str, dirs: tuple[str, ...] = ()) -> list[tuple]:
    """Native list rows: (uri, is_dir, size, modified)."""
    return [(u, u in dirs, None, None) for u in uris]


def _make_azure_path(
    path: str = "az://container/blob/file.txt",
    account_name: str = "devstoreaccount1",
    account_key: str = (
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    ),
    endpoint_url: str = "https://devstoreaccount1.blob.core.windows.net",
    **kwargs,
) -> AzurePath:
    """Return an AzurePath with test credentials."""
    defaults = dict(
        account_name=account_name,
        account_key=account_key,
        endpoint_url=endpoint_url,
    )
    defaults.update(kwargs)
    return AzurePath(path, **defaults)


def _assert_azure_signature(method, target, headers):
    headers = {name.lower(): value for name, value in headers.items()}
    url = urlsplit(target)
    resource = "/account" + url.path
    for name, values in sorted(parse_qs(url.query, keep_blank_values=True).items()):
        resource += f"\n{name.lower()}:{','.join(sorted(values))}"
    canonical_headers = "\n".join(
        f"{name}:{value}" for name, value in sorted(headers.items()) if name.startswith("x-ms-")
    )
    length = headers.get("content-length", "")
    fields = [
        method,
        "",
        "",
        "" if length == "0" else length,
        "",
        headers.get("content-type", ""),
        "",
        "",
        "",
        "",
        "",
        "",
        canonical_headers,
        resource,
    ]
    signature = base64.b64encode(hmac.digest(b"test-key", "\n".join(fields).encode(), "sha256"))
    assert headers["authorization"] == "SharedKey account:" + signature.decode()


@pytest.mark.parametrize(
    "key",
    ["dir/plain.txt", "dir/a b.txt", "dir/caf\u00e9.txt", "dir/a?#%+\\b.txt", "dir//%2F.txt"],
)
@pytest.mark.parametrize("sas", [False, True], ids=["shared-key", "sas"])
async def test_native_azure_encodes_blob_paths(recording_http_server, key, sas):
    endpoint, seen = recording_http_server
    sas_token = "sv=2023-11-03&sig=test%2B%2F%3D" if sas else None
    kwargs = dict(
        endpoint=endpoint,
        container="container",
        account_name="account",
        account_key=None if sas else base64.b64encode(b"test-key").decode(),
        sas_token=sas_token,
        use_h2=False,
    )
    assert await native.az_exists_batch(blob_paths=[key], **kwargs) == [True]
    await native.az_get_batch(blob_paths=[key], **kwargs)
    await native.az_put_batch(items=[(key, b"payload", "{}")], **kwargs)
    await native.az_copy_batch(pairs=[(key, "copy/" + key)], options_json=None, **kwargs)
    await native.az_put_block(blob=key, block_id="a+/=", data=b"block", **kwargs)
    await native.az_put_block_list(blob=key, block_ids=["a+/="], **kwargs)
    await native.az_delete_batch(blob_paths=[key], **kwargs)

    expected_path = "/service/container/" + quote(key, safe="/")
    assert [entry[0] for entry in seen] == ["HEAD", "GET", "PUT", "PUT", "PUT", "PUT", "DELETE"]
    assert seen[2][3] == b"payload"
    assert seen[4][3] == b"block"
    for index, (method, target, headers, _) in enumerate(seen):
        expected = (
            "/service/container/copy/" + quote(key, safe="/") if index == 3 else expected_path
        )
        assert urlsplit(target).path == expected
        if sas:
            assert "sig=test%2B%2F%3D" in urlsplit(target).query
        else:
            _assert_azure_signature(method, target, headers)
    copy_headers = {name.lower(): value for name, value in seen[3][2].items()}
    assert copy_headers["x-ms-copy-source"] == (
        endpoint + "/container/" + quote(key, safe="/") + ("?" + sas_token if sas else "")
    )
    assert parse_qs(urlsplit(seen[4][1]).query)["blockid"] == ["a+/="]


@pytest.mark.parametrize("key", ["dir/a b.txt", "dir/caf\u00e9?#%2F.txt"])
def test_native_azure_presign_encodes_blob_path(key):
    url = native.az_presign(
        endpoint="https://azure.example.test/service",
        container="container",
        blob_path=key,
        account_name="account",
        account_key=base64.b64encode(b"test-key").decode(),
        sas_token=None,
        method="GET",
        expires=3600,
    )
    parsed = urlsplit(url)
    assert parsed.path == "/service/container/" + quote(key, safe="/")
    assert not parsed.fragment
    query = {name: values[0] for name, values in parse_qs(parsed.query).items()}
    to_sign = (
        f"{query['sp']}\n{query['st']}\n{query['se']}\n/blob/account/container/{key}"
        f"\n\n\n\n{query['sv']}\nb\n\n\n\n\n\n\n"
    )
    expected = base64.b64encode(hmac.digest(b"test-key", to_sign.encode(), "sha256")).decode()
    assert query["sig"] == expected


class TestAzurePath(testbase):
    """Test the AzurePath implementation."""

    __test__ = True

    @pytest.fixture
    def p(self):
        """Fixture for a sample Azure path."""
        return _make_azure_path()

    async def test_checksums(self, p):
        headers = {"Content-MD5": "abc123base64=="}
        mock_batcher = MagicMock()
        mock_batcher.head = AsyncMock(return_value=headers)
        with (
            patch.object(AzurePath, "_get_batcher", return_value=mock_batcher),
            patch("asanypath.azure.az_is_dir", new=AsyncMock(return_value=False)),
        ):
            result = await p.checksums()
        assert result == {"md5": "abc123base64=="}

    @pytest.mark.parametrize("as_json", [False, True], ids=["mapping", "json"])
    async def test_get_access_policy_decodes_container_acl(self, p, as_json):
        native_acl = {
            "public_access": "blob",
            "signed_identifiers": [
                {"id": "report-readers", "permissions": "r", "expiry": "2026-12-31T00:00:00Z"}
            ],
        }
        response = msgspec.json.encode(native_acl).decode() if as_json else native_acl
        with patch(
            "asanypath.azure.az_get_container_acl", new=AsyncMock(return_value=response)
        ) as mock:
            policy = await p.get_access_policy()

        mock.assert_awaited_once_with(**p._native_kwargs)
        assert policy.grants == (AccessGrant("everyone", frozenset({"read"})),)
        assert policy.provider == {"azure_container_acl": native_acl}

    async def test_get_access_policy_rejects_malformed_native_acl(self, p):
        with patch("asanypath.azure.az_get_container_acl", new=AsyncMock(return_value=[])):
            with pytest.raises(TypeError, match="must be a mapping"):
                await p.get_access_policy()

    async def test_update_access_policy_replaces_native_acl(self, p):
        native_acl = {
            "public_access": "blob",
            "signed_identifiers": [
                {"id": "report-readers", "permissions": "r", "expiry": "2026-12-31T00:00:00Z"}
            ],
        }
        policy_patch = AccessPolicyPatch(provider={"azure_container_acl": native_acl})
        with patch("asanypath.azure.az_put_container_acl", new=AsyncMock()) as mock:
            await p.update_access_policy(policy_patch)

        mock.assert_awaited_once_with(
            acl_json=msgspec.json.encode(native_acl).decode(), **p._native_kwargs
        )

    @pytest.mark.parametrize(
        "return_value,expected",
        [(True, True), (False, False)],
        ids=["true", "false"],
    )
    async def test_is_dir(self, return_value, expected):
        d = _make_azure_path("az://container/blob")
        with patch("asanypath.azure.az_is_dir", new=AsyncMock(return_value=return_value)):
            assert await d.is_dir() is expected

    async def test_iterdir(self):
        d = _make_azure_path("az://container/blob")
        mock_batcher = MagicMock()
        mock_batcher.list = AsyncMock(
            return_value=_rows(
                "az://container/blob/file.txt",
                "az://container/blob/other.txt",
            )
        )
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            results = [x async for x in d.iterdir(fresh=True)]
        assert any(str(x) == "az://container/blob/file.txt" for x in results)
        assert any(str(x) == "az://container/blob/other.txt" for x in results)
        assert all(isinstance(x, AzurePath) for x in results)

    async def test_iterdir_raises_not_a_directory(self):
        d = _make_azure_path("az://container/nodir")
        mock_batcher = MagicMock()
        mock_batcher.list = AsyncMock(side_effect=FileNotFoundError(2, ""))
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            with pytest.raises(NotADirectoryError):
                async for _ in d.iterdir(fresh=True):
                    pass

    async def test_list_containers_at_root(self):
        root = _make_azure_path("az://")
        with patch(
            "asanypath.azure.az_list_containers",
            new=AsyncMock(return_value=["alpha", "beta"]),
        ):
            assert await root._list_containers() == ["az://alpha", "az://beta"]

    async def test_list_containers_none_when_container_set(self, p):
        with patch("asanypath.azure.az_list_containers", new=AsyncMock()) as mock:
            assert await p._list_containers() is None
        mock.assert_not_called()

    async def test_iterdir_lists_containers_at_root(self):
        root = _make_azure_path("az://")
        with patch(
            "asanypath.azure.az_list_containers",
            new=AsyncMock(return_value=["alpha", "beta"]),
        ):
            results = [str(x) async for x in root.iterdir(fresh=True)]
        assert results == ["az://alpha", "az://beta"]

    async def test_read_bytes(self, p):
        data = b"\xde\xad\xbe\xef"
        mock_batcher = MagicMock()
        mock_batcher.get = AsyncMock(return_value=data)
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            assert await p.read_bytes() == data

    async def test_read_text(self, p):
        mock_batcher = MagicMock()
        mock_batcher.get = AsyncMock(return_value=b"hello")
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            assert await p.read_text() == "hello"

    async def test_write_bytes(self, p):
        mock_batcher = MagicMock()
        mock_batcher.put = AsyncMock(return_value=None)
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            result = await p.write_bytes(b"data")
        assert result == 4

    async def test_write_text(self, p):
        with patch.object(p, "write_bytes", new=AsyncMock(return_value=5)):
            result = await p.write_text("hello")
        assert result == 5

    @pytest.mark.parametrize(
        "side_effect,missing_ok",
        [
            (None, False),
            (FileNotFoundError(2, ""), True),
        ],
        ids=["success", "missing_ok"],
    )
    async def test_unlink(self, p, side_effect, missing_ok):
        mock_batcher = MagicMock()
        mock_batcher.delete = AsyncMock(return_value=None)
        if side_effect:
            mock_batcher.delete = AsyncMock(side_effect=side_effect)
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            await p.unlink(missing_ok=missing_ok)

    @pytest.mark.parametrize(
        "exist_ok,exists_val,should_raise",
        [
            (True, False, False),
            (False, True, True),
        ],
        ids=["success", "raises_when_exists"],
    )
    async def test_touch(self, p, exist_ok, exists_val, should_raise):
        with (
            patch.object(p, "write_bytes", new=AsyncMock(return_value=0)),
            patch.object(p, "exists", new=AsyncMock(return_value=exists_val)),
        ):
            if should_raise:
                with pytest.raises(FileExistsError):
                    await p.touch(exist_ok=exist_ok)
            else:
                await p.touch(exist_ok=exist_ok)

    async def test_rename(self, p):
        dest_str = "az://container/blob/renamed.txt"
        copy_fn = AsyncMock()
        with (
            patch.object(AzurePath, "_copy_batch_fn", copy_fn),
            patch.object(AzurePath, "exists", new=AsyncMock(return_value=False)),
            patch.object(p, "unlink", new=AsyncMock()),
        ):
            result = await p.rename(dest_str)
        assert str(result) == dest_str
        copy_fn.assert_awaited_once()

    async def test_replace(self, p):
        dest_str = "az://container/blob/replaced.txt"
        copy_fn = AsyncMock()
        with (
            patch.object(AzurePath, "_copy_batch_fn", copy_fn),
            patch.object(AzurePath, "exists", new=AsyncMock(return_value=False)),
            patch.object(p, "unlink", new=AsyncMock()),
        ):
            result = await p.replace(dest_str)
        assert str(result) == dest_str
        copy_fn.assert_awaited_once()

    async def test_stat(self, p):
        headers = {
            "Content-Length": "1234",
            "Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT",
        }
        mock_batcher = MagicMock()
        mock_batcher.head = AsyncMock(return_value=headers)
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            result = await p.stat()
            assert result.st_size == 1234
            assert result.st_mtime is not None

    async def test_mkdir(self, p):
        # mkdir is a no-op for Azure
        await p.mkdir()

    async def test_rmdir(self, p):
        # Non-recursive rmdir on non-empty dir raises OSError
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = _rows(f"{p}/child.txt")
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            with pytest.raises(OSError, match="not empty"):
                await p.rmdir()

    async def test_glob(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = _rows(f"{p.parent}/file.txt", f"{p.parent}/other.md")
        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            results = [c async for c in p.parent.glob("*.txt")]
        assert len(results) == 1

    async def test_rglob(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = _rows(f"{p.parent}/file.txt")
        mock_batcher.exists.return_value = False
        with (
            patch.object(AzurePath, "_get_batcher", return_value=mock_batcher),
            patch("asanypath.azure.az_is_dir", new=AsyncMock(return_value=False)),
        ):
            results = [c async for c in p.parent.rglob("*.txt")]
        assert len(results) == 1

    async def test_open(self, p):
        cf = p.open()
        assert hasattr(cf, "__aenter__")
        assert hasattr(cf, "__enter__")

    async def test_walk(self):
        root = _make_azure_path("az://container/root")

        mock_batcher = MagicMock()

        async def _list_side_effect(item, **kwargs):
            if item == "root":
                return _rows(
                    "az://container/root/file.txt",
                    "az://container/root/sub",
                    dirs=("az://container/root/sub",),
                )
            elif item == "root/sub":
                return _rows("az://container/root/sub/deep.txt")
            return []

        mock_batcher.list = _list_side_effect

        with patch.object(AzurePath, "_get_batcher", return_value=mock_batcher):
            entries = [(r, d[:], f[:]) async for r, d, f in root.walk()]

        assert entries[0][0] == root
        assert "sub" in entries[0][1]
        assert "file.txt" in entries[0][2]
        assert any(str(e[0]) == "az://container/root/sub" for e in entries[1:])
        assert any("deep.txt" in e[2] for e in entries[1:])


# ---------------------------------------------------------------------------
# Unit tests for init / properties
# ---------------------------------------------------------------------------


def test_protocol():
    p = _make_azure_path()
    assert p.protocol == "az"


def test_container_extracted():
    p = _make_azure_path()
    assert p._container == "container"


def test_blob_path_extracted():
    p = _make_azure_path()
    assert p._blob_path == "blob/file.txt"


def test_account_name_from_env():
    import os

    os.environ["AZURE_STORAGE_ACCOUNT"] = "envaccount"
    try:
        p = AzurePath(
            "az://container/blob.txt",
            account_key="key",
            endpoint_url="http://localhost:10000",
        )
        assert p._account_name == "envaccount"
    finally:
        del os.environ["AZURE_STORAGE_ACCOUNT"]


def test_endpoint_url_stored():
    p = _make_azure_path(endpoint_url="http://localhost:10000/devstoreaccount1")
    assert p._endpoint_url == "http://localhost:10000/devstoreaccount1"


def test_connection_string_populates_account_and_endpoint():
    cs = (
        "DefaultEndpointsProtocol=https;AccountName=acct;"
        "AccountKey=S0VZ==;EndpointSuffix=core.windows.net"
    )
    env = {"AZURE_STORAGE_CONNECTION_STRING": cs}
    with patch("asanypath.azure.getenv", side_effect=lambda k, d=None: env.get(k, d)):
        AzurePath._env_config = None
        try:
            p = AzurePath("az://container/blob.txt")
            assert p._account_name == "acct"
            assert p._account_key == "S0VZ=="
            assert p._endpoint_url == "https://acct.blob.core.windows.net"
        finally:
            AzurePath._env_config = None


def test_connection_string_blob_endpoint_and_sas():
    cs = (
        "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
        "SharedAccessSignature=sv=2023-11-03&sig=abc"
    )
    env = {"AZURE_STORAGE_CONNECTION_STRING": cs}
    with patch("asanypath.azure.getenv", side_effect=lambda k, d=None: env.get(k, d)):
        AzurePath._env_config = None
        try:
            p = AzurePath("az://container/blob.txt")
            assert p._endpoint_url == "http://127.0.0.1:10000/devstoreaccount1"
            assert p._sas_token == "sv=2023-11-03&sig=abc"
        finally:
            AzurePath._env_config = None


def test_explicit_env_overrides_connection_string():
    env = {
        "AZURE_STORAGE_CONNECTION_STRING": "AccountName=fromcs;AccountKey=CS==",
        "AZURE_STORAGE_ACCOUNT": "fromenv",
    }
    with patch("asanypath.azure.getenv", side_effect=lambda k, d=None: env.get(k, d)):
        AzurePath._env_config = None
        try:
            p = AzurePath("az://container/blob.txt")
            assert p._account_name == "fromenv"
        finally:
            AzurePath._env_config = None


# ---------------------------------------------------------------------------
# AzurePath presign
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_presign_with_account_key():
    p = _make_azure_path("az://container/blob/file.txt")
    url = await p.presign(expires=3600)
    assert "container/blob/file.txt" in url
    assert "sv=" in url
    assert "sr=b" in url
    assert "sp=r" in url
    assert "sig=" in url
    assert "st=" in url
    assert "se=" in url


@pytest.mark.asyncio
async def test_presign_never_returns_the_configured_sas():
    p = _make_azure_path(
        "az://container/blob/file.txt",
        account_key=None,
        sas_token="sv=2023-11-03&sr=c&sp=rwdl&sig=abc123",
    )
    with pytest.raises(ValueError, match="SAS token is a credential") as excinfo:
        await p.presign(expires=60)
    assert "abc123" not in str(excinfo.value)


@pytest.mark.asyncio
async def test_presign_prefers_account_key_over_configured_sas():
    p = _make_azure_path("az://container/blob/file.txt", sas_token="sv=x&sp=rwdl&sig=abc123")
    url = await p.presign(expires=60, method="GET")
    assert "abc123" not in url
    assert "sr=b" in url and "sp=r" in url


@pytest.mark.asyncio
async def test_presign_no_credentials_raises(monkeypatch):
    monkeypatch.delenv("AZURE_STORAGE_ACCOUNT", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_KEY", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_SAS_TOKEN", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_CONNECTION_STRING", raising=False)
    p = _make_azure_path("az://container/blob/file.txt", account_key=None)
    with pytest.raises(ValueError, match="presign requires"):
        await p.presign()


@pytest.mark.asyncio
async def test_open_write_small_uses_single_put():
    p = _make_azure_path("az://container/small.bin")
    mock_write = AsyncMock()
    block = AsyncMock()
    with (
        patch.object(type(p), "write_bytes", new=mock_write),
        patch("asanypath.azure.az_put_block", new=block),
    ):
        async with p.open("wb") as f:
            f.write(b"small azure payload")
    mock_write.assert_awaited_once_with(b"small azure payload")
    block.assert_not_awaited()


@pytest.mark.asyncio
async def test_open_write_large_uses_block_blob():
    p = _make_azure_path("az://container/big.bin")
    part = AzurePath._MULTIPART_PART_SIZE
    payload = b"A" * part + b"B" * part + b"C" * 55
    staged: list[tuple[str, bytes]] = []
    committed: dict = {}

    async def put_block(*, block_id, data, **kwargs):
        staged.append((block_id, data))

    async def put_block_list(*, block_ids, **kwargs):
        committed["ids"] = block_ids

    with (
        patch("asanypath.azure.az_put_block", new=put_block),
        patch("asanypath.azure.az_put_block_list", new=put_block_list),
    ):
        async with p.open("wb") as f:
            f.write(payload)

    assert b"".join(d for _, d in staged) == payload  # blocks reassemble intact
    assert committed["ids"] == [bid for bid, _ in staged]  # committed in order
    assert len(set(len(bid) for bid in committed["ids"])) == 1  # equal-length ids
