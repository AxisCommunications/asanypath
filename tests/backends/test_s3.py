# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

from __future__ import annotations

import hashlib
import hmac
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, quote, unquote, urlsplit
from xml.sax.saxutils import escape

import asanypath_native as native
import msgspec
import pytest
from click.testing import CliRunner

from asanypath import AccessGrant, AccessPolicyPatch, AuthenticationError
from asanypath.cli import cli
from asanypath.local import SyncPath
from asanypath.s3 import S3Path
from tests.conftest import classtest_factory
from tests.helpers import make_s3path as _make_s3path

testbase = classtest_factory("_TestS3Path", S3Path, covered=frozenset({"rename", "replace"}))


def s3_path(bucket="mybucket", folder="nested", file="file.txt"):
    return f"s3://{bucket}/{folder}/{file}"


@pytest.fixture
def s3_wire_server():
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def respond(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            seen.append((self.command, self.path, dict(self.headers), body))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_HEAD(self):
            self.respond()

        def do_PUT(self):
            self.respond()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/service", seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture
def s3_status_server():
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_HEAD(self):
            seen.append(self.path)
            self.send_response(int(self.path.rsplit("/", 1)[-1]))
            self.send_header("Content-Length", "0")
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture
def s3_prefix_server():
    objects = {
        "webdataset/jenkins/0.0.3/": b"",
        "webdataset/jenkins/0.0.3/sub/data.txt": b"data",
        "only-marker/": b"",
        "amp&dir/child.txt": b"amp",
        "paged/": b"",
        "paged/child.txt": b"page",
    }

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def respond(self, status, body=b""):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_HEAD(self):
            key = unquote(urlsplit(self.path).path.removeprefix("/bucket/"))
            self.respond(200, objects[key]) if key in objects else self.respond(404)

        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query, keep_blank_values=True)
            if "list-type" not in query:
                key = unquote(url.path.removeprefix("/bucket/"))
                self.respond(200, objects[key]) if key in objects else self.respond(404)
                return
            prefix = query.get("prefix", [""])[0]
            entries = {}
            for key, data in objects.items():
                if not key.startswith(prefix):
                    continue
                relative = key[len(prefix) :]
                if "/" in relative:
                    child = prefix + relative.split("/", 1)[0] + "/"
                    entries[child] = (
                        f"<CommonPrefixes><Prefix>{escape(child)}</Prefix></CommonPrefixes>"
                    )
                else:
                    entries[key] = (
                        f"<Contents><Key>{escape(key)}</Key><Size>{len(data)}</Size></Contents>"
                    )
            limit = int(query.get("max-keys", ["1000"])[0])
            keys = sorted(entries)
            continuation = query.get("continuation-token", [None])[0]
            if prefix == "paged/":
                limit = 1
                if continuation:
                    keys = keys[1:]
            body = "<ListBucketResult>" + "".join(entries[key] for key in keys[:limit])
            if len(keys) > limit:
                body += "<NextContinuationToken>next</NextContinuationToken>"
            body += "</ListBucketResult>"
            self.respond(200, body.encode())

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.parametrize(
    "key,expected",
    [
        ("webdataset/jenkins/0.0.3", True),
        ("only-marker", False),
        ("amp&dir", True),
        ("paged", True),
        ("missing", False),
    ],
)
async def test_s3_is_dir_with_markers_and_escaped_keys(s3_prefix_server, key, expected):
    path = _make_s3path(f"s3://bucket/{key}", endpoint_url=s3_prefix_server)
    assert await path.is_dir() is expected


@pytest.mark.parametrize("command", ["cp", "sync"])
def test_recursive_cli_copies_s3_prefix_with_marker(
    s3_prefix_server, tmp_path, monkeypatch, command
):
    import asanypath.cli as cli_module

    original_make_path = cli_module._make_path

    def make_path(path, kwargs, side):
        if path.startswith("s3://"):
            return _make_s3path(path, endpoint_url=s3_prefix_server)
        return original_make_path(path, kwargs, side)

    monkeypatch.setattr(cli_module, "_make_path", make_path)
    source = "s3://bucket/webdataset/jenkins"
    destination = tmp_path / "destination"
    args = (
        [command, "-vvr", source, str(destination)]
        if command == "cp"
        else [command, source, str(destination)]
    )
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert (destination / "0.0.3" / "sub" / "data.txt").read_bytes() == b"data"


@pytest.mark.parametrize(
    "status,expected",
    [
        (200, True),
        (404, False),
        (401, AuthenticationError),
        (403, PermissionError),
        (400, RuntimeError),
        (500, RuntimeError),
    ],
)
async def test_s3_is_file_distinguishes_missing_from_errors(s3_status_server, status, expected):
    endpoint, seen = s3_status_server
    path = _make_s3path(f"s3://mybucket/{status}", endpoint_url=endpoint)

    if isinstance(expected, bool):
        assert await path.is_file() is expected
    else:
        with pytest.raises(expected):
            await path.is_file()
    assert seen == [f"/mybucket/{status}"]


@pytest.mark.parametrize(
    "status,error",
    [(401, AuthenticationError), (403, PermissionError), (400, RuntimeError), (500, RuntimeError)],
)
async def test_s3_rename_does_not_copy_or_delete_after_destination_error(
    s3_status_server, status, error
):
    endpoint, seen = s3_status_server
    src = _make_s3path("s3://mybucket/source", endpoint_url=endpoint)
    copy = AsyncMock()
    unlink = AsyncMock()
    with (
        patch.object(S3Path, "_copy_batch_fn", copy),
        patch.object(src, "unlink", unlink),
        pytest.raises(error),
    ):
        await src.rename(f"s3://mybucket/{status}", force=True)
    assert seen == [f"/mybucket/{status}"]
    copy.assert_not_awaited()
    unlink.assert_not_awaited()


def _assert_s3_signature(method, path, headers):
    headers = {name.lower(): value for name, value in headers.items()}
    algorithm, authorization = headers["authorization"].split(" ", 1)
    fields = dict(field.split("=", 1) for field in authorization.split(", "))
    scope = fields["Credential"].split("/", 1)[1]
    signed_headers = fields["SignedHeaders"]
    canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in signed_headers.split(";"))
    canonical = f"{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\nUNSIGNED-PAYLOAD"
    to_sign = (
        f"{algorithm}\n{headers['x-amz-date']}\n{scope}\n"
        f"{hashlib.sha256(canonical.encode()).hexdigest()}"
    )
    signing_key = b"AWS4test-secret"
    for component in scope.split("/"):
        signing_key = hmac.digest(signing_key, component.encode(), "sha256")
    assert fields["Signature"] == hmac.new(signing_key, to_sign.encode(), "sha256").hexdigest()


@pytest.mark.parametrize(
    "key",
    ["dir/plain.txt", "dir/a b.txt", "dir/caf\u00e9.txt", "dir/a?#%+\\b.txt", "dir//%2F.txt"],
)
async def test_native_s3_encodes_keys_before_signing(s3_wire_server, key):
    endpoint, seen = s3_wire_server
    kwargs = dict(
        endpoint=endpoint,
        bucket="bucket",
        region="us-east-1",
        access_key="test-key",
        secret_key="test-secret",
        session_token=None,
        use_h2=False,
    )
    assert await native.s3_exists_batch(keys=[key], **kwargs) == [True]
    await native.s3_put_batch(items=[(key, b"payload", "{}")], **kwargs)
    await native.s3_copy_batch(pairs=[(key, key)], options_json=None, **kwargs)

    expected_path = "/service/bucket/" + quote(key, safe="/")
    assert [entry[0] for entry in seen] == ["HEAD", "PUT", "PUT"]
    assert seen[1][3] == b"payload"
    for method, path, headers, _ in seen:
        assert path == expected_path
        _assert_s3_signature(method, path, headers)
    assert {k.lower(): v for k, v in seen[2][2].items()}["x-amz-copy-source"] == (
        "/bucket/" + quote(key, safe="/")
    )


@pytest.mark.parametrize(
    "endpoint,token",
    [("http://invalid host", None), ("http://127.0.0.1:9", "invalid\ntoken")],
)
async def test_native_s3_invalid_requests_raise_without_panicking(endpoint, token):
    with pytest.raises(RuntimeError, match="S3 build request:"):
        await native.s3_exists_batch(
            endpoint=endpoint,
            bucket="bucket",
            keys=["key"],
            region="us-east-1",
            access_key="test-key",
            secret_key="test-secret",
            session_token=token,
            use_h2=False,
        )


def test_native_s3_presign_encodes_key():
    url = native.s3_presign(
        endpoint="https://s3.example.test",
        bucket="bucket",
        key="dir/a b?#%2F\u00e9.txt",
        region="us-east-1",
        access_key="test-key",
        secret_key="test-secret",
        session_token=None,
        method="GET",
        expires=3600,
    )
    assert urlsplit(url).path == "/bucket/dir/a%20b%3F%23%252F%C3%A9.txt"
    assert not urlsplit(url).fragment


def test_recursive_local_copy_with_spaces_on_wire(s3_wire_server, tmp_path):
    endpoint, seen = s3_wire_server
    source = tmp_path / "source"
    source.mkdir()
    (source / "a b.txt").write_bytes(b"payload")
    destination = _make_s3path(
        "s3://bucket/media",
        endpoint_url=endpoint,
        aws_access_key_id="test-key",
        aws_secret_access_key="test-secret",
    )

    SyncPath(source).copy(destination, recursive=True, force=True)

    assert any(method == "HEAD" for method, _, _, _ in seen)
    assert [body for method, _, _, body in seen if method == "PUT"] == [b"payload"]
    for method, path, headers, _ in seen:
        assert path == "/service/bucket/media/a%20b.txt"
        _assert_s3_signature(method, path, headers)


class TestS3Path(testbase):
    __test__ = True

    @pytest.fixture
    def p(self):
        return _make_s3path(s3_path())

    # --- Async I/O tests (alphabetical) ---

    async def test_checksums(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.head.return_value = {"ETag": '"abc123"'}
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            result = await p.checksums()
        assert result == {"md5": "abc123"}

    @pytest.mark.parametrize("as_json", [False, True], ids=["mapping", "json"])
    async def test_get_access_policy_decodes_native_acl(self, p, as_json):
        native_acl = {
            "owner": "owner-id",
            "grants": [
                {"principal": "canonical-user:reader-id", "permission": "READ"},
                {"principal": "uri:AllUsers", "permission": "READ_ACP"},
            ],
        }
        response = msgspec.json.encode(native_acl).decode() if as_json else native_acl
        with patch("asanypath.s3.s3_get_acl", new=AsyncMock(return_value=response)) as mock:
            policy = await p.get_access_policy()

        mock.assert_awaited_once_with(key="nested/file.txt", **p._native_kwargs)
        assert policy.owner == "owner-id"
        assert policy.grants == (AccessGrant("canonical-user:reader-id", frozenset({"read"})),)
        assert policy.provider == {"s3_acl": native_acl}

    async def test_get_access_policy_rejects_malformed_native_acl(self, p):
        with patch("asanypath.s3.s3_get_acl", new=AsyncMock(return_value=[])):
            with pytest.raises(TypeError, match="must be a mapping"):
                await p.get_access_policy()

    async def test_update_access_policy_replaces_native_acl(self, p):
        native_acl = {
            "owner": "owner-id",
            "grants": [{"principal": "canonical-user:reader-id", "permission": "READ"}],
        }
        policy_patch = AccessPolicyPatch(provider={"s3_acl": native_acl})
        with patch("asanypath.s3.s3_put_acl", new=AsyncMock()) as mock:
            await p.update_access_policy(policy_patch)

        mock.assert_awaited_once_with(
            key="nested/file.txt",
            acl_json=msgspec.json.encode(native_acl).decode(),
            **p._native_kwargs,
        )

    async def test_glob(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = _rows(
            "s3://mybucket/nested/file.txt",
            "s3://mybucket/nested/other.md",
        )
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            results = [c async for c in p.parent.glob("*.txt")]
        assert len(results) == 1
        assert str(results[0]).endswith("file.txt")

    @pytest.mark.parametrize(
        "path,is_dir_result,expected",
        [
            ("s3://mybucket/nested", True, True),
            ("s3://mybucket/nested", False, False),
            (s3_path(), False, False),
        ],
        ids=["true_when_keys_on_prefix", "false_when_empty", "false_when_exact_key"],
    )
    async def test_is_dir(self, path, is_dir_result, expected):
        p = _make_s3path(path)
        with patch("asanypath.s3.s3_is_dir", new=AsyncMock(return_value=is_dir_result)):
            assert await p.is_dir() is expected

    @pytest.mark.parametrize(
        "dir_path,list_return,expected_strs",
        [
            (
                "s3://mybucket/nested",
                ["s3://mybucket/nested/file.txt", "s3://mybucket/nested/other.txt"],
                ["s3://mybucket/nested/file.txt", "s3://mybucket/nested/other.txt"],
            ),
            (
                "s3://mybucket/root",
                ["s3://mybucket/root/subdir"],
                ["s3://mybucket/root/subdir"],
            ),
            (
                "s3://mybucket/root",
                ["s3://mybucket/root/file.txt"],
                ["s3://mybucket/root/file.txt"],
            ),
            (
                "s3://mybucket/pg",
                ["s3://mybucket/pg/file1.txt", "s3://mybucket/pg/file2.txt"],
                ["s3://mybucket/pg/file1.txt", "s3://mybucket/pg/file2.txt"],
            ),
        ],
        ids=["basic", "prefixes", "excludes_self", "pagination"],
    )
    async def test_iterdir(self, dir_path, list_return, expected_strs):
        d = _make_s3path(dir_path)
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = _rows(*list_return)
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            results = [str(x) async for x in d.iterdir()]
        for expected in expected_strs:
            assert expected in results
        assert dir_path not in results or dir_path in expected_strs
        assert all(isinstance(x, S3Path) for x in [_make_s3path(r) for r in results])

    async def test_iterdir_raises_not_a_directory(self):
        d = _make_s3path("s3://mybucket/nodir")
        mock_batcher = AsyncMock()
        mock_batcher.list.side_effect = FileNotFoundError(2, "No such file")
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            with pytest.raises(NotADirectoryError):
                async for _ in d.iterdir():
                    pass

    async def test_list_containers_at_root(self):
        root = _make_s3path("s3://")
        with patch(
            "asanypath.s3.s3_list_buckets",
            new=AsyncMock(return_value=["alpha", "beta"]),
        ):
            assert await root._list_containers() == ["s3://alpha", "s3://beta"]

    async def test_list_containers_none_when_bucket_set(self, p):
        with patch("asanypath.s3.s3_list_buckets", new=AsyncMock()) as mock:
            assert await p._list_containers() is None
        mock.assert_not_called()

    async def test_iterdir_lists_buckets_at_root(self):
        root = _make_s3path("s3://")
        with patch(
            "asanypath.s3.s3_list_buckets",
            new=AsyncMock(return_value=["alpha", "beta"]),
        ):
            results = [str(x) async for x in root.iterdir()]
        assert results == ["s3://alpha", "s3://beta"]

    async def test_mkdir(self, p):
        # Cloud backends treat mkdir as a no-op (virtual prefixes)
        await p.mkdir()

    async def test_read_bytes(self, p):
        data = b"\xde\xad\xbe\xef"
        mock_batcher = AsyncMock()
        mock_batcher.get.return_value = data
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            assert await p.read_bytes() == data

    async def test_read_text(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.get.return_value = b"hello"
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            assert await p.read_text() == "hello"

    async def test_rglob(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = _rows("s3://mybucket/nested/file.txt")
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            results = [c async for c in p.parent.rglob("*.txt")]
        assert len(results) == 1

    async def test_stat(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.head.return_value = {
            "Content-Length": "1234",
            "Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT",
        }
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            result = await p.stat()
            assert result.st_size == 1234
            assert result.st_mtime is not None

    async def test_touch(self, p):
        with patch.object(p, "write_bytes", new=AsyncMock(return_value=0)):
            await p.touch()

    @pytest.mark.parametrize(
        "side_effect,missing_ok",
        [
            (None, False),
            (FileNotFoundError(2, "No such file"), True),
        ],
        ids=["success", "missing_ok"],
    )
    async def test_unlink(self, p, side_effect, missing_ok):
        mock_batcher = AsyncMock()
        mock_batcher.delete.return_value = None
        if side_effect:
            mock_batcher.delete.side_effect = side_effect
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            await p.unlink(missing_ok=missing_ok)

    async def test_walk(self):
        root = _make_s3path("s3://mybucket/root")
        mock_batcher = AsyncMock()
        mock_batcher.list.side_effect = [
            _rows(
                "s3://mybucket/root/file.txt",
                "s3://mybucket/root/sub",
                dirs=("s3://mybucket/root/sub",),
            ),
            _rows("s3://mybucket/root/sub/deep.txt"),
        ]
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            entries = [(root_p, dirs[:], files[:]) async for root_p, dirs, files in root.walk()]

        assert entries[0][0] == root
        assert "sub" in entries[0][1]
        assert "file.txt" in entries[0][2]
        assert entries[1][0] == _make_s3path("s3://mybucket/root/sub")
        assert "deep.txt" in entries[1][2]

    async def test_walk_top_down_false(self):
        root = _make_s3path("s3://mybucket/root")
        mock_batcher = AsyncMock()
        mock_batcher.list.side_effect = [
            _rows(
                "s3://mybucket/root/file.txt",
                "s3://mybucket/root/sub",
                dirs=("s3://mybucket/root/sub",),
            ),
            _rows("s3://mybucket/root/sub/deep.txt"),
        ]
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            roots = [root_p async for root_p, _, _ in root.walk(top_down=False)]
        # Bottom-up: deepest directory yielded before its parent.
        assert roots[0] == _make_s3path("s3://mybucket/root/sub")
        assert roots[-1] == root

    async def test_walk_on_error(self):
        root = _make_s3path("s3://mybucket/root")

        async def boom(self_inner, **kw):
            raise PermissionError("denied")

        seen = []
        with patch.object(S3Path, "_list_entries", boom):
            entries = [t async for t in root.walk(on_error=seen.append)]
        assert entries == []
        assert len(seen) == 1
        assert isinstance(seen[0], PermissionError)

    async def test_walk_empty_dir(self):
        d = _make_s3path("s3://mybucket/empty")
        mock_batcher = AsyncMock()
        mock_batcher.list.return_value = []
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            entries = [(root_p, dirs, files) async for root_p, dirs, files in d.walk()]

        assert len(entries) == 1
        assert entries[0][1] == []
        assert entries[0][2] == []

    async def test_write_bytes(self, p):
        mock_batcher = AsyncMock()
        mock_batcher.put.return_value = None
        with patch.object(S3Path, "_get_batcher", return_value=mock_batcher):
            result = await p.write_bytes(b"data")
        assert result == 4
        mock_batcher.put.assert_called_once()

    async def test_write_text(self, p):
        written = []

        async def _mock_write_bytes(data):
            written.append(data)
            return len(data)

        with patch.object(p, "write_bytes", side_effect=_mock_write_bytes):
            n = await p.write_text("hello")
        assert b"hello" in written
        assert n == len(b"hello")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _rows(*uris: str, dirs: tuple[str, ...] = ()) -> list[tuple]:
    """Native list rows: (uri, is_dir, size, modified)."""
    return [(u, u in dirs, None, None) for u in uris]


# ---------------------------------------------------------------------------
# S3Path initialisation
# ---------------------------------------------------------------------------


def test_protocol():
    p = _make_s3path("s3://bucket/key")
    assert p.protocol == "s3"


def test_bucket_stored():
    p = _make_s3path("s3://mybucket/some/key")
    assert p._bucket == "mybucket"


def test_auth_params_stored():
    p = _make_s3path(
        "s3://b/k",
        aws_region="eu-west-1",
        aws_access_key_id="KEYID",
        aws_secret_access_key="SECRET",
    )
    assert p._region == "eu-west-1"
    assert p._access_key == "KEYID"
    assert p._secret_key == "SECRET"


def test_path_join_via_truediv():
    p = _make_s3path("s3://bucket/prefix")
    child = p / "subdir/file.txt"
    assert str(child) == "s3://bucket/prefix/subdir/file.txt"


def test_spawn_inherits_credentials_and_rebinds_path():
    parent = _make_s3path(
        "s3://bucket/prefix",
        aws_region="eu-west-1",
        aws_access_key_id="KEYID",
        aws_secret_access_key="SECRET",
    )
    child = parent._spawn("s3://bucket/prefix/child.txt")
    full = _make_s3path(
        "s3://bucket/prefix/child.txt",
        aws_region="eu-west-1",
        aws_access_key_id="KEYID",
        aws_secret_access_key="SECRET",
    )
    assert isinstance(child, S3Path)
    assert str(child) == "s3://bucket/prefix/child.txt"
    assert child._item_path == full._item_path == "prefix/child.txt"
    assert child._native_kwargs == full._native_kwargs
    # Service-root listing yields a different bucket; _bind_path_attrs must refresh it.
    sibling = parent._spawn("s3://other-bucket/key")
    assert sibling._bucket == "other-bucket"
    assert sibling._item_path == "key"


@pytest.mark.asyncio
async def test_read_bytes_resolves_role_credentials():
    config = SimpleNamespace(
        endpoint_url=None,
        aws_region=None,
        aws_access_key_id=None,
        aws_secret_access_key=None,
        aws_session_token=None,
        profile=None,
    )
    batcher = AsyncMock()
    batcher.get.return_value = b"data"
    resolver = AsyncMock(
        return_value=("ROLEKEY", "ROLESECRET", "ROLETOKEN", "ap-southeast-1", None)
    )
    with (
        patch.object(S3Path, "_create_env_config", return_value=config),
        patch("asanypath.s3.s3_get_credentials", new=resolver),
        patch.object(S3Path, "_get_batcher", return_value=batcher),
    ):
        S3Path._env_config = None
        try:
            path = S3Path("s3://bucket/key")
            assert await path.read_bytes() == b"data"
        finally:
            S3Path._env_config = None

    resolver.assert_awaited_once_with(
        region_override=None,
        access_key=None,
        secret_key=None,
        session_token=None,
        profile=None,
    )
    batcher.get.assert_awaited_once_with(
        item="key",
        endpoint="https://s3.ap-southeast-1.amazonaws.com",
        bucket="bucket",
        region="ap-southeast-1",
        access_key="ROLEKEY",
        secret_key="ROLESECRET",
        session_token="ROLETOKEN",
    )


@pytest.mark.asyncio
async def test_profile_kwarg_is_forwarded_to_credential_resolver():
    resolver = AsyncMock(return_value=("KEY", "SECRET", None, "eu-west-1", None))
    with patch("asanypath.s3.s3_get_credentials", new=resolver):
        S3Path._env_config = None
        try:
            path = S3Path("s3://bucket/key", profile="prof")
            await path._get_native_kwargs()
            # Derived paths inherit the profile.
            await (path / "child")._get_native_kwargs()
        finally:
            S3Path._env_config = None
    assert resolver.await_count == 2
    assert all(c.kwargs["profile"] == "prof" for c in resolver.await_args_list)


@pytest.mark.parametrize(
    "region,aws_endpoint,expected",
    [
        ("us-east-1", None, "https://s3.amazonaws.com"),
        ("eu-west-1", None, "https://s3.eu-west-1.amazonaws.com"),
        ("cn-north-1", None, "https://s3.cn-north-1.amazonaws.com.cn"),
        ("eu-west-1", "https://s3.example.test", "https://s3.example.test"),
    ],
    ids=["us-east-1", "regional", "china", "configured-endpoint"],
)
@pytest.mark.asyncio
async def test_endpoint_from_aws_config(region, aws_endpoint, expected):
    config = SimpleNamespace(
        endpoint_url=None,
        aws_region=None,
        aws_access_key_id=None,
        aws_secret_access_key=None,
        aws_session_token=None,
        profile=None,
    )
    resolver = AsyncMock(return_value=("KEY", "SECRET", None, region, aws_endpoint))
    with (
        patch.object(S3Path, "_create_env_config", return_value=config),
        patch("asanypath.s3.s3_get_credentials", new=resolver),
    ):
        S3Path._env_config = None
        try:
            path = S3Path("s3://bucket/key")
            assert path.endpoint_url == "https://s3.amazonaws.com"
            resolver.assert_not_awaited()
            await path._get_native_kwargs()
            assert path.endpoint_url == expected
        finally:
            S3Path._env_config = None


# ---------------------------------------------------------------------------
# S3Path presign
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_presign_returns_url_with_signature():
    p = _make_s3path("s3://mybucket/path/to/file.txt")
    url = await p.presign(expires=3600)
    assert url.startswith("https://s3.amazonaws.com/mybucket/path/to/file.txt?")
    assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in url
    assert "X-Amz-Credential=" in url
    assert "X-Amz-Expires=3600" in url
    assert "X-Amz-Signature=" in url
    assert "X-Amz-SignedHeaders=host" in url


@pytest.mark.asyncio
async def test_presign_with_session_token():
    p = _make_s3path("s3://mybucket/key", aws_session_token="TOKENABC")
    url = await p.presign(expires=900)
    assert "X-Amz-Security-Token=TOKENABC" in url
    assert "X-Amz-Expires=900" in url


@pytest.mark.asyncio
async def test_presign_put_method():
    p = _make_s3path("s3://mybucket/upload.bin")
    url = await p.presign(method="PUT")
    assert "X-Amz-Signature=" in url


@pytest.mark.asyncio
async def test_presign_invalid_expires():
    p = _make_s3path("s3://mybucket/key")
    with pytest.raises(ValueError, match="between 1 and 604800"):
        await p.presign(expires=0)
    with pytest.raises(ValueError, match="between 1 and 604800"):
        await p.presign(expires=700000)


@pytest.mark.asyncio
async def test_open_write_small_uses_single_put():
    p = _make_s3path("s3://mybucket/small.bin")
    payload = b"small payload"
    mock_write = AsyncMock()
    create = AsyncMock()
    with (
        patch.object(type(p), "write_bytes", new=mock_write),
        patch("asanypath.s3.s3_create_multipart", new=create),
    ):
        async with p.open("wb") as f:
            f.write(payload)
    mock_write.assert_awaited_once_with(payload)
    create.assert_not_awaited()  # below threshold → no multipart


@pytest.mark.asyncio
async def test_open_write_large_uses_multipart():
    p = _make_s3path("s3://mybucket/big.bin")
    part = S3Path._MULTIPART_PART_SIZE
    payload = b"A" * part + b"B" * part + b"C" * 100  # two full parts + remainder
    received: list[tuple[int, bytes]] = []
    completed: dict = {}

    async def create(**kwargs):
        return "UPID"

    async def upload_part(*, part_number, data, **kwargs):
        received.append((part_number, data))
        return f'"etag{part_number}"'

    async def complete(*, upload_id, parts, **kwargs):
        completed["upload_id"] = upload_id
        completed["parts"] = parts

    abort = AsyncMock()
    with (
        patch("asanypath.s3.s3_create_multipart", new=create),
        patch("asanypath.s3.s3_upload_part", new=upload_part),
        patch("asanypath.s3.s3_complete_multipart", new=complete),
        patch("asanypath.s3.s3_abort_multipart", new=abort),
    ):
        async with p.open("wb") as f:
            f.write(payload)

    assert [n for n, _ in received] == [1, 2, 3]
    assert b"".join(d for _, d in received) == payload  # parts reassemble intact
    assert completed["upload_id"] == "UPID"
    assert completed["parts"] == [(1, '"etag1"'), (2, '"etag2"'), (3, '"etag3"')]
    abort.assert_not_awaited()


@pytest.mark.asyncio
async def test_multipart_aborts_on_error():
    p = _make_s3path("s3://mybucket/big.bin")
    payload = b"A" * (S3Path._MULTIPART_PART_SIZE + 10)

    async def create(**kwargs):
        return "UPID"

    async def upload_part(**kwargs):
        raise RuntimeError("part failed")

    abort = AsyncMock()
    with (
        patch("asanypath.s3.s3_create_multipart", new=create),
        patch("asanypath.s3.s3_upload_part", new=upload_part),
        patch("asanypath.s3.s3_complete_multipart", new=AsyncMock()),
        patch("asanypath.s3.s3_abort_multipart", new=abort),
        pytest.raises(RuntimeError, match="part failed"),
    ):
        async with p.open("wb") as f:
            f.write(payload)
    abort.assert_awaited_once()


@pytest.mark.asyncio
async def test_local_to_s3_copy_streams_multipart(tmp_path):
    # Review regression: local->cloud copy must stream (multipart for S3), not
    # read the whole file into memory.
    from asanypath import AsAnyPath

    part = S3Path._MULTIPART_PART_SIZE
    payload = b"A" * part + b"B" * 777
    src = tmp_path / "big.bin"
    src.write_bytes(payload)
    dst = _make_s3path("s3://mybucket/dest.bin")

    received: list[tuple[int, bytes]] = []

    async def create(**kwargs):
        return "UPID"

    async def upload_part(*, part_number, data, **kwargs):
        received.append((part_number, data))
        return f'"etag{part_number}"'

    with (
        patch(
            "asanypath.local.async_destination_state",
            new=AsyncMock(return_value=(True, False, False)),
        ),
        patch("asanypath.s3.s3_create_multipart", new=create),
        patch("asanypath.s3.s3_upload_part", new=upload_part),
        patch("asanypath.s3.s3_complete_multipart", new=AsyncMock()),
        patch("asanypath.s3.s3_abort_multipart", new=AsyncMock()),
    ):
        await AsAnyPath(str(src)).copy(dst)

    assert b"".join(d for _, d in received) == payload  # streamed as parts, intact


@pytest.mark.asyncio
async def test_chunk_size_clamped_to_s3_minimum():
    from io import BytesIO

    from asanypath.options import S3_MIN_PART_SIZE

    p = _make_s3path("s3://mybucket/big.bin")
    payload = b"x" * (S3_MIN_PART_SIZE * 2 + 10)
    sizes: list[int] = []

    async def create(**kwargs):
        return "U"

    async def upload_part(*, data, part_number, **kwargs):
        sizes.append(len(data))
        return f'"e{part_number}"'

    with (
        patch("asanypath.s3.s3_create_multipart", new=create),
        patch("asanypath.s3.s3_upload_part", new=upload_part),
        patch("asanypath.s3.s3_complete_multipart", new=AsyncMock()),
        patch("asanypath.s3.s3_abort_multipart", new=AsyncMock()),
    ):
        # Request 1 MiB parts; S3 clamps up to its 5 MiB minimum.
        await p._upload_buffer(BytesIO(payload), len(payload), chunk_size=1024 * 1024)
    assert sizes[0] == S3_MIN_PART_SIZE


@pytest.mark.asyncio
async def test_chunk_size_honors_larger_request():
    from io import BytesIO

    p = _make_s3path("s3://mybucket/big.bin")
    chunk = 12 * 1024 * 1024
    payload = b"y" * (chunk + 1000)
    sizes: list[int] = []

    async def create(**kwargs):
        return "U"

    async def upload_part(*, data, part_number, **kwargs):
        sizes.append(len(data))
        return f'"e{part_number}"'

    with (
        patch("asanypath.s3.s3_create_multipart", new=create),
        patch("asanypath.s3.s3_upload_part", new=upload_part),
        patch("asanypath.s3.s3_complete_multipart", new=AsyncMock()),
        patch("asanypath.s3.s3_abort_multipart", new=AsyncMock()),
    ):
        await p._upload_buffer(BytesIO(payload), len(payload), chunk_size=chunk)
    assert sizes == [chunk, 1000]  # honors the requested part size
