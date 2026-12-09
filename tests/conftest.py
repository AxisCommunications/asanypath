# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from asanypath import AsAnyPath
from asanypath.cloud import CloudPathMixin


@pytest.fixture
def recording_http_server():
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

        def do_GET(self):
            self.respond()

        def do_PUT(self):
            self.respond()

        def do_POST(self):
            self.respond()

        def do_DELETE(self):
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


@pytest.fixture(autouse=True)
def _clear_listing_cache():
    """Clear cloud listing cache between tests to avoid cross-test contamination."""
    CloudPathMixin._listing_cache.clear()
    yield
    CloudPathMixin._listing_cache.clear()


@pytest.fixture(autouse=True)
def _clear_env_caches(monkeypatch):
    """Clear per-backend env config caches between tests."""
    from asanypath.artifactory import ArtifactoryPath
    from asanypath.azure import AzurePath
    from asanypath.common import _BASE_URL_PREFIX_CACHE
    from asanypath.gcs import GCSPath
    from asanypath.s3 import S3Path

    try:
        from asanypath.ssh import SSHPath  # noqa: N806
    except ImportError:
        SSHPath = None  # type: ignore[assignment,misc]  # noqa: N806

    try:
        from asanypath.ftp import FTPPath, FTPSPath  # noqa: N806
    except ImportError:
        FTPPath = FTPSPath = None  # type: ignore[assignment,misc]  # noqa: N806

    # Deterministic defaults so tests don't pick up the dev's real
    # ~/.ssh/config or ~/.netrc unless they opt in explicitly.
    monkeypatch.setenv("SSH_CONFIG", "")
    monkeypatch.setenv("NETRC", "/nonexistent/netrc")
    # Nor the dev's Artifactory service (CI has none): tests that need a
    # base URL set it themselves.
    monkeypatch.delenv("ARTIFACTORY_BASE_URL", raising=False)
    monkeypatch.delenv("ART_BASE_URL", raising=False)

    GCSPath._env_config = None
    AzurePath._env_config = None
    ArtifactoryPath._env_config = None
    S3Path._env_config = None
    if SSHPath is not None:
        SSHPath._env_config = None
    if FTPPath is not None:
        FTPPath._env_config = None
        FTPSPath._env_config = None
    _BASE_URL_PREFIX_CACHE.clear()
    ArtifactoryPath._service_tokens.clear()
    yield
    GCSPath._env_config = None
    AzurePath._env_config = None
    ArtifactoryPath._env_config = None
    S3Path._env_config = None
    if SSHPath is not None:
        SSHPath._env_config = None
    if FTPPath is not None:
        FTPPath._env_config = None
        FTPSPath._env_config = None
    _BASE_URL_PREFIX_CACHE.clear()
    ArtifactoryPath._service_tokens.clear()


def pytest_configure(config):
    """Configure pytest with custom markers."""
    config.addinivalue_line("markers", "asyncio: mark test as an asyncio test")


def _fail_test(*args, **kwargs):
    raise AssertionError(
        "This test should not be run directly. It is meant to be inherited by other test classes."
    )


def classtest_factory(name: str, basecls: type, *, covered: frozenset[str] = frozenset()) -> type:
    """Create failing stubs for abstract methods not covered by shared contracts."""
    return type(
        name,
        (),
        {
            "__test__": False,
            "_base": basecls,
            **{
                f"test_{m}": _fail_test
                for m in sorted(
                    (
                        ({*dir(basecls)} - {*dir(basecls.mro()[1])})
                        if len(basecls.mro()) > 1
                        else {*dir(basecls)}
                    )
                    & ({*AsAnyPath.__abstractmethods__} - covered)
                )
            },
        },
    )
