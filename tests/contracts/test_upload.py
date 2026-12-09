# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Multipart upload behavior across supporting backends."""

import asyncio
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from xml.etree import ElementTree

import pytest

from asanypath import TransferBudget
from tests.helpers import make_azure_path, make_s3path


@pytest.mark.parametrize("backend", ["s3", "azure"])
@pytest.mark.parametrize("synchronous", [False, True])
async def test_native_upload_parts_overlap_on_wire(backend, synchronous):
    part_size = 5 * 1024 * 1024
    payload = b"a" * part_size + b"b" * part_size + b"tail"
    parts = {}
    committed = []
    all_started = threading.Event()
    lock = threading.Lock()
    timeouts = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def respond(self, body=b"", **headers):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            query = parse_qs(urlsplit(self.path).query)
            if "uploadId" not in query:
                self.respond(
                    b"<InitiateMultipartUploadResult><UploadId>U</UploadId>"
                    b"</InitiateMultipartUploadResult>"
                )
            else:
                committed.extend(
                    int(part.findtext("PartNumber")) for part in ElementTree.fromstring(body)
                )
                self.respond()

        def do_PUT(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            query = parse_qs(urlsplit(self.path).query)
            if query.get("comp") == ["blocklist"]:
                committed.extend(part.text for part in ElementTree.fromstring(body))
                self.respond()
                return
            number = query.get("partNumber", query.get("blockid"))[0]
            with lock:
                parts[int(number) if backend == "s3" else number] = body
                if len(parts) == 3:
                    all_started.set()
            if not all_started.wait(3):
                timeouts.append(number)
            self.respond(ETag=f'"{number}"')

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    endpoint = f"http://127.0.0.1:{server.server_port}"
    path = (
        make_s3path(endpoint_url=endpoint)
        if backend == "s3"
        else make_azure_path(endpoint_url=endpoint)
    )

    def sync_upload():
        with path.open("wb", buffering=part_size) as file:
            file.write(payload)

    try:
        if synchronous:
            await asyncio.wait_for(asyncio.to_thread(sync_upload), 15)
        else:
            with TransferBudget(floor=3, ceiling=3):
                async with path.open("wb", buffering=part_size) as file:
                    file.write(payload)
        assert not timeouts, "parts were serialized instead of overlapping on the wire"
        assert len(parts) == 3
        assert b"".join(parts[number] for number in committed) == payload
    finally:
        all_started.set()
        await asyncio.to_thread(server.shutdown)
        server.server_close()
        thread.join(timeout=5)
