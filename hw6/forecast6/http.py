import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from .common import APIError, dump, require

LOG = logging.getLogger(__name__)


def read_chunked(rfile, limit):
    chunks = bytearray()
    while True:
        line = rfile.readline(65536)
        if not line:
            raise ValueError("Unexpected EOF in chunked body")
        size = int(line.split(b";", 1)[0].strip(), 16)
        require(0 <= size and len(chunks) + size <= limit)
        if size == 0:
            while True:
                trailer = rfile.readline(65536)
                if not trailer or trailer in (b"\r\n", b"\n"):
                    break
            return bytes(chunks)
        data = rfile.read(size)
        if len(data) != size:
            raise ValueError("Truncated chunked body")
        chunks.extend(data)
        if rfile.readline(4) not in (b"\r\n", b"\n"):
            raise ValueError("Malformed chunk terminator")


def server(host, port, dispatch):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.serve()

        def do_HEAD(self):
            self.serve(head=True)

        def do_POST(self):
            self.serve()

        def log_message(self, fmt, *args):
            LOG.debug(fmt, *args)

        def serve(self, head=False):
            status, content_type = 200, "application/json"
            try:
                url = urlsplit(self.path)
                query = parse_qs(url.query, keep_blank_values=True, max_num_fields=16)
                require(all(len(values) == 1 for values in query.values()))
                body = {}
                if self.command == "POST":
                    if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
                        raw = read_chunked(self.rfile, 8_000_000)
                        if raw:
                            body = json.loads(raw)
                    else:
                        size = int(self.headers.get("Content-Length", 0))
                        require(0 <= size <= 8_000_000)
                        if size:
                            body = json.loads(self.rfile.read(size))
                status, result = dispatch(
                    "GET" if head else self.command, unquote(url.path),
                    {key: items[0] for key, items in query.items()}, body,
                )
                if isinstance(result, str):
                    content_type = "text/plain; version=0.0.4; charset=utf-8"
            except (ValueError, RecursionError):
                status, result = 400, {"error": {"code": "invalid_request", "message": "Malformed request"}}
            except APIError as exc:
                status, result = exc.status, {"error": {"code": exc.code, "message": str(exc)}}
            except Exception:
                LOG.exception("Unhandled HTTP error")
                status, result = 500, {"error": {"code": "internal_error", "message": "Internal error"}}
            encoded = (result if isinstance(result, str) else dump(result)).encode()
            try:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                if not head:
                    self.wfile.write(encoded)
            except (BrokenPipeError, ConnectionResetError):
                pass

    return ThreadingHTTPServer((host, port), Handler)
