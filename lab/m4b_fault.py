"""An isolated loopback REST fault gate for a real Iceberg table commit."""

from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from urllib.parse import urlsplit

from lab.m4a_services import REST


@contextmanager
def held_tax_commit(namespace):
    target = urlsplit(REST)
    armed, requested, release = Event(), Event(), Event()
    tax_path = f"/namespaces/{namespace}/tables/invoice_tax_history"

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def forward(self):
            data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if armed.is_set() and self.command == "POST" and urlsplit(self.path).path.endswith(tax_path):
                requested.set()
                release.wait(90)
                # The request never reaches the backend. The test kills the writer while it is waiting.
                try:
                    self.send_error(503, "Tax commit held by the isolated integration drill")
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            connection = HTTPConnection(target.hostname, target.port, timeout=30)
            try:
                excluded = {"host", "connection", "content-length", "transfer-encoding"}
                headers = {key: value for key, value in self.headers.items() if key.lower() not in excluded}
                connection.request(self.command, self.path, body=data or None, headers=headers)
                response = connection.getresponse()
                payload = response.read()
                self.send_response(response.status)
                for key, value in response.getheaders():
                    if key.lower() not in excluded:
                        self.send_header(key, value)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                # The fault drill may kill the client while another reply is in flight.
                pass
            finally:
                connection.close()

        do_GET = do_HEAD = do_POST = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", armed, requested, release
        finally:
            release.set()
            server.shutdown()
            thread.join(timeout=5)
