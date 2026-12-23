from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
import ssl
from threading import Thread

import pytest
import subprocess


@pytest.fixture(scope="session")
def local_tls(tmp_path_factory):
    directory = tmp_path_factory.mktemp("tls")
    cert, key = directory / "cert.pem", directory / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-noenc",
        "-keyout", str(key), "-out", str(cert), "-days", "1",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
    ], check=True, capture_output=True)
    return cert, key


@pytest.fixture
def loopback_http_server(monkeypatch, request):
    monkeypatch.setenv("no_proxy", "127.0.0.1")

    @contextmanager
    def serve(scheme, handler, *, server_class=ThreadingHTTPServer):
        with server_class(("127.0.0.1", 0), handler) as server:
            if scheme == "https":
                pem = request.getfixturevalue("local_tls")
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                context.load_cert_chain(*pem)
                server.socket = context.wrap_socket(server.socket, server_side=True)
                monkeypatch.setenv("SSL_CERT_FILE", str(pem[0]))
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            try:
                yield server
            finally:
                server.shutdown()
                thread.join()

    return serve
