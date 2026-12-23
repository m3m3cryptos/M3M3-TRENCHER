from collections import Counter
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import nullcontext
import errno
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import select
import socket
import ssl
from threading import Condition, Event, Thread, enumerate as threads
import time
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.request import build_opener

import pytest

from m3m3.ingestion.solana import token_evidence_v1
from m3m3.ingestion.solana.token_evidence_v1 import SolanaTokenEvidenceClientV1
from m3m3.providers import ProviderBudgetExceeded, ProviderTimeout, ProviderUnavailable
from m3m3.providers.acquisition_limit import AcquisitionLimit


@pytest.mark.parametrize(("body", "length", "read_error", "expected"), [
    (b'{"jsonrpc":"2.0","result":null}', 80, None, ProviderUnavailable),
    (b'{"jsonrpc":"2.0","result":', None, None, ProviderUnavailable),
    (b'"\xe2\x82', None, None, ProviderUnavailable),
    (None, None, ConnectionResetError, ProviderUnavailable),
    (None, None, http.client.RemoteDisconnected, ProviderUnavailable),
    (None, None, ssl.SSLEOFError, ProviderUnavailable),
    (None, None, socket.timeout, ProviderTimeout),
    (None, None, RuntimeError, RuntimeError),
])
def test_rpc_body_read_failure_classification(body, length, read_error, expected):
    response = Mock(length=length)
    response.read.side_effect = read_error
    response.read.return_value = body
    client = SolanaTokenEvidenceClientV1(
        "http://127.0.0.1", opener=lambda *args, **kwargs: nullcontext(response),
    )
    with pytest.raises(expected) as failure:
        client._rpc("getAccountInfo", [])
    assert type(failure.value) is expected


def _fixed_length_response(body):
    return f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize(("wire", "cause"), [
    pytest.param(b"HTTP/1.", http.client.BadStatusLine, id="status-line-eof"),
    pytest.param(b"", http.client.RemoteDisconnected, id="empty-response"),
    pytest.param(b"X" * 65537, http.client.LineTooLong, id="long-status-line"),
    pytest.param(b"HTTP/9.9 200 OK\r\n\r\n", http.client.UnknownProtocol, id="unknown-protocol"),
    pytest.param(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n{}",
                 http.client.IncompleteRead, id="short-chunk"),
    pytest.param(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n"
                 b'{"jsonrpc":"2.0","result":null}', None, id="short-content-length"),
    pytest.param(_fixed_length_response(b'{"jsonrpc":"2.0","result":'), None, id="truncated-json"),
    pytest.param(_fixed_length_response(b'"\xe2\x82'), None, id="undecodable-body"),
])
def test_rpc_wire_failures_are_transient(loopback_http_server, scheme, wire, cause):
    class Peer(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.wfile.write(wire)

    with loopback_http_server(scheme, Peer) as server:
        client = SolanaTokenEvidenceClientV1(f"{scheme}://127.0.0.1:{server.server_port}")
        with pytest.raises(ProviderUnavailable) as failure:
            client._bounded_rpc("getAccountInfo", [], AcquisitionLimit(time.monotonic() + 2))
    if cause is not None:
        assert type(failure.value.__context__) is cause


HTTP_ERRORS = sorted({
    exc for exc in vars(http.client).values()
    if isinstance(exc, type) and issubclass(exc, http.client.HTTPException)
}, key=lambda exc: exc.__name__)


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("error", [
    *HTTP_ERRORS, OSError, ConnectionResetError, ssl.SSLError, ssl.SSLEOFError,
    socket.timeout, TypeError, KeyError, AttributeError,
], ids=lambda exc: exc.__name__)
def test_rpc_exception_family_at_live_response_boundary(loopback_http_server, monkeypatch, scheme, error):
    class Peer(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.wfile.write(_fixed_length_response(b'{"jsonrpc":"2.0","result":null}'))

    # Some HTTPException subclasses describe client state and have no wire representation.
    def fail_read(response, _size):
        assert response.status == 200
        args = {
            http.client.BadStatusLine: ("HTTP/1.",), http.client.IncompleteRead: (b"",),
            http.client.LineTooLong: ("status line",), http.client.UnknownProtocol: ("HTTP/9.9",),
        }
        raise error(*args.get(error, ()))

    expected = (
        ProviderTimeout if error is socket.timeout else
        ProviderUnavailable if issubclass(error, (http.client.HTTPException, OSError)) else error
    )
    with loopback_http_server(scheme, Peer) as server:
        client = SolanaTokenEvidenceClientV1(f"{scheme}://127.0.0.1:{server.server_port}")
        assert client._bounded_rpc("getAccountInfo", [], AcquisitionLimit(time.monotonic() + 2)) is None
        monkeypatch.setattr(http.client.HTTPResponse, "read", fail_read)
        with pytest.raises(expected) as failure:
            client._bounded_rpc("getAccountInfo", [], AcquisitionLimit(time.monotonic() + 2))
        assert type(failure.value) is expected


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_rpc_idle_socket_timeout(loopback_http_server, scheme):
    release = Event()

    class Peer(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            release.wait(2)

    with loopback_http_server(scheme, Peer) as server:
        client = SolanaTokenEvidenceClientV1(
            f"{scheme}://127.0.0.1:{server.server_port}", timeout_seconds=0.2, opener=build_opener().open,
        )
        try:
            with pytest.raises(ProviderTimeout) as failure:
                client._rpc("getAccountInfo", [])
            assert isinstance(failure.value.__context__, socket.timeout)
        finally:
            release.set()


@pytest.mark.parametrize("error", [TypeError, KeyError, AttributeError])
def test_rpc_decoder_programming_errors_propagate(monkeypatch, error):
    response = Mock(length=None)
    response.read.return_value = b'{"jsonrpc":"2.0","result":null}'
    client = SolanaTokenEvidenceClientV1("http://127.0.0.1", opener=lambda *args, **kw: nullcontext(response))
    monkeypatch.setattr(token_evidence_v1, "json", SimpleNamespace(
        dumps=json.dumps, loads=Mock(side_effect=error), JSONDecodeError=json.JSONDecodeError,
    ))
    with pytest.raises(error):
        client._rpc("getAccountInfo", [])


def test_completed_rpc_joins_worker_before_returning(monkeypatch):
    cleaned_up = Event()
    exit_worker = Event()

    class PausedWorker(Thread):
        def run(self):
            super().run()
            cleaned_up.set()
            exit_worker.wait(2)

    monkeypatch.setattr(token_evidence_v1, "Thread", PausedWorker)
    response = Mock(length=None)
    response.read.return_value = b'{"jsonrpc":"2.0","result":null}'
    client = SolanaTokenEvidenceClientV1(opener=lambda *args, **kw: nullcontext(response))
    with ThreadPoolExecutor(1) as caller:
        result = caller.submit(client._bounded_rpc, "getAccountInfo", [], AcquisitionLimit(time.monotonic() + 2))
        try:
            assert cleaned_up.wait(1)
            with pytest.raises(FutureTimeout):
                result.result(0.15)
        finally:
            exit_worker.set()
        assert result.result(1) is None


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_tcp_connect_attempts_share_deadline_and_release_all_slots(loopback_http_server, monkeypatch, scheme):
    addresses = ("127.0.0.2", "127.0.0.3", "127.0.0.4")
    real_socket, real_resolver, real_select = socket.socket, socket.getaddrinfo, select.select
    dials = []
    dialing = Event()

    class TimedOutSocket(real_socket):
        def connect(self, destination):
            if destination[0] not in addresses:
                return super().connect(destination)
            self.dialed_at = time.monotonic()
            self.tcp_timeout = self.dialed_at + (0.04 if destination[0] != addresses[-1] else 10)
            dials.append((destination[0], self))
            dialing.set()
            raise BlockingIOError(errno.EINPROGRESS, "simulated pending connection")

        def getsockopt(self, level, option, *args):
            if hasattr(self, "tcp_timeout") and (level, option) == (socket.SOL_SOCKET, socket.SO_ERROR):
                return errno.ETIMEDOUT
            return super().getsockopt(level, option, *args)

    def resolve(host, port, *args, **kwargs):
        if host != "rpc.invalid":
            return real_resolver(host, port, *args, **kwargs)
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (address, port))
                for address in addresses]

    def wait_for_socket(readable, writable, exceptional, timeout):
        if not writable or not hasattr(writable[0], "tcp_timeout"):
            return real_select(readable, writable, exceptional, timeout)
        sock = writable[0]
        time.sleep(min(timeout, max(0, sock.tcp_timeout - time.monotonic())))
        return ([], [], exceptional) if time.monotonic() >= sock.tcp_timeout else ([], [], [])

    class Server(ThreadingHTTPServer):
        request_queue_size = 16

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            raw = json.dumps({
                "jsonrpc": "2.0", "id": request["id"], "result": {"value": {
                    "owner": "TokenProgram", "data": {"parsed": {"info": {"decimals": 6}}},
                }},
            }).encode()
            self.wfile.write(_fixed_length_response(raw))

    monkeypatch.setenv("no_proxy", "rpc.invalid,127.0.0.1")
    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    monkeypatch.setattr(socket, "socket", TimedOutSocket)
    monkeypatch.setattr(select, "select", wait_for_socket)
    with loopback_http_server(scheme, Handler, server_class=Server) as server, ThreadPoolExecutor(8) as callers:
        rpc = SolanaTokenEvidenceClientV1(f"{scheme}://rpc.invalid:1", max_requests_per_minute=60)
        started = time.monotonic()
        limit = AcquisitionLimit(started + 0.75)

        def acquire(mint):
            with pytest.raises(ProviderBudgetExceeded) as failure:
                rpc.acquire_security(mint, limit=limit)
            assert failure.value.reason == "acquisition_deadline"
            assert rpc.runtime.cache.lookup("mint_account", mint).state == "UNKNOWN"

        list(callers.map(acquire, (f"timeout-{i}" for i in range(8))))
        elapsed = time.monotonic() - started
        assert elapsed < 0.75
        assert Counter(address for address, _ in dials) == dict.fromkeys(addresses, 8)
        assert all(sock.dialed_at < limit.deadline and sock.fileno() == -1 for _, sock in dials)
        assert not [thread for thread in threads() if thread.name == "solana-evidence-rpc"]

        dials.clear()
        dialing.clear()
        cancelled = Event()
        limit = AcquisitionLimit(time.monotonic() + 2, cancelled.is_set)
        request = callers.submit(rpc.acquire_security, "cancelled", limit=limit)
        assert dialing.wait(1)
        cancelled.set()
        with pytest.raises(ProviderBudgetExceeded) as failure:
            request.result(1)
        assert failure.value.reason == "acquisition_stopped"
        assert all(address != addresses[-1] and sock.fileno() == -1 for address, sock in dials)
        assert not [thread for thread in threads() if thread.name == "solana-evidence-rpc"]

        rpc.endpoint = f"{scheme}://127.0.0.1:{server.server_port}"
        limit = AcquisitionLimit(time.monotonic() + 2)
        values = list(callers.map(
            lambda index: rpc.acquire_security(f"recovered-{index}", limit=limit), range(8),
        ))
        assert all(value["evidence_source"] == "LIVE" for value in values)
        assert rpc.status()["inflight"] == 0
        print(f"{scheme.upper()}: 8 three-address timeouts in {elapsed:.3f}s (750ms budget), "
              "zero workers at return, cancellation released its slot, 8 immediate recovery calls")


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_slow_rpc_bodies_release_all_workers_and_sockets_by_each_cycle(loopback_http_server, scheme):
    active_sockets = set()
    calls = []
    changed = Condition()
    stop = Event()

    class Server(ThreadingHTTPServer):
        request_queue_size = 16

        def get_request(self):
            sock, address = super().get_request()
            with changed:
                active_sockets.add(sock)
            return sock, address

        def close_request(self, sock):
            super().close_request(sock)
            with changed:
                active_sockets.discard(sock)
                changed.notify_all()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            mint = request["params"][0]
            with changed:
                calls.append(mint)
            raw = json.dumps({
                "jsonrpc": "2.0", "id": request["id"], "result": {"value": {
                    "owner": "TokenProgram", "data": {"parsed": {"info": {"decimals": 6}}},
                }},
            }).encode()
            recovered = mint.startswith("recovered-")
            try:
                self.send_response_only(200)
                self.send_header("Content-Length", str(len(raw) if recovered else 1_000_000))
                self.end_headers()
                if recovered:
                    self.wfile.write(raw)
                    return
                # Keep sending bytes within the socket's idle timeout. Only
                # the client's total timeout should end this response.
                while not stop.is_set():
                    self.wfile.write(b" ")
                    if select.select([self.connection], [], [], 0.03)[0] and not self.connection.recv(1):
                        return
            except OSError:
                pass  # The client can close between select and the next write.

    with loopback_http_server(scheme, Handler, server_class=Server) as server, ThreadPoolExecutor(8) as callers:
        try:
            rpc = SolanaTokenEvidenceClientV1(
                f"{scheme}://127.0.0.1:{server.server_port}", max_requests_per_minute=600,
            )
            baseline = set(threads())

            def assert_released():
                assert not [thread for thread in set(threads()) - baseline
                            if thread.name == "solana-evidence-rpc"]
                with changed:
                    assert changed.wait_for(lambda: not active_sockets, timeout=0.5)

            max_elapsed = 0.0
            for cycle in range(25):
                mints = [f"slow-{cycle}-{index}" for index in range(8)]
                started = time.monotonic()
                limit = AcquisitionLimit(started + 0.75)

                def acquire(mint):
                    with pytest.raises(ProviderBudgetExceeded) as abandoned:
                        rpc.acquire_security(mint, limit=limit)
                    assert abandoned.value.reason == "acquisition_deadline"
                    assert rpc.runtime.cache.lookup("mint_account", mint).state == "UNKNOWN"

                list(callers.map(acquire, mints))
                max_elapsed = max(max_elapsed, time.monotonic() - started)
                assert_released()
                with changed:
                    assert sorted(calls[-8:]) == mints
                assert rpc.status()["inflight"] == 0

            assert max_elapsed < 0.9  # Allow for scheduling delays on the test host.
            limit = AcquisitionLimit(time.monotonic() + 2)
            recovered = [f"recovered-{index}" for index in range(8)]
            values = list(callers.map(lambda mint: rpc.acquire_security(mint, limit=limit), recovered))
            assert all(value["evidence_source"] == "LIVE" for value in values)
            assert_released()
            assert len(calls) == 208 and sorted(calls[-8:]) == recovered
            print(f"{scheme.upper()}: 25 slow cycles, 200 abandoned calls, max cycle {max_elapsed:.3f}s, "
                  "8 successful recovery calls, zero remaining RPC workers and server sockets")
        finally:
            stop.set()
