"""Dependency-free, read-only HTTP transport for the mobile API (v1)."""
from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import threading
import time
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from ..dashboard.read_model_v1 import (
    InvalidRunIdError, UnknownRunIdError, validate_dashboard_payload_v1,
)
from .auth import AuthError, AuthService, StateError
from .ratelimit import SlidingWindowLimiter
from .sanitize import PathSanitizer
from . import v1_views
from ..wallet_view.reader_v1 import read_wallet_view
from ..wallet_view.watchlist_v1 import WatchlistError, change_watchlist, validate_change
from .updates import MAX_VERSION_CODE, PACKAGE, UPDATE_SCHEMA, UpdateStore

MAX_BODY = 4 * 1024
REQUEST_TIMEOUT = 15
REQUEST_DEADLINE = 10.0  # headers + body must arrive within this many seconds
SMALL_DRAIN_CAP = 64 * 1024  # unread bodies up to this size are read before an early error
LINGER_MAX_BYTES = 4 * 1024 * 1024  # bounded graceful-close drain (avoids RST masking the reply)
LINGER_SECONDS = 2.0
MAX_CONNECTIONS = 32
MAX_CONNECTIONS_PER_IP = 6
SESSION_RATE = (120, 60.0)
IP_RATE = (60, 60.0)
DOWNLOAD_CHUNK = 64 * 1024
DOWNLOAD_WRITE_TIMEOUT = 30.0  # idle seconds allowed per chunk written to a download client
MAX_DOWNLOADS = 2  # concurrent APK downloads, globally
MAX_DOWNLOADS_PER_SESSION = 1
DOWNLOAD_RETRY_AFTER = 5
DOWNLOAD_MAX_SECONDS = 1200.0  # total time allowed for one download response
DOWNLOAD_RATE_GRACE = 60.0  # after this many seconds the average rate must stay above the minimum
DOWNLOAD_MIN_RATE = 8 * 1024.0  # bytes per second
DEFAULT_HOST, DEFAULT_PORT = "127.0.0.1", 8766
SERVER_NAME = "M3M3 Trencher"
API_VERSION = "v1"
CAPABILITIES = {
    "runs": "READ_ONLY", "status": "READ_ONLY", "readiness": "READ_ONLY",
    "providers": "READ_ONLY", "activity": "READ_ONLY", "tokens": "READ_ONLY",
    "watchlist": "UNAVAILABLE", "alerts": "UNAVAILABLE", "token_lab": "UNAVAILABLE",
    "android_updates": "READ_ONLY", "execution": "DISABLED",
    # V1 provenance campaigns (Solana scope). Legacy runs answer 404 V1_ONLY on these.
    "admissions": "READ_ONLY", "candidate_register": "READ_ONLY", "outcome_reference": "READ_ONLY",
    "cycle_profile": "READ_ONLY", "admission_profile": "READ_ONLY", "reference_coverage": "READ_ONLY",
    "replay_evidence": "READ_ONLY",
    # The owner's wallets bound to the GMGN API key: last snapshot written by wallet_view.collector_v1.
    "wallet": "READ_ONLY",
    # The only non-auth write: the list of public addresses shown in the Wallet tab (never keys, never funds).
    "wallet_watchlist": "LOCAL_LIST",
}
SECURITY_HEADERS = {
    "Cache-Control": "no-store", "Pragma": "no-cache",
    "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'none'; frame-ancestors 'none'",
}
# route -> (method, kind, endpoint); kind: public | auth | data
ROUTES: dict[str, tuple[str, str, str | None]] = {
    "/api/v1/capabilities": ("GET", "public", None),
    "/api/v1/auth/login": ("POST", "public", None),
    "/api/v1/auth/refresh": ("POST", "public", None),
    "/api/v1/auth/logout": ("POST", "auth", None),
    "/api/v1/runs": ("GET", "data", "runs"),
    "/api/v1/status": ("GET", "data", "status"),
    "/api/v1/readiness": ("GET", "data", "readiness"),
    "/api/v1/providers": ("GET", "data", "providers"),
    "/api/v1/activity": ("GET", "data", "activity"),
    "/api/v1/tokens": ("GET", "data", "tokens"),
    "/api/v1/admissions": ("GET", "data", "admissions"),
    "/api/v1/candidate-register": ("GET", "data", "candidate_register"),
    "/api/v1/outcome-reference": ("GET", "data", "outcome_reference"),
    "/api/v1/cycle-profile": ("GET", "data", "cycle_profile"),
    "/api/v1/admission-profile": ("GET", "data", "admission_profile"),
    "/api/v1/reference-coverage": ("GET", "data", "reference_coverage"),
    "/api/v1/replay-evidence": ("GET", "data", "replay_evidence"),
    "/api/v1/wallet": ("GET", "data", "wallet"),
    "/api/v1/wallet/watchlist": ("POST", "data", "wallet_watchlist"),
    "/api/v1/mobile/android/update": ("GET", "data", "android_update"),
}
UPDATE_PATH = "/api/v1/mobile/android/update"
WATCHLIST_PATH = "/api/v1/wallet/watchlist"
APK_PREFIX = "/api/v1/mobile/android/apk/"
_APK_CODE_RE = re.compile(r"^[1-9][0-9]{0,7}$")
_VERSION_PARAM_RE = re.compile(r"^[0-9]{1,10}$")
_RANGE_RE = re.compile(r"^bytes=([0-9]{1,15})-([0-9]{0,15})$", re.IGNORECASE)
MAX_CURRENT_VERSION_CODE = 2_147_483_647


def _apk_version(path: str) -> int | None:
    """Version code of an APK route path, or None (also for out-of-range segments)."""
    if not path.startswith(APK_PREFIX):
        return None
    segment = path[len(APK_PREFIX):]
    if not _APK_CODE_RE.fullmatch(segment) or int(segment) > MAX_VERSION_CODE:
        return None
    return int(segment)


class DownloadGate:
    """Own small cap for APK downloads: global and per session; independent of login limits."""

    def __init__(self, maximum: int, per_session: int) -> None:
        self.maximum, self.per_session = maximum, per_session
        self._total = 0
        self._by_session: dict[str, int] = {}
        self._lock = threading.Lock()

    def acquire(self, session_id: str) -> bool:
        with self._lock:
            if self._total >= self.maximum or self._by_session.get(session_id, 0) >= self.per_session:
                return False
            self._total += 1
            self._by_session[session_id] = self._by_session.get(session_id, 0) + 1
            return True

    def release(self, session_id: str) -> None:
        with self._lock:
            self._total = max(0, self._total - 1)
            left = self._by_session.get(session_id, 1) - 1
            if left > 0:
                self._by_session[session_id] = left
            else:
                self._by_session.pop(session_id, None)

LIMITS = {"activity": (200, 500), "tokens": (50, 200), "admissions": (20, 100)}
V1_ENDPOINTS = frozenset({
    "admissions", "candidate_register", "outcome_reference", "cycle_profile",
    "admission_profile", "reference_coverage", "replay_evidence",
})
MAX_ADMISSION_OFFSET = 10_000
_OFFSET_RE = re.compile(r"^[0-9]{1,5}$")
_STATE_VALUES = ("launch_curve", "curve", "dex", "unknown")
TOKEN_PREFIX = "/api/v1/tokens/"
MAX_TOKEN_ID = 256
_LIMIT_RE = re.compile(r"^[0-9]{1,4}$")


class MobileApiServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64
    max_connections = MAX_CONNECTIONS
    max_connections_per_ip = MAX_CONNECTIONS_PER_IP

    def server_bind(self) -> None:
        self._slots = threading.BoundedSemaphore(self.max_connections)
        self._per_ip: dict[str, int] = {}
        self._per_ip_lock = threading.Lock()
        super().server_bind()

    def _release(self, ip: str) -> None:
        with self._per_ip_lock:
            remaining = self._per_ip.get(ip, 1) - 1
            if remaining > 0:
                self._per_ip[ip] = remaining
            else:
                self._per_ip.pop(ip, None)
        self._slots.release()

    def process_request(self, request: Any, client_address: Any) -> None:
        # Refuse extra connections immediately (global and per-IP) instead of queueing threads.
        ip = str(client_address[0])
        with self._per_ip_lock:
            if self._per_ip.get(ip, 0) >= self.max_connections_per_ip:
                over_ip = True
            else:
                over_ip = False
                self._per_ip[ip] = self._per_ip.get(ip, 0) + 1
        if over_ip:
            self.shutdown_request(request)
            return
        if not self._slots.acquire(blocking=False):
            with self._per_ip_lock:
                self._per_ip[ip] = self._per_ip.get(ip, 1) - 1
                if self._per_ip[ip] <= 0:
                    self._per_ip.pop(ip, None)
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._release(ip)
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._release(str(client_address[0]))

    def handle_error(self, request: Any, client_address: Any) -> None:  # pragma: no cover
        error = sys.exc_info()[1]
        print(f"mobile_api: connection error {type(error).__name__}", file=sys.stderr)


def create_handler(
    read_model: Any, auth: AuthService, *, tls: bool = False,
    sanitizer: PathSanitizer | None = None, updates: UpdateStore | None = None,
) -> type[BaseHTTPRequestHandler]:
    sanitizer = sanitizer or PathSanitizer()
    updates = updates or UpdateStore(auth.state_dir)
    downloads = DownloadGate(MAX_DOWNLOADS, MAX_DOWNLOADS_PER_SESSION)
    instance_id = auth.instance_id()
    session_limiter = SlidingWindowLimiter(*SESSION_RATE, clock=lambda: auth.clock())
    ip_limiter = SlidingWindowLimiter(*IP_RATE, clock=lambda: auth.clock())

    class MobileApiHandler(BaseHTTPRequestHandler):
        server_version = "M3M3Mobile/1"
        sys_version = ""
        timeout = REQUEST_TIMEOUT

        # ---- output ----
        def _send(self, status: int, payload: Any, extra: dict[str, str] | None = None) -> None:
            body = json.dumps(
                payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
            ).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            for name, value in SECURITY_HEADERS.items():
                self.send_header(name, value)
            for name, value in (extra or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _headers_only(self, status: int, extra: dict[str, str] | None = None) -> None:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            for name, value in SECURITY_HEADERS.items():
                self.send_header(name, value)
            for name, value in (extra or {}).items():
                self.send_header(name, value)
            self.end_headers()

        def _error(self, status: int, code: str, extra: dict[str, str] | None = None) -> None:
            self._send(status, {"error": code}, extra)

        def _auth_error(self, error: AuthError) -> None:
            extra = {"Retry-After": str(error.retry_after)} if error.retry_after else {}
            if error.status == 401:
                extra["WWW-Authenticate"] = "Bearer"
            self._error(error.status, error.code, extra)

        @property
        def _ip(self) -> str:
            return str(self.client_address[0])

        def _ip_limited(self) -> bool:
            allowed, retry = ip_limiter.allow(self._ip)
            if not allowed:
                if self.command == "POST":
                    self._drain()
                self._error(429, "RATE_LIMITED", {"Retry-After": str(retry)})
            return not allowed

        # ---- request deadline ----
        def handle_one_request(self) -> None:
            self._timer = threading.Timer(REQUEST_DEADLINE, self._abort)
            self._timer.daemon = True
            self._timer.start()
            try:
                super().handle_one_request()
            finally:
                self._timer.cancel()
                if getattr(self, "_unread_body", False) and self.close_connection:
                    self._linger_close()

        def _linger_close(self) -> None:
            """Close gracefully after an early error: FIN first, then drain a bounded amount.

            Closing a socket with unread inbound data makes some stacks (notably Windows)
            send RST, which can destroy the already-sent error response at the client.
            """
            self._unread_body = False
            try:
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_WR)
                self.connection.settimeout(0.25)
                deadline = time.monotonic() + LINGER_SECONDS
                remaining = LINGER_MAX_BYTES
                while remaining > 0 and time.monotonic() < deadline:
                    chunk = self.connection.recv(min(65536, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
            except (OSError, ValueError):
                pass

        def _abort(self) -> None:
            """Deadline passed while reading the request: drop the connection."""
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except (OSError, ValueError):
                pass

        def _request_read_done(self) -> None:
            timer = getattr(self, "_timer", None)
            if timer is not None:
                timer.cancel()

        # ---- input ----
        def _drain(self) -> None:
            """Consume a bounded unread body so the client sees our answer."""
            if getattr(self, "_consumed", False):
                return
            self._consumed = True
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            if 0 < length <= MAX_BODY:
                self.rfile.read(length)
            elif length:
                self.close_connection = True
                self._unread_body = True
            self._request_read_done()

        def _json_body(self) -> dict[str, Any] | None:
            """Return the parsed JSON object body, or answer an error and return None."""
            body, failure = self._read_json()
            if failure is not None:
                self._error(*failure); return None
            return body

        def _read_json(self) -> tuple[dict[str, Any] | None, tuple[int, str] | None]:
            """Read (bounded) and parse the JSON object body without answering: (body, None) or
            (None, (status, code)). Lets a route authenticate before it reports a body problem."""
            if self.headers.get("Transfer-Encoding"):
                self.close_connection = True
                self._unread_body = True
                return None, (400, "INVALID_BODY")
            raw_length = self.headers.get("Content-Length")
            try:
                length = int(raw_length) if raw_length is not None else -1
            except ValueError:
                length = -1
            if length < 0:
                self.close_connection = True
                self._unread_body = True
                return None, (411, "LENGTH_REQUIRED")
            if length > MAX_BODY:
                self.close_connection = True
                if length <= SMALL_DRAIN_CAP:
                    self.rfile.read(length)  # bounded by REQUEST_DEADLINE
                    self._consumed = True
                else:
                    self._unread_body = True
                self._request_read_done()
                return None, (413, "BODY_TOO_LARGE")
            self._consumed = True
            raw = self.rfile.read(length)
            self._request_read_done()
            if len(raw) < length:
                self.close_connection = True
                return None, (408, "REQUEST_TIMEOUT")
            content_type = self.headers.get("Content-Type", "").split(";")[0].strip().lower()
            if content_type != "application/json":
                return None, (415, "JSON_REQUIRED")
            try:
                body = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError):  # deeply nested JSON is invalid too
                return None, (400, "INVALID_JSON")
            if not isinstance(body, dict):
                return None, (400, "INVALID_JSON")
            return body, None

        def _bearer(self) -> str | None:
            header = self.headers.get("Authorization", "")
            scheme, _, token = header.partition(" ")
            if scheme.lower() != "bearer":
                return None
            return token.strip() or None

        # ---- dispatch ----
        def _handle(self) -> None:
            try:
                self._dispatch()
            except AuthError as error:
                self._auth_error(error)
            except (BrokenPipeError, ConnectionResetError, TimeoutError, ssl.SSLError, socket.timeout):
                self.close_connection = True
            except (StateError, OSError):
                try:
                    self._error(503, "BUSY", {"Retry-After": "1"})
                except Exception:
                    self.close_connection = True
            except Exception as error:  # fail closed, never leak details
                print(f"mobile_api: internal error {type(error).__name__}", file=sys.stderr)
                try:
                    self._error(500, "INTERNAL_ERROR")
                except Exception:
                    self.close_connection = True

        def _dispatch(self) -> None:
            method = self.command
            parsed = urlsplit(self.path)
            path = parsed.path
            apk_version = _apk_version(path)
            if method in ("GET", "HEAD"):
                self._request_read_done()
            if method not in ("GET", "POST") and not (method == "HEAD" and apk_version is not None):
                self._drain()
                return self._headers_only(405, {"Allow": "GET, POST"})
            is_token_route = path.startswith(TOKEN_PREFIX)
            route = ROUTES.get(path)
            if route is None and not is_token_route and apk_version is None:
                if self._ip_limited():
                    return
                if method == "POST":
                    self._drain()
                return self._error(404, "NOT_FOUND")
            expected = route[0] if route else "GET"
            if method != expected and not (method == "HEAD" and apk_version is not None):
                if method == "POST":
                    self._drain()
                return self._error(405, "METHOD_NOT_ALLOWED", {"Allow": expected})
            kind = route[1] if route else "data"
            if kind == "public":
                if self._ip_limited():
                    return
                if path == "/api/v1/capabilities":
                    return self._send(200, {
                        "server": SERVER_NAME, "api_version": API_VERSION,
                        "instance_id": instance_id, "tls": tls,
                        "capabilities": dict(CAPABILITIES), "auth": {"type": "password"},
                    })
                body = self._json_body()
                if body is None:
                    return
                if path == "/api/v1/auth/login":
                    username, password = body.get("username"), body.get("password")
                    if not isinstance(username, str) or not isinstance(password, str):
                        return self._error(400, "INVALID_REQUEST")
                    return self._send(200, auth.login(username, password, self._ip))
                refresh_token = body.get("refresh_token")
                if not isinstance(refresh_token, str):
                    return self._error(400, "INVALID_REQUEST")
                return self._send(200, auth.refresh(refresh_token, self._ip))
            # authenticated routes
            watch_body: dict[str, Any] | None = None
            watch_failure: tuple[int, str] | None = None
            if path == WATCHLIST_PATH:
                # Read now (bounded by MAX_BODY) to keep the connection in sync; any body problem is
                # reported only after authentication and the rate limiters, like every other request.
                watch_body, watch_failure = self._read_json()
            elif method == "POST":
                self._drain()
            identity = auth.authenticate(self._bearer())
            if identity is None:
                if self._ip_limited():
                    return
                auth.audit("auth_rejected", ip=self._ip, reason="bad_token")
                return self._auth_error(AuthError(401, "UNAUTHORIZED"))
            session_id, username = identity
            allowed, retry = session_limiter.allow(session_id)
            if not allowed:
                return self._error(429, "RATE_LIMITED", {"Retry-After": str(retry)})
            if path == "/api/v1/auth/logout":
                auth.logout(session_id, self._ip)
                return self._send(200, {"status": "LOGGED_OUT"})
            if path == UPDATE_PATH:
                return self._android_update(session_id, username, parsed.query)
            if apk_version is not None:
                return self._android_apk(session_id, username, apk_version)
            if path == WATCHLIST_PATH:
                return self._wallet_watchlist(session_id, username, watch_body, watch_failure)
            if path == "/api/v1/wallet":
                return self._wallet_view(username)
            self._data(path, parsed.query, is_token_route)

        def _wallet_view(self, username: str) -> None:
            # Not run-scoped. Reads the collector's last snapshot; never calls a provider.
            root = getattr(read_model, "repository_root", None)
            if root is None:  # fixture/demo read models have no repository
                return self._send(200, {"status": "UNAVAILABLE", "reason": "NOT_COLLECTED", "read_only": True, "watchlist": []})
            return self._send(200, sanitizer.clean(read_wallet_view(root, username)))

        def _wallet_watchlist(self, session_id: str, username: str, body: dict[str, Any] | None,
                              failure: tuple[int, str] | None) -> None:
            if failure is not None or body is None:
                status, code = failure or (400, "INVALID_JSON")
                auth.audit("wallet_watchlist_rejected", username=username, ip=self._ip,
                           session_id=session_id, reason=code)
                return self._error(status, code)
            root = getattr(read_model, "repository_root", None)
            if root is None:
                return self._error(409, "NO_REPOSITORY")
            try:
                action, address = validate_change(body.get("action"), body.get("address"))
            except WatchlistError as exc:
                auth.audit("wallet_watchlist_rejected", username=username, ip=self._ip,
                           session_id=session_id, reason=exc.code)
                return self._error(400, exc.code)
            # Audit the accepted request before the change: if the audit log cannot be written the
            # request fails (503) with the list unchanged, so no change is ever made without a record.
            auth.audit("wallet_watchlist_" + action + "_requested", username=username, ip=self._ip,
                       session_id=session_id)
            try:
                updated = change_watchlist(root, username, action, address)
            except WatchlistError as exc:
                auth.audit("wallet_watchlist_rejected", username=username, ip=self._ip,
                           session_id=session_id, reason=exc.code)
                if exc.code in ("WATCHLIST_BUSY", "WATCHLIST_UNREADABLE"):
                    return self._error(503, exc.code, {"Retry-After": "1"})
                return self._error(400, exc.code)
            try:
                auth.audit("wallet_watchlist_" + action, username=username, ip=self._ip, session_id=session_id,
                           fields={"count": len(updated)})
            except OSError:
                pass  # the request was already recorded; the change itself succeeded
            return self._send(200, {"status": "OK", "watchlist": updated})

        # ---- Android self-update ----
        def _android_update(self, session_id: str, username: str, query_string: str) -> None:
            raw = parse_qs(query_string, keep_blank_values=True).get("current_version_code", [])
            if (
                len(raw) != 1 or not _VERSION_PARAM_RE.fullmatch(raw[0])
                or not 1 <= int(raw[0]) <= MAX_CURRENT_VERSION_CODE
            ):
                return self._error(400, "INVALID_VERSION_CODE")
            current = int(raw[0])
            latest = updates.latest()
            available = latest is not None and latest["version_code"] > current
            public = None
            if latest is not None:
                public = updates.public_release(latest)
                public["release_notes"] = sanitizer.clean_text(public["release_notes"])
            fields: dict[str, int | bool] = {"current_version_code": current, "available": available}
            if latest is not None:
                fields["latest_version_code"] = latest["version_code"]
            auth.audit("update_check", username=username, ip=self._ip, session_id=session_id, fields=fields)
            self._send(200, {
                "schema_version": UPDATE_SCHEMA, "package": PACKAGE, "available": available,
                "current_version_code": current, "latest": public,
                "download_path": f"{APK_PREFIX}{latest['version_code']}" if available else None,
            })

        @staticmethod
        def _parse_range(header: str | None, size: int) -> tuple[int, int] | None | bool:
            # None: no range (full body). False: unsatisfiable or unsupported. Else (start, end).
            if header is None:
                return None
            match = _RANGE_RE.fullmatch(header.strip())
            if not match:
                return False
            start = int(match.group(1))
            end = int(match.group(2)) if match.group(2) else size - 1
            if start >= size or end < start or end >= size:
                return False
            return start, end

        def _android_apk(self, session_id: str, username: str, version_code: int) -> None:
            release = updates.find(version_code)
            if release is None:
                return self._error(404, "APK_NOT_FOUND")
            size, etag = release["size_bytes"], f'"{release["sha256"]}"'
            header = self.headers.get("Range")
            if_range = self.headers.get("If-Range")
            if header is not None and if_range is not None and if_range.strip() != etag:
                header = None  # validator mismatch: serve the full representation
            parsed_range = self._parse_range(header, size)
            if parsed_range is False:
                return self._error(416, "RANGE_NOT_SATISFIABLE", {"Content-Range": f"bytes */{size}"})
            start, end = parsed_range if parsed_range else (0, size - 1)
            length = end - start + 1
            head = {
                "Content-Type": "application/vnd.android.package-archive",
                "Content-Length": str(length), "ETag": etag, "Accept-Ranges": "bytes",
                "Content-Disposition": f'attachment; filename="m3m3-android-{release["version_name"]}.apk"',
            }
            if parsed_range:
                head["Content-Range"] = f"bytes {start}-{end}/{size}"
            status = 206 if parsed_range else 200

            def send_head() -> None:
                self.send_response(status)
                for name, value in {**SECURITY_HEADERS, **head}.items():
                    self.send_header(name, value)
                self.end_headers()

            if self.command == "HEAD":
                return send_head()
            if not downloads.acquire(session_id):
                return self._error(429, "DOWNLOAD_BUSY", {"Retry-After": str(DOWNLOAD_RETRY_AFTER)})
            sent, completed, headers_sent, released = 0, False, False, False
            started = time.monotonic()
            try:
                with updates.open_apk(release) as handle:
                    if os.fstat(handle.fileno()).st_size != size:
                        raise StateError("APK file does not match the manifest")
                    handle.seek(start)
                    # The request deadline covers reading the request only; writing the response
                    # is bounded per chunk by an idle timeout, plus a total deadline and a minimum
                    # average rate, so slow links work but stalled or trickling readers are dropped.
                    self.connection.settimeout(DOWNLOAD_WRITE_TIMEOUT)
                    self.close_connection = True
                    headers_sent = True
                    send_head()
                    while sent < length:
                        chunk = handle.read(min(DOWNLOAD_CHUNK, length - sent))
                        if not chunk:
                            break
                        self.wfile.write(chunk)
                        sent += len(chunk)
                        elapsed = time.monotonic() - started
                        if sent < length and (
                            elapsed > DOWNLOAD_MAX_SECONDS
                            or (elapsed > DOWNLOAD_RATE_GRACE and sent / elapsed < DOWNLOAD_MIN_RATE)
                        ):
                            break
                    completed = sent == length
                    # free the slot as soon as the last byte is written
                    downloads.release(session_id)
                    released = True
            except FileNotFoundError:
                if not headers_sent:
                    return self._error(404, "APK_NOT_FOUND")
                self.close_connection = True
            except Exception:
                if not headers_sent:
                    raise
                self.close_connection = True  # mid-stream failure: never write JSON into the body
            finally:
                if not released:
                    downloads.release(session_id)
                try:
                    auth.audit(
                        "apk_download", username=username, ip=self._ip, session_id=session_id,
                        fields={"version_code": version_code, "range_start": start,
                                "bytes_sent": sent, "completed": completed},
                    )
                except OSError:
                    pass

        def _data(self, path: str, query_string: str, is_token_route: bool) -> None:
            query = parse_qs(query_string, keep_blank_values=True)
            if path == "/api/v1/runs":
                return self._model_call(read_model, "runs", "runs", {})
            raw_run_ids = query.get("run_id", [])
            if len(raw_run_ids) > 1 or (raw_run_ids and not raw_run_ids[0]):
                return self._error(400, "INVALID_RUN_ID")
            try:
                selected = read_model.select_run(raw_run_ids[0] if raw_run_ids else None)
            except InvalidRunIdError:
                return self._error(400, "INVALID_RUN_ID")
            except UnknownRunIdError:
                return self._error(404, "RUN_NOT_FOUND")
            if is_token_route:
                token_id = unquote(path[len(TOKEN_PREFIX):])
                if not token_id or len(token_id) > MAX_TOKEN_ID or "\x00" in token_id:
                    return self._error(404, "TOKEN_NOT_FOUND")
                token = selected.token(token_id)
                if not token:
                    return self._error(404, "TOKEN_NOT_FOUND")
                return self._send(200, sanitizer.clean(token))
            endpoint = ROUTES[path][2]
            kwargs: dict[str, Any] = {}
            if endpoint in V1_ENDPOINTS:
                return self._v1_data(selected, endpoint, query)
            if endpoint in LIMITS:
                default, maximum = LIMITS[endpoint]
                raw = query.get("limit", [str(default)])
                if len(raw) != 1 or not _LIMIT_RE.fullmatch(raw[0]) or not 1 <= int(raw[0]) <= maximum:
                    return self._error(400, "INVALID_LIMIT")
                kwargs["limit"] = int(raw[0])
            self._model_call(selected, endpoint, endpoint, kwargs)

        def _v1_data(self, selected: Any, endpoint: str, query: dict[str, list[str]]) -> None:
            """V1 provenance routes: read-only, Solana scope, 404 V1_ONLY for legacy runs."""
            if not getattr(selected, "is_provenance_v1", False):
                return self._error(404, "V1_ONLY")
            if endpoint == "admissions":
                limit_default, limit_max = LIMITS["admissions"]
                raw = query.get("limit", [str(limit_default)])
                if len(raw) != 1 or not _LIMIT_RE.fullmatch(raw[0]) or not 1 <= int(raw[0]) <= limit_max:
                    return self._error(400, "INVALID_LIMIT")
                raw_offset = query.get("offset", ["0"])
                if (len(raw_offset) != 1 or not _OFFSET_RE.fullmatch(raw_offset[0])
                        or int(raw_offset[0]) > MAX_ADMISSION_OFFSET):
                    return self._error(400, "INVALID_OFFSET")
                raw_state = query.get("state", [None])
                state = raw_state[0]
                if len(raw_state) != 1 or (state is not None and state not in _STATE_VALUES):
                    return self._error(400, "INVALID_STATE")
                if state == "curve":
                    state = "launch_curve"
                payload = selected.admissions(
                    limit=int(raw[0]), offset=int(raw_offset[0]), chain="solana", state=state,
                )
                validate_dashboard_payload_v1("admissions", payload)
                return self._send(200, sanitizer.clean(v1_views.solana_admissions(payload)))
            if endpoint == "admission_profile":
                return self._send(200, sanitizer.clean(v1_views.admission_profile(selected)))
            if endpoint == "reference_coverage":
                return self._send(200, sanitizer.clean(v1_views.reference_coverage(selected)))
            if endpoint == "replay_evidence":
                return self._send(200, sanitizer.clean(v1_views.replay_evidence(selected)))
            payload = getattr(selected, endpoint)()
            validate_dashboard_payload_v1(endpoint, payload)
            if endpoint == "candidate_register":
                payload = v1_views.solana_register(payload)
            self._send(200, sanitizer.clean(payload))

        def _model_call(self, model: Any, method: str, endpoint: str, kwargs: dict[str, Any]) -> None:
            payload = getattr(model, method)(**kwargs)
            validate_dashboard_payload_v1(endpoint, payload)
            self._send(200, sanitizer.clean(payload))

        def do_GET(self) -> None: self._handle()
        def do_POST(self) -> None: self._handle()
        def do_PUT(self) -> None: self._handle()
        def do_PATCH(self) -> None: self._handle()
        def do_DELETE(self) -> None: self._handle()
        def do_HEAD(self) -> None: self._handle()
        def do_OPTIONS(self) -> None: self._handle()

        def log_message(self, format: str, *args: Any) -> None:  # never log requests
            return

    return MobileApiHandler


def make_server(
    read_model: Any, auth: AuthService, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT, *,
    tls_cert: str | Path | None = None, tls_key: str | Path | None = None,
    sanitizer: PathSanitizer | None = None, max_connections: int = MAX_CONNECTIONS,
    max_connections_per_ip: int = MAX_CONNECTIONS_PER_IP, updates: UpdateStore | None = None,
) -> MobileApiServer:
    if bool(tls_cert) != bool(tls_key):
        raise ValueError("--tls-cert and --tls-key must be given together")
    handler = create_handler(read_model, auth, tls=bool(tls_cert), sanitizer=sanitizer, updates=updates)
    max_conn, max_per_ip = max_connections, max_connections_per_ip
    class Server(MobileApiServer):
        max_connections = max_conn
        max_connections_per_ip = max_per_ip
        address_family = socket.AF_INET6 if ":" in host else socket.AF_INET
    server = Server((host, port), handler)
    if tls_cert:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        try:
            context.load_cert_chain(str(tls_cert), str(tls_key))
        except Exception:
            server.server_close()
            raise
        # Handshake happens lazily in the per-connection thread, so a stalled
        # client cannot block the accept loop.
        server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    return server


__all__ = ["CAPABILITIES", "ROUTES", "create_handler", "make_server", "MobileApiServer"]
