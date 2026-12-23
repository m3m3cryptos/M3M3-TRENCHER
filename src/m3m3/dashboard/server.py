"""Dependency-free HTTP transport for the dashboard read model.

Run data is served read-only. Local configuration writes are enabled only
on a loopback bind and require a per-process token that a cross-origin page
cannot read.
"""
from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
from pathlib import Path
import secrets
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from ..campaign.local_settings_v1 import LocalSettingsErrorV1, LocalSettingsStoreV1
from ..providers.singleflight import SingleFlight
from .admission_profiles_v1 import (
    AdmissionProfileConflict, AdmissionProfileError, AdmissionProfileNotFound,
    AdmissionProfileStoreUnavailable, AdmissionProfileStoreV1,
)
from .boards_v1 import BoardStoreV1, BoardsErrorV1
from .fixture_v1 import FixtureReadModelV1
from .logs_v1 import LOGS_SCHEMA_V1, logs_payload_v1
from .read_model_v1 import (
    ADMISSION_MARKET_STATES, TOKEN_SORT_FIELDS, DashboardReadModelV1, InvalidRunIdError, UnknownRunIdError,
    validate_dashboard_payload_v1,
)


STATIC_ROOT = Path(__file__).with_name("static")
API_ROUTES = {
    "/api/v1/runs": "runs",
    "/api/v1/status": "status", "/api/v1/tokens": "tokens",
    "/api/v1/decisions": "decisions", "/api/v1/providers": "providers",
    "/api/v1/readiness": "readiness", "/api/v1/outcomes": "outcomes",
    "/api/v1/activity": "activity", "/api/v1/analytics": "analytics",
    "/api/v1/engines": "engines", "/api/v1/coverage": "coverage_timeline",
}
PROVENANCE_ROUTES = {
    "/api/v1/admissions": "admissions",
    "/api/v1/candidate-register": "candidate_register",
    "/api/v1/outcome-reference": "outcome_reference",
    "/api/v1/cycle-profile": "cycle_profile",
}
SECURITY_HEADERS = {
    "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer", "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data: https://gmgn.ai https://assets.geckoterminal.com https://coin-images.coingecko.com; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
}
SETTINGS_TOKEN_HEADER = "X-M3M3-Settings-Token"
MAX_SETTINGS_BODY = 16 * 1024
LOOPBACK_NAMES = {"localhost", "127.0.0.1", "::1", "[::1]"}
ADMISSION_PROFILES_PATH = "/api/v1/admission-profiles"


def is_loopback_host(host: str) -> bool:
    if host in LOOPBACK_NAMES:
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON key")
    return result


def _invalid_json_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant {value}")


def create_handler(
    read_model: Any, static_root: Path = STATIC_ROOT, *,
    settings_store: LocalSettingsStoreV1 | None = None,
    settings_token: str | None = None,
    loopback_host_only: bool = True,
) -> type[BaseHTTPRequestHandler]:
    flights = SingleFlight()
    writable = settings_store is not None and bool(settings_token)
    board_store = BoardStoreV1(settings_store.root) if settings_store is not None else None
    profiles_store = AdmissionProfileStoreV1(settings_store.root) if settings_store is not None else None

    class ReadOnlyDashboardHandler(BaseHTTPRequestHandler):
        server_version = "M3M3Dashboard/1"

        def _send(self, status: int, body: bytes, content_type: str, *, filename: str | None = None) -> None:
            self.send_response(status); self.send_header("Content-Type", content_type); self.send_header("Content-Length", str(len(body)))
            for name, value in SECURITY_HEADERS.items(): self.send_header(name, value)
            if filename:
                self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.end_headers()
            if self.command != "HEAD": self.wfile.write(body)

        def _json(self, status: int, payload: Any) -> None:
            self._send(status, json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

        def _host_rejected(self) -> bool:
            """Reject non-loopback Host headers on a loopback bind (DNS rebinding)."""
            if not loopback_host_only:
                return False
            try:
                host = urlsplit("//" + self.headers.get("Host", "")).hostname or ""
            except ValueError:
                host = ""
            if is_loopback_host(host):
                return False
            if self.command == "POST":
                self._read_body()
            self.close_connection = True
            self._json(HTTPStatus.MISDIRECTED_REQUEST, {"error": "HOST_REJECTED"})
            return True

        def _route(self) -> None:
            if self._host_rejected():
                return
            parsed = urlsplit(self.path); path = parsed.path
            query = parse_qs(parsed.query, keep_blank_values=True)
            if path == "/api/v1/settings":
                if settings_store is None:
                    return self._json(HTTPStatus.NOT_FOUND, {"error": "SETTINGS_UNAVAILABLE"})
                return self._json(HTTPStatus.OK, {
                    **settings_store.payload(), "write_enabled": writable,
                    "write_token": settings_token if writable else None,
                })
            if path == "/api/v1/boards":
                if board_store is None:
                    return self._json(HTTPStatus.NOT_FOUND, {"error": "BOARDS_UNAVAILABLE"})
                return self._json(HTTPStatus.OK, {**board_store.payload(), "write_enabled": writable})
            if path == ADMISSION_PROFILES_PATH:
                return self._profiles_read(query)
            if path == "/api/v1/runs":
                payload = read_model.runs()
                validate_dashboard_payload_v1("runs", payload)
                return self._json(HTTPStatus.OK, payload)
            assets = {"/": ("index.html", "text/html; charset=utf-8"), "/index.html": ("index.html", "text/html; charset=utf-8"), "/app.js": ("app.js", "text/javascript; charset=utf-8"), "/styles.css": ("styles.css", "text/css; charset=utf-8")}
            if path in assets:
                name, content_type = assets[path]
                try: return self._send(HTTPStatus.OK, (static_root / name).read_bytes(), content_type)
                except OSError: return self._json(HTTPStatus.NOT_FOUND, {"error": "ASSET_UNAVAILABLE"})
            raw_run_ids = query.get("run_id", [])
            if len(raw_run_ids) > 1 or (raw_run_ids and not raw_run_ids[0]):
                return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_RUN_ID"})
            try:
                selected_model = read_model.select_run(
                    raw_run_ids[0] if raw_run_ids else None,
                )
            except InvalidRunIdError:
                return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_RUN_ID"})
            except UnknownRunIdError:
                return self._json(HTTPStatus.NOT_FOUND, {"error": "RUN_NOT_FOUND"})
            is_provenance_v1 = getattr(selected_model, "is_provenance_v1", False)
            endpoint = API_ROUTES.get(path) or PROVENANCE_ROUTES.get(path)
            if endpoint and (path in API_ROUTES or is_provenance_v1):
                method = getattr(selected_model, endpoint)
                kwargs = {}
                if endpoint in {"tokens", "activity", "admissions"}:
                    raw = query.get(
                        "limit", ["200" if endpoint == "activity" else "50"],
                    )[0]
                    try: limit = int(raw)
                    except ValueError: return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_LIMIT"})
                    kwargs["limit"] = max(1, min(limit, 500 if endpoint == "activity" else 200))
                    if endpoint == "admissions":
                        try: offset = int(query.get("offset", ["0"])[0])
                        except ValueError: return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_OFFSET"})
                        if not 0 <= offset <= 2**31 - 1:
                            return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_OFFSET"})
                        state = query.get("state", [None])[0]
                        if state == "curve":
                            state = "launch_curve"
                        if state is not None and state not in ADMISSION_MARKET_STATES:
                            return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_STATE"})
                        kwargs.update(offset=offset, chain=query.get("chain", [None])[0], state=state)
                    elif endpoint == "tokens":
                        for name in ("chain", "decision"):
                            value = query.get(name, [""])[0]
                            if value:
                                kwargs[name] = value
                        sorts = query.get("sort", [])
                        directions = query.get("direction", [])
                        searches = query.get("q", [])
                        if sorts and (len(sorts) != 1 or sorts[0] not in TOKEN_SORT_FIELDS):
                            return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_SORT"})
                        if directions and (len(directions) != 1 or directions[0] not in {"asc", "desc"} or not sorts):
                            return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_SORT_DIRECTION"})
                        if searches and (len(searches) != 1 or len(searches[0]) > 256):
                            return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_SEARCH"})
                        if sorts:
                            kwargs.update(sort=sorts[0], direction=directions[0] if directions else "desc")
                        if searches and searches[0].strip():
                            kwargs["search"] = searches[0]
                payload = flights.do(
                    (selected_model.run_id, path, tuple(kwargs.items())), lambda: method(**kwargs),
                )
                validate_dashboard_payload_v1(endpoint, payload)
                return self._json(HTTPStatus.OK, payload)
            if path == "/api/v1/logs":
                paths = getattr(selected_model, "paths", None)
                if paths is None:
                    return self._json(HTTPStatus.OK, {
                        "schema_version": LOGS_SCHEMA_V1, "run_id": selected_model.run_id, "services": [],
                    })
                service = query.get("service", [None])[0]
                raw_cursor = query.get("cursor", [None])[0]
                try:
                    cursor = None if raw_cursor in (None, "") else int(raw_cursor)
                except ValueError:
                    return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_CURSOR"})
                try:
                    payload = logs_payload_v1(
                        paths.repository_root, paths.run_id, paths.campaign, paths.orchestration,
                        service=service, cursor=cursor, provenance_v1=is_provenance_v1,
                    )
                except KeyError:
                    return self._json(HTTPStatus.NOT_FOUND, {"error": "LOG_SERVICE_NOT_FOUND"})
                return self._json(HTTPStatus.OK, payload)
            prefix = "/api/v1/tokens/"
            if path.startswith(prefix):
                token_id = unquote(path[len(prefix):])
                token = flights.do(
                    (selected_model.run_id, prefix, token_id), lambda: selected_model.token(token_id),
                )
                return self._json(HTTPStatus.OK if token else HTTPStatus.NOT_FOUND, token or {"error": "TOKEN_NOT_FOUND"})
            return self._json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND"})

        def do_GET(self) -> None: self._route()
        def do_HEAD(self) -> None: self._route()

        def _read_body(self) -> bytes | None:
            # Always consume a bounded body before answering, or the client
            # sees a reset instead of the rejection.
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                return None
            if not 0 <= length <= MAX_SETTINGS_BODY:
                self.close_connection = True
                return None
            return self.rfile.read(length)

        def _authorized_json(self, *, strict_object: bool = False) -> Any:
            """Return the parsed body of an authorized local write, else answer and return None."""
            raw = self._read_body()
            if raw is None or not raw:
                self._json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "INVALID_BODY_SIZE"}); return None
            if not writable:
                self._json(HTTPStatus.FORBIDDEN, {"error": "SETTINGS_READ_ONLY"}); return None
            origin = self.headers.get("Origin")
            if origin:
                try:
                    allowed_origin = is_loopback_host(urlsplit(origin).hostname or "")
                except ValueError:
                    allowed_origin = False
                if not allowed_origin:
                    self._json(HTTPStatus.FORBIDDEN, {"error": "ORIGIN_REJECTED"}); return None
            token = self.headers.get(SETTINGS_TOKEN_HEADER, "")
            if not token.isascii() or not secrets.compare_digest(token, settings_token or ""):
                self._json(HTTPStatus.FORBIDDEN, {"error": "SETTINGS_TOKEN_REJECTED"}); return None
            if not self.headers.get("Content-Type", "").startswith("application/json"):
                self._json(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "JSON_REQUIRED"}); return None
            try:
                if not strict_object:
                    return json.loads(raw.decode("utf-8"))
                body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object,
                                  parse_constant=_invalid_json_constant)
                if not isinstance(body, dict):
                    raise ValueError("expected a JSON object")
                return body
            except (ValueError, RecursionError):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON"}); return None

        def _profiles_error(self, error: AdmissionProfileError) -> None:
            if isinstance(error, AdmissionProfileStoreUnavailable):
                status, code = HTTPStatus.SERVICE_UNAVAILABLE, "ADMISSION_PROFILES_UNAVAILABLE"
            elif isinstance(error, AdmissionProfileConflict):
                status, code = HTTPStatus.CONFLICT, "ADMISSION_PROFILE_CONFLICT"
            elif isinstance(error, AdmissionProfileNotFound):
                status, code = HTTPStatus.NOT_FOUND, "ADMISSION_PROFILE_NOT_FOUND"
            else:
                status, code = HTTPStatus.UNPROCESSABLE_ENTITY, "ADMISSION_PROFILE_REJECTED"
            self._json(status, {"error": code, "message": str(error)})

        def _profiles_read(self, query: dict[str, list[str]]) -> None:
            if profiles_store is None:
                return self._json(HTTPStatus.NOT_FOUND, {"error": "ADMISSION_PROFILES_UNAVAILABLE"})
            try:
                if not query:
                    return self._json(HTTPStatus.OK, {**profiles_store.payload(), "write_enabled": writable})
                if len(query) != 1 or any(key not in {"digest", "export"} or len(values) != 1 for key, values in query.items()):
                    return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_PROFILE_QUERY"})
                key, (digest,) = next(iter(query.items()))
                record = profiles_store.version(digest)
                if key == "export":
                    profile = record["profile"]
                    body = (json.dumps(profile, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
                    return self._send(HTTPStatus.OK, body, "application/json; charset=utf-8",
                                      filename=f"admission-profile-v{profile['version']}.json")
                return self._json(HTTPStatus.OK, record)
            except AdmissionProfileError as error:
                return self._profiles_error(error)

        def _profiles_write(self, query: str) -> None:
            body = self._authorized_json(strict_object=True)
            if body is None:
                return
            if query:
                return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_PROFILE_QUERY"})
            try:
                return self._json(HTTPStatus.OK, {**profiles_store.update(body), "write_enabled": True})
            except AdmissionProfileError as error:
                return self._profiles_error(error)

        def _boards_write(self) -> None:
            body = self._authorized_json()
            if body is None:
                return
            try:
                board_store.save(body)
            except BoardsErrorV1 as error:
                return self._json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "BOARDS_REJECTED", "message": str(error)})
            return self._json(HTTPStatus.OK, {**board_store.payload(), "write_enabled": True})

        def _settings_write(self) -> None:
            body = self._authorized_json()
            if body is None:
                return
            if not isinstance(body, dict) or not body or set(body) - {"campaign", "secrets"}:
                return self._json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_SETTINGS_SECTION"})
            try:
                if "campaign" in body:
                    settings_store.update_campaign(body["campaign"])
                if "secrets" in body:
                    settings_store.update_secrets(body["secrets"])
            except LocalSettingsErrorV1 as error:
                return self._json(HTTPStatus.UNPROCESSABLE_ENTITY, {
                    "error": "SETTINGS_REJECTED", "message": str(error),
                })
            return self._json(HTTPStatus.OK, {
                **settings_store.payload(), "write_enabled": True, "write_token": settings_token,
            })

        def do_POST(self) -> None:
            if self._host_rejected():
                return
            parsed = urlsplit(self.path)
            if parsed.path == "/api/v1/settings":
                return self._settings_write()
            if parsed.path == "/api/v1/boards" and board_store is not None:
                return self._boards_write()
            if parsed.path == ADMISSION_PROFILES_PATH and profiles_store is not None:
                return self._profiles_write(parsed.query)
            self._read_body()
            self._json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "READ_ONLY_API"})
        def do_PUT(self) -> None: self._json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "READ_ONLY_API"})
        def do_PATCH(self) -> None: self._json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "READ_ONLY_API"})
        def do_DELETE(self) -> None: self._json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "READ_ONLY_API"})
        def log_message(self, format: str, *args: Any) -> None:  # pragma: no cover
            return
    return ReadOnlyDashboardHandler


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="m3m3-dashboard")
    parser.add_argument("--mode", choices=("real", "fixture"), default="real")
    parser.add_argument("--repository-root", type=Path, default=Path.cwd())
    parser.add_argument("--run-id")
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--host", default="127.0.0.1", help="Use 0.0.0.0 explicitly for trusted LAN access")
    parser.add_argument("--port", type=int, default=8765)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    model = FixtureReadModelV1(args.fixture) if args.mode == "fixture" else DashboardReadModelV1(args.repository_root, args.run_id)
    # Settings writes are local-only: a LAN bind keeps them read-only.
    store = LocalSettingsStoreV1(args.repository_root)
    token = secrets.token_urlsafe(32) if is_loopback_host(args.host) else None
    server = ThreadingHTTPServer(
        (args.host, args.port),
        create_handler(
            model, settings_store=store, settings_token=token,
            loopback_host_only=is_loopback_host(args.host),
        ),
    )
    print(
        f"M3M3 dashboard mode={args.mode} run={model.run_id} "
        f"settings={'writable' if token else 'read-only'} url=http://{args.host}:{server.server_port}"
    )
    try: server.serve_forever()
    except KeyboardInterrupt: pass
    finally: server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["API_ROUTES", "SECURITY_HEADERS", "create_handler", "is_loopback_host", "main"]
