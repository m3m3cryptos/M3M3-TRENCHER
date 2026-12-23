"""Users, sessions, tokens, throttling and audit log for the mobile API.

State lives only under ``<repository-root>/config/local/mobile_api/``.  Tokens
are opaque random strings; only their SHA-256 digests are stored.  Passwords
are stored as salted scrypt hashes.  Nothing here touches campaign data.
"""
from __future__ import annotations

from contextlib import contextmanager
import copy
from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import threading
import time
from typing import Any, Callable, Iterator

from concurrent.futures import ThreadPoolExecutor

from ..core.atomic_replace_v1 import replace_with_retry
from .filelock import InterProcessLock, LockTimeout
from .ratelimit import SlidingWindowLimiter

STATE_SUBDIR = Path("config") / "local" / "mobile_api"
ACCESS_TTL = 900
REFRESH_TTL = 2_592_000
MIN_PASSWORD = 12
MAX_PASSWORD = 256
LOGIN_MAX_FAILURES = 5
LOGIN_WINDOW = 900
LOGIN_LOCKOUT = 900
MAX_SESSIONS_PER_USER = 10
MAX_FAILURE_KEYS = 10_000
AUDIT_MAX_BYTES = 10 * 1024 * 1024
AUDIT_KEEP = 5
SCRYPT_SLOTS = 3
SCRYPT_WAIT = 1.0
LOGIN_GLOBAL_RATE = (30, 60.0)
LOCK_TIMEOUT = 5.0
LOGIN_IP_RATE = (10, 60.0)
REPLACE_SECONDS = 2.0
IO_RETRIES = 3
IO_RETRY_DELAY = 0.02
RETIRED_KEEP = 8
SCRYPT_PARAMS = {"n": 2 ** 15, "r": 8, "p": 1, "dklen": 32}
USERNAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,63}$")
TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{16,128}$")


class AuthError(Exception):
    def __init__(self, status: int, code: str, retry_after: int | None = None) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.retry_after = retry_after


class StateError(ValueError):
    """Invalid operator input for a CLI state operation."""


def state_dir_for(repository_root: str | Path) -> Path:
    return Path(repository_root).resolve() / STATE_SUBDIR


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def normalize_username(name: Any) -> str | None:
    if not isinstance(name, str):
        return None
    value = name.strip().lower()
    return value if USERNAME_RE.fullmatch(value) else None


def _scrypt(password: str, salt: bytes, params: dict[str, int]) -> bytes:
    n, r, p = params["n"], params["r"], params["p"]
    return hashlib.scrypt(
        password.encode("utf-8"), salt=salt, n=n, r=r, p=p,
        dklen=params["dklen"], maxmem=128 * n * r * 2 + 1024 * 1024,
    )


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _best_effort_chmod(path: Path, mode: int) -> None:
    try:
        os.chmod(path, mode)
    except OSError:
        pass


class AuthService:
    def __init__(
        self, state_dir: str | Path, *, clock: Callable[[], float] = time.time,
        scrypt_n: int | None = None, max_failure_keys: int = MAX_FAILURE_KEYS,
        audit_max_bytes: int = AUDIT_MAX_BYTES, scrypt_slots: int = SCRYPT_SLOTS,
        login_rate: tuple[int, float] = LOGIN_GLOBAL_RATE, lock_timeout: float = LOCK_TIMEOUT,
        ip_login_rate: tuple[int, float] = LOGIN_IP_RATE, replace_seconds: float | None = None,
    ) -> None:
        self.state_dir = Path(state_dir)
        self.clock = clock
        self.params = dict(SCRYPT_PARAMS)
        if scrypt_n is not None:
            self.params["n"] = scrypt_n
        self.max_failure_keys = max_failure_keys
        self.audit_max_bytes = audit_max_bytes
        self.lock_timeout = lock_timeout
        self._lock = threading.RLock()
        self._scrypt_slots = threading.BoundedSemaphore(scrypt_slots)
        self._login_rate = SlidingWindowLimiter(login_rate[0], login_rate[1], lambda: self.clock(), max_keys=4)
        self._ip_login_rate = SlidingWindowLimiter(ip_login_rate[0], ip_login_rate[1], lambda: self.clock())
        self._replace_seconds = replace_seconds
        # Long-lived workers: scrypt memory is allocated by a fixed set of threads.
        self._pool = ThreadPoolExecutor(max_workers=scrypt_slots, thread_name_prefix="m3m3-scrypt")
        self._cache: dict[str, tuple[tuple[int, int], dict[str, Any]]] = {}
        self._failures: dict[tuple[str, str], dict[str, Any]] = {}
        self._last_prune = 0.0
        self._txn_depth = 0
        self._file_lock: InterProcessLock | None = None
        self.state_dir.mkdir(parents=True, exist_ok=True)
        _best_effort_chmod(self.state_dir, 0o700)
        self._dummy_salt = secrets.token_bytes(16)
        self._dummy_hash = _scrypt(secrets.token_urlsafe(16), self._dummy_salt, self.params)

    # ---- locking ----------------------------------------------------------
    @contextmanager
    def _txn(self) -> Iterator[None]:
        """Thread lock + inter-process lock; reads inside always come from disk."""
        with self._lock:
            if self._txn_depth == 0:
                lock = InterProcessLock(self._path("sessions.lock"), self.lock_timeout)
                try:
                    lock.acquire()
                except LockTimeout as error:
                    raise StateError(str(error)) from None
                self._file_lock = lock
                self._cache.clear()
            self._txn_depth += 1
            try:
                yield
            finally:
                self._txn_depth -= 1
                if self._txn_depth == 0 and self._file_lock is not None:
                    self._file_lock.release()
                    self._file_lock = None

    # ---- file helpers -------------------------------------------------
    def _path(self, name: str) -> Path:
        return self.state_dir / name

    def _read(self, name: str, default: dict[str, Any], *, copy_result: bool = True) -> dict[str, Any]:
        path = self._path(name)
        try:
            stat = self._io(path.stat)
        except FileNotFoundError:
            return copy.deepcopy(default)
        signature = (stat.st_mtime_ns, stat.st_size)
        cached = self._cache.get(name)
        if not cached or cached[0] != signature:
            try:
                data = json.loads(self._io(lambda: path.read_text(encoding="utf-8")))
            except ValueError:
                raise StateError(f"cannot read state file {name}") from None
            if not isinstance(data, dict):
                raise StateError(f"state file {name} is malformed")
            self._cache[name] = cached = (signature, data)
        return copy.deepcopy(cached[1]) if copy_result else cached[1]

    def _read_disk(self, name: str) -> dict[str, Any]:
        path = self._path(name)
        try:
            return json.loads(self._io(lambda: path.read_text(encoding="utf-8")))
        except ValueError:
            raise StateError(f"cannot read state file {name}") from None

    @staticmethod
    def _io(operation: Callable[[], Any]) -> Any:
        """Run a read; retry transient OSErrors briefly, then fail closed."""
        for attempt in range(IO_RETRIES):
            try:
                return operation()
            except FileNotFoundError:
                raise
            except OSError:
                if attempt == IO_RETRIES - 1:
                    raise StateError("state files are temporarily unavailable") from None
                time.sleep(IO_RETRY_DELAY)

    def _write(self, name: str, data: dict[str, Any]) -> None:
        path = self._path(name)
        tmp = path.with_name(f".{name}.{secrets.token_hex(4)}.tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(data, sort_keys=True, indent=1))
                handle.flush()
                os.fsync(handle.fileno())
            _best_effort_chmod(tmp, 0o600)
            replace_with_retry(
                tmp, path, max_total_seconds=(
                    REPLACE_SECONDS if self._replace_seconds is None else self._replace_seconds),
            )
        except BaseException:
            self._cache.pop(name, None)
            try:
                tmp.unlink()
            except OSError:
                pass
            raise
        self._cache.pop(name, None)

    def _users(self, *, copy_result: bool = True) -> dict[str, Any]:
        return self._read("users.json", {"users": {}}, copy_result=copy_result)

    def _sessions(self, *, copy_result: bool = True) -> dict[str, Any]:
        return self._read("sessions.json", {"sessions": {}}, copy_result=copy_result)

    # ---- instance + audit ---------------------------------------------
    def instance_id(self) -> str:
        with self._txn():
            data = self._read("instance.json", {})
            value = data.get("instance_id")
            if isinstance(value, str) and re.fullmatch(r"m3m3-[0-9a-f]{16}", value):
                return value
            value = "m3m3-" + secrets.token_hex(8)
            self._write("instance.json", {"instance_id": value, "created_at": _iso(self.clock())})
            return value

    def _rotate_audit(self, path: Path) -> None:
        try:
            with self._txn():
                if path.stat().st_size < self.audit_max_bytes:
                    return
                for index in range(AUDIT_KEEP - 1, 0, -1):
                    source = path.with_name(f"{path.name}.{index}")
                    if source.exists():
                        replace_with_retry(source, path.with_name(f"{path.name}.{index + 1}"), max_total_seconds=0.5)
                replace_with_retry(path, path.with_name(f"{path.name}.1"), max_total_seconds=0.5)
        except (StateError, OSError):
            pass  # rotation is best effort; appending continues

    def audit(
        self, event: str, *, username: str | None = None, ip: str | None = None,
        session_id: str | None = None, reason: str | None = None,
        fields: dict[str, int | bool] | None = None,
    ) -> None:
        record: dict[str, Any] = {"ts": _iso(self.clock()), "event": event}
        if username:
            record["username"] = username[:64]
        if ip:
            record["ip"] = ip[:64]
        if session_id:
            record["session"] = session_id[:8]
        if reason:
            record["reason"] = reason[:40]
        for key, value in (fields or {}).items():  # numbers and flags only, never free text
            if isinstance(value, (bool, int)):
                record[str(key)[:40]] = value
        line = json.dumps(record, sort_keys=True) + "\n"
        with self._lock:
            path = self._path("audit.jsonl")
            try:
                if path.stat().st_size >= self.audit_max_bytes:
                    self._rotate_audit(path)
            except OSError:
                pass
            new = not path.exists()
            with open(path, "a", encoding="utf-8") as handle:
                handle.write(line)
            if new:
                _best_effort_chmod(path, 0o600)

    # ---- user administration (CLI) ---------------------------------------
    def _check_password_policy(self, password: Any) -> None:
        if not isinstance(password, str) or len(password) < MIN_PASSWORD:
            raise StateError(f"password must be at least {MIN_PASSWORD} characters")
        if len(password) > MAX_PASSWORD:
            raise StateError(f"password must be at most {MAX_PASSWORD} characters")

    def _make_credential(self, password: str) -> dict[str, Any]:
        salt = secrets.token_bytes(16)
        return {"scrypt": dict(self.params), "salt": salt.hex(), "hash": _scrypt(password, salt, self.params).hex()}

    def add_user(self, username: str, password: str) -> str:
        name = normalize_username(username)
        if name is None:
            raise StateError("username must match [a-z0-9][a-z0-9_.-]{0,63}")
        self._check_password_policy(password)
        credential = self._make_credential(password)
        with self._txn():
            users = self._users()
            if name in users.get("users", {}):
                raise StateError("user already exists")
            users.setdefault("users", {})[name] = {
                **credential, "disabled": False, "created_at": _iso(self.clock()),
            }
            self._write("users.json", users)
        return name

    def set_password(self, username: str, password: str) -> None:
        name = normalize_username(username)
        self._check_password_policy(password)
        credential = self._make_credential(password)
        with self._txn():
            users = self._users()
            if name is None or name not in users.get("users", {}):
                raise StateError("unknown user")
            users["users"][name].update(credential)
            self._write("users.json", users)
            self._revoke(lambda sid, s: s["username"] == name, "password_changed", "cli")

    def set_disabled(self, username: str, disabled: bool) -> None:
        name = normalize_username(username)
        with self._txn():
            users = self._users()
            if name is None or name not in users.get("users", {}):
                raise StateError("unknown user")
            users["users"][name]["disabled"] = disabled
            self._write("users.json", users)
            if disabled:
                self._revoke(lambda sid, s: s["username"] == name, "user_disabled", "cli")

    def list_users(self) -> list[dict[str, Any]]:
        with self._txn():
            users = self._users(copy_result=False).get("users", {})
            return [
                {"username": n, "disabled": bool(u.get("disabled")), "created_at": u.get("created_at")}
                for n, u in sorted(users.items())
            ]

    # ---- sessions ---------------------------------------------------------
    def _revoke(
        self, predicate: Callable[[str, dict[str, Any]], bool], reason: str, ip: str | None,
    ) -> int:
        """Revoke matching live sessions (by id), persist, and confirm from disk."""
        with self._txn():
            data = self._sessions()
            now = self.clock()
            hit = [
                (sid, s["username"]) for sid, s in data.get("sessions", {}).items()
                if s.get("revoked_at") is None and predicate(sid, s)
            ]
            if not hit:
                return 0
            for sid, _ in hit:
                data["sessions"][sid]["revoked_at"] = now
                data["sessions"][sid]["revoked_reason"] = reason
            self._save_sessions(data)
            stored = self._read_disk("sessions.json").get("sessions", {})
            if any(stored.get(sid, {}).get("revoked_at") is None for sid, _ in hit):
                raise StateError("revoke could not be confirmed on disk")
            for sid, username in hit:
                self.audit("revoke", username=username, ip=ip, session_id=sid, reason=reason)
            return len(hit)

    def _save_sessions(self, data: dict[str, Any]) -> None:
        now = self.clock()
        keep: dict[str, Any] = {}
        for sid, s in data.get("sessions", {}).items():
            end = s["revoked_at"] if s.get("revoked_at") is not None else s["refresh_expires"]
            if end > now - 86_400:
                keep[sid] = s
        data["sessions"] = keep
        self._write("sessions.json", data)

    def list_sessions(self) -> list[dict[str, Any]]:
        with self._txn():
            now = self.clock()
            rows = []
            sessions = self._sessions(copy_result=False).get("sessions", {})
            for sid, s in sorted(sessions.items(), key=lambda kv: kv[1]["created_at"]):
                if s.get("revoked_at") is not None:
                    state = "revoked"
                elif s["refresh_expires"] <= now:
                    state = "expired"
                else:
                    state = "active"
                rows.append({
                    "session_id": sid, "username": s["username"], "state": state,
                    "created_at": _iso(s["created_at"]), "access_expires_at": _iso(s["access_expires"]),
                    "refresh_expires_at": _iso(s["refresh_expires"]),
                })
            return rows

    def revoke_sessions(self, prefix: str | None = None, *, everything: bool = False) -> int:
        with self._txn():
            if everything:
                return self._revoke(lambda sid, s: True, "admin_revoke_all", "cli")
            if not prefix or len(prefix) < 4:
                raise StateError("session id prefix must have at least 4 characters")
            matches = [sid for sid in self._sessions().get("sessions", {}) if sid.startswith(prefix)]
            if not matches:
                raise StateError("no session matches that prefix")
            if len(matches) > 1:
                raise StateError("prefix is ambiguous")
            target = matches[0]
            return self._revoke(lambda sid, s: sid == target, "admin_revoke", "cli")

    def _issue(self, session: dict[str, Any]) -> dict[str, Any]:
        access = secrets.token_urlsafe(32)
        refresh = secrets.token_urlsafe(32)
        now = self.clock()
        session["access_hash"] = sha256_hex(access)
        session["access_expires"] = now + ACCESS_TTL
        session["refresh_hash"] = sha256_hex(refresh)
        session["refresh_expires"] = now + REFRESH_TTL
        return {
            "access_token": access, "access_expires_in": ACCESS_TTL,
            "refresh_token": refresh, "refresh_expires_in": REFRESH_TTL,
            "token_type": "Bearer",
        }

    # ---- login ---------------------------------------------------------------
    def _prune_failures(self, now: float) -> None:
        for k in [
            k for k, v in self._failures.items()
            if v["inflight"] == 0 and v["locked_until"] <= now
            and (v["count"] == 0 or v["first"] <= now - LOGIN_WINDOW)
        ]:
            del self._failures[k]

    def _verify(self, record: dict[str, Any] | None, password: Any) -> bool:
        """Run one bounded scrypt evaluation (same work for unknown users)."""
        if not self._scrypt_slots.acquire(timeout=SCRYPT_WAIT):
            raise AuthError(503, "BUSY", 1)
        try:
            if isinstance(password, str) and len(password) <= MAX_PASSWORD:
                if record is not None:
                    params = {k: int(record["scrypt"][k]) for k in ("n", "r", "p", "dklen")}
                    candidate = self._pool.submit(
                        lambda: _scrypt(password, bytes.fromhex(record["salt"]), params)).result()
                    return hmac.compare_digest(candidate, bytes.fromhex(record["hash"])) and not record.get("disabled")
                candidate = self._pool.submit(lambda: _scrypt(password, self._dummy_salt, self.params)).result()
                hmac.compare_digest(candidate, self._dummy_hash)
                return False
            self._pool.submit(lambda: _scrypt("x" * MIN_PASSWORD, self._dummy_salt, self.params)).result()
            return False
        finally:
            self._scrypt_slots.release()

    def login(self, username: Any, password: Any, ip: str) -> dict[str, Any]:
        name = normalize_username(username)
        key_name = name or "<invalid>"
        key = (key_name, ip)
        with self._lock:
            allowed, retry = self._ip_login_rate.allow(ip)
            if not allowed:
                raise AuthError(429, "RATE_LIMITED", retry)
            allowed, retry = self._login_rate.allow("login")
            if not allowed:
                raise AuthError(429, "RATE_LIMITED", retry)
            now = self.clock()
            if len(self._failures) > self.max_failure_keys // 2 and now - self._last_prune > 30:
                self._last_prune = now
                self._prune_failures(now)
            entry = self._failures.get(key)
            if entry is None:
                if len(self._failures) >= self.max_failure_keys:
                    self._prune_failures(now)
                    if len(self._failures) >= self.max_failure_keys:
                        self.audit("login_locked", username=key_name, ip=ip, reason="capacity")
                        raise AuthError(429, "LOGIN_LOCKED", LOGIN_LOCKOUT)
                entry = self._failures[key] = {"first": now, "count": 0, "locked_until": 0, "inflight": 0}
            if entry["locked_until"] > now:
                self.audit("login_locked", username=key_name, ip=ip, reason="locked")
                raise AuthError(429, "LOGIN_LOCKED", int(entry["locked_until"] - now) + 1)
            if entry["inflight"] == 0 and (entry["locked_until"] or entry["first"] <= now - LOGIN_WINDOW):
                entry.update(first=now, count=0, locked_until=0)
            if entry["count"] + entry["inflight"] >= LOGIN_MAX_FAILURES:
                self.audit("login_locked", username=key_name, ip=ip, reason="attempts_reserved")
                raise AuthError(429, "LOGIN_LOCKED", LOGIN_LOCKOUT)
            entry["inflight"] += 1  # reserve before hashing
            user = self._users(copy_result=False).get("users", {}).get(name) if name else None
            record = dict(user) if user else None
        try:
            ok = self._verify(record, password)
        except BaseException:
            with self._lock:
                entry["inflight"] -= 1
            raise
        with self._lock:
            now = self.clock()
            entry["inflight"] -= 1
            if not ok:
                if entry["first"] <= now - LOGIN_WINDOW and entry["inflight"] == 0:
                    entry.update(first=now, count=0)
                entry["count"] += 1
                if entry["count"] >= LOGIN_MAX_FAILURES:
                    entry["locked_until"] = now + LOGIN_LOCKOUT
                    self.audit("login_locked", username=key_name, ip=ip, reason="threshold")
                self.audit("login_fail", username=key_name, ip=ip)
                raise AuthError(401, "INVALID_CREDENTIALS")
            entry["count"] = 0
            if entry["inflight"] == 0:
                self._failures.pop(key, None)
            with self._txn():
                data = self._sessions()
                sessions = data.setdefault("sessions", {})
                mine = sorted(
                    (sid for sid, s in sessions.items() if s["username"] == name and s.get("revoked_at") is None),
                    key=lambda sid: sessions[sid]["created_at"],
                )
                capped = mine[: max(0, len(mine) - MAX_SESSIONS_PER_USER + 1)]
                for sid in capped:
                    sessions[sid]["revoked_at"] = now
                    sessions[sid]["revoked_reason"] = "session_cap"
                sid = secrets.token_hex(8)
                session = {"username": name, "created_at": now, "retired": [], "revoked_at": None}
                tokens = self._issue(session)
                sessions[sid] = session
                self._save_sessions(data)
                for old in capped:
                    self.audit("revoke", username=name, ip=ip, session_id=old, reason="session_cap")
                self.audit("login_ok", username=name, ip=ip, session_id=sid)
                return tokens

    # ---- refresh / logout / authenticate -------------------------------------------
    def refresh(self, refresh_token: Any, ip: str) -> dict[str, Any]:
        if not isinstance(refresh_token, str) or not TOKEN_RE.fullmatch(refresh_token):
            self.audit("auth_rejected", ip=ip, reason="refresh_malformed")
            raise AuthError(401, "INVALID_REFRESH_TOKEN")
        digest = sha256_hex(refresh_token)
        with self._txn():
            now = self.clock()
            data = self._sessions()
            for sid, s in data.get("sessions", {}).items():
                if digest in s.get("retired", []):
                    self._revoke(lambda x, _s, sid=sid: x == sid, "refresh_reuse", ip)
                    self.audit("refresh_reuse", username=s["username"], ip=ip, session_id=sid)
                    raise AuthError(401, "INVALID_REFRESH_TOKEN")
            for sid, s in data.get("sessions", {}).items():
                if hmac.compare_digest(s["refresh_hash"], digest):
                    user = self._users(copy_result=False).get("users", {}).get(s["username"])
                    if s.get("revoked_at") is not None or s["refresh_expires"] <= now or not user or user.get("disabled"):
                        self.audit("auth_rejected", username=s["username"], ip=ip, session_id=sid, reason="refresh_invalid")
                        raise AuthError(401, "INVALID_REFRESH_TOKEN")
                    s["retired"] = (s.get("retired", []) + [s["refresh_hash"]])[-RETIRED_KEEP:]
                    tokens = self._issue(s)
                    self._save_sessions(data)
                    self.audit("refresh", username=s["username"], ip=ip, session_id=sid)
                    return tokens
            self.audit("auth_rejected", ip=ip, reason="refresh_unknown")
            raise AuthError(401, "INVALID_REFRESH_TOKEN")

    def authenticate(self, token: str | None) -> tuple[str, str] | None:
        """Return (session_id, username) for a valid access token, else None."""
        if not token or not TOKEN_RE.fullmatch(token):
            return None
        digest = sha256_hex(token)
        with self._lock:
            now = self.clock()
            users = self._users(copy_result=False).get("users", {})
            for sid, s in self._sessions(copy_result=False).get("sessions", {}).items():
                if hmac.compare_digest(s["access_hash"], digest):
                    user = users.get(s["username"])
                    if (
                        s.get("revoked_at") is not None or s["access_expires"] <= now
                        or s["refresh_expires"] <= now or not user or user.get("disabled")
                    ):
                        return None
                    return sid, s["username"]
        return None

    def logout(self, session_id: str, ip: str) -> None:
        with self._txn():
            if self._revoke(lambda sid, s: sid == session_id, "logout", ip):
                self.audit("logout", ip=ip, session_id=session_id)
