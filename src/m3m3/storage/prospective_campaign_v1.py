"""Campaign orchestration state and the local continuity barrier.

The writer lock is also the supported maintenance domain.  Campaign cycles,
mode transitions, and coordinated backup/restore/replacement tooling must use
that same domain so a supported database replacement cannot overlap an
authority-changing critical section.  The lock is a local cooperation
protocol, not a filesystem security boundary: an external process that edits
SQLite files while ignoring it cannot be stopped portably.  Functional receipt
chains and authority anchors detect such mutation at the next validation and
fail closed; they do not provide cross-database exactly-once semantics.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import threading
import time
import uuid

import psutil

from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.core.interprocess_lock_v1 import InterProcessLock, LockTimeout


class CampaignAlreadyRunningError(RuntimeError):
    def __init__(self, pid=None):
        self.pid = pid
        detail = "" if pid is None else f" pid={pid}"
        super().__init__(f"CAMPAIGN_ALREADY_RUNNING{detail}")


class CampaignMaintenanceAuthorityError(RuntimeError):
    """A continuity-sensitive operation lacks the live maintenance barrier."""


class ProspectiveCampaignMaintenanceAuthorityV1:
    """Ephemeral proof that this thread currently owns the writer barrier."""

    def __init__(self, guard):
        self._guard = guard
        self._token = guard.token
        self._owner_thread_id = threading.get_ident()
        self.domain_identity = guard.maintenance_domain_identity


def require_campaign_maintenance_authority(
        authority, *, domain_identity=None):
    """Validate a live, same-thread maintenance credential.

    The credential is intentionally not serializable.  It is valid only while
    its originating writer guard still owns the on-disk lock.
    """
    if not isinstance(
            authority, ProspectiveCampaignMaintenanceAuthorityV1):
        raise CampaignMaintenanceAuthorityError(
            "live campaign maintenance authority required")
    guard = authority._guard
    current_thread = threading.get_ident()
    owner = guard._owner()
    if (not guard.acquired
            or guard.token != authority._token
            or guard._owner_thread_id != authority._owner_thread_id
            or authority._owner_thread_id != current_thread
            or owner is None
            or owner.get("pid") != guard.pid
            or owner.get("token") != guard.token
            or owner.get("campaign_state_path") != str(guard.state_path)):
        raise CampaignMaintenanceAuthorityError(
            "campaign maintenance authority is stale or not owned")
    if (domain_identity is not None
            and authority.domain_identity != domain_identity):
        raise CampaignMaintenanceAuthorityError(
            "campaign maintenance authority domain mismatch")
    return authority


def _pid_alive(pid):
    if type(pid) is not int or pid < 1:
        return False
    if os.name == "nt":
        # On Windows, os.kill(pid, 0) is not a harmless existence probe:
        # Python maps non-console-control signals to TerminateProcess. Use
        # a query-only process handle instead so lock inspection cannot kill
        # the writer it is trying to protect.
        try:
            import ctypes
            synchronize = 0x00100000
            error_invalid_parameter = 87
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = (
                ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong)
            kernel32.OpenProcess.restype = ctypes.c_void_p
            kernel32.CloseHandle.argtypes = (ctypes.c_void_p,)
            kernel32.CloseHandle.restype = ctypes.c_int
            kernel32.WaitForSingleObject.argtypes = (ctypes.c_void_p, ctypes.c_ulong)
            kernel32.WaitForSingleObject.restype = ctypes.c_ulong
            handle = kernel32.OpenProcess(synchronize, False, pid)
            if handle:
                try:
                    # An exited process may still have open handles and a PID.
                    return kernel32.WaitForSingleObject(handle, 0) != 0
                finally:
                    kernel32.CloseHandle(handle)
            return ctypes.get_last_error() != error_invalid_parameter
        except (AttributeError, OSError):
            # Fail closed: if Windows process inspection itself is unavailable,
            # do not reclaim a lock that may still belong to a live writer.
            return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


class ProspectiveCampaignWriterGuardV1:
    """Atomic local single-writer guard scoped by campaign state path."""
    def __init__(self, campaign_state_path, *, pid=None, pid_checker=_pid_alive,
                 stale_unreadable_after_seconds=5, legacy_identity_path=None):
        self.state_path = Path(campaign_state_path).resolve()
        self.lock_path = self.state_path.with_suffix(
            self.state_path.suffix + ".writer.lock")
        # Replacing this file would give contenders separate OS lock domains.
        # The JSON marker remains available to legacy readers.
        self._gate = InterProcessLock(self.lock_path.with_suffix(".lock.gate"), timeout=0)
        self._process_id = None
        self.pid = os.getpid() if pid is None else pid
        if type(self.pid) is not int or self.pid < 1 or not callable(pid_checker):
            raise ValueError("valid process identity and PID checker required")
        if (type(stale_unreadable_after_seconds) is not int
                or stale_unreadable_after_seconds < 0):
            raise ValueError("stale unreadable threshold must be nonnegative")
        self.pid_checker = pid_checker
        self.legacy_identity_path = legacy_identity_path
        self.stale_unreadable_after_seconds = stale_unreadable_after_seconds
        self.token = None
        self._owner_thread_id = None
        self.maintenance_domain_identity = None

    @property
    def acquired(self):
        return self.token is not None and self._process_id == os.getpid()

    def _owner(self):
        try:
            value = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError, OSError, UnicodeError):
            return None
        required = {"pid", "token", "campaign_state_path", "created_at_epoch"}
        return value if isinstance(value, dict) and set(value) in (
            required, required | {"process_create_time"},
        ) else None

    def _owner_is_live(self, owner):
        pid = owner["pid"]
        if type(pid) is not int or pid < 1:
            return self.pid_checker(pid)
        created = owner.get("process_create_time")
        if "process_create_time" not in owner and self.legacy_identity_path is not None:
            # Legacy markers record acquisition wall time, which can roll
            # back. Use the durable manager identity as corroboration.
            try:
                manager = json.loads(self.legacy_identity_path.read_text(encoding="utf-8"))
                if (manager["pid"] == pid
                        and 0 < manager["process_create_time"] <= owner["created_at_epoch"]):
                    created = manager["process_create_time"]
            except (OSError, ValueError, KeyError, TypeError):
                pass
        if type(created) in (int, float) and 0 < created < float("inf"):
            try:
                if psutil.Process(pid).create_time() != created:
                    return False
            except (psutil.Error, OSError, ValueError):
                pass  # Keep the liveness check when identity is unknown.
        return self.pid_checker(pid)

    def acquire(self):
        if self.acquired:
            if self._owner_thread_id != threading.get_ident():
                raise CampaignAlreadyRunningError(self.pid)
            return self
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self._gate.acquire()
        except LockTimeout:
            owner = self._owner()
            raise CampaignAlreadyRunningError(owner["pid"] if owner else None) from None
        try:
            return self._acquire_marker()
        except BaseException:
            self._gate.release()
            raise

    def _acquire_marker(self):
        for _ in range(4):
            token = uuid.uuid4().hex
            payload = {"pid": self.pid, "token": token,
                       "campaign_state_path": str(self.state_path),
                       "created_at_epoch": time.time()}
            try:
                payload["process_create_time"] = psutil.Process(self.pid).create_time()
            except (psutil.Error, OSError, ValueError):
                payload["process_create_time"] = None
            try:
                descriptor = os.open(
                    self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                owner = self._owner()
                if owner is not None and self._owner_is_live(owner):
                    raise CampaignAlreadyRunningError(owner["pid"])
                if owner is None:
                    try:
                        age = time.time() - self.lock_path.stat().st_mtime
                    except FileNotFoundError:
                        continue
                    if age < self.stale_unreadable_after_seconds:
                        raise CampaignAlreadyRunningError()
                stale = self.lock_path.with_name(
                    self.lock_path.name + f".stale.{uuid.uuid4().hex}")
                try:
                    os.replace(self.lock_path, stale)
                except FileNotFoundError:
                    continue
                stale.unlink(missing_ok=True)
                continue
            try:
                with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
                    json.dump(payload, handle, sort_keys=True, separators=(",", ":"))
                    handle.flush(); os.fsync(handle.fileno())
            except BaseException:
                self.lock_path.unlink(missing_ok=True)
                raise
            self.token = token
            self._owner_thread_id = threading.get_ident()
            self._process_id = os.getpid()
            return self
        raise CampaignAlreadyRunningError()

    def release(self):
        if not self.acquired:
            return
        if self._owner_thread_id != threading.get_ident():
            raise CampaignAlreadyRunningError(self.pid)
        try:
            owner = self._owner()
            if owner is not None and owner.get("token") == self.token:
                self.lock_path.unlink(missing_ok=True)
        finally:
            self.token = None
            self._owner_thread_id = None
            self._process_id = None
            self._gate.release()

    def bind_maintenance_domain(self, domain_identity):
        """Bind this guard instance to one immutable campaign identity."""
        if not isinstance(domain_identity, str) or not domain_identity:
            raise ValueError("nonempty maintenance domain identity required")
        if (self.maintenance_domain_identity is not None
                and self.maintenance_domain_identity != domain_identity):
            raise CampaignMaintenanceAuthorityError(
                "campaign maintenance authority domain is immutable")
        self.maintenance_domain_identity = domain_identity
        return self

    def maintenance_authority(self):
        """Issue an ephemeral credential to the current lock-owning thread."""
        if not self.acquired or self._owner_thread_id != threading.get_ident():
            raise CampaignMaintenanceAuthorityError(
                "campaign writer guard must be owned by the current thread")
        authority = ProspectiveCampaignMaintenanceAuthorityV1(self)
        return require_campaign_maintenance_authority(authority)

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *exc):
        self.release()


@contextmanager
def campaign_maintenance_guard(
        campaign_state_path, *, domain_identity=None):
    """Acquire the continuity barrier for supported maintenance operations.

    Restore, replacement, and backup tooling that can change functional,
    work, authority-sidecar, or continuity-anchor state must use this context.
    Raw external filesystem mutation that ignores the lock cannot be prevented
    portably; receipt and anchor validation detect it at the next boundary.
    """
    guard = ProspectiveCampaignWriterGuardV1(campaign_state_path)
    if domain_identity is not None:
        guard.bind_maintenance_domain(domain_identity)
    with guard:
        yield guard.maintenance_authority()


class ProspectiveCampaignStateStoreV1:
    def __init__(self, state_path, log_path):
        self.state_path, self.log_path = Path(state_path), Path(log_path)
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

    def load(self):
        if not self.state_path.exists():
            return {"started_at_utc": None, "stopped_at_utc": None,
                    "cycle_count": 0, "last_successful_cycle_at_utc": None,
                    "error_count": 0}
        value = json.loads(self.state_path.read_text(encoding="utf-8"))
        allowed = {"started_at_utc", "stopped_at_utc", "cycle_count",
                   "last_successful_cycle_at_utc", "error_count"}
        if not isinstance(value, dict) or set(value) != allowed:
            raise ValueError("invalid campaign operational state")
        return value

    def save(self, value):
        temporary = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        temporary.write_text(json.dumps(
            value, sort_keys=True, separators=(",", ":")), encoding="utf-8")
        replace_with_retry(temporary, self.state_path)

    def logged_event_context_keys(self, event_type, *context_fields):
        if (not isinstance(event_type, str) or not event_type
                or not context_fields
                or any(not isinstance(field, str) or not field for field in context_fields)):
            raise ValueError("event type and context fields must be nonempty strings")
        if not self.log_path.exists():
            return frozenset()
        keys = set()
        with self.log_path.open("r", encoding="utf-8") as handle:
            for line in handle:
                try:
                    event = json.loads(line)
                except (json.JSONDecodeError, UnicodeError):
                    continue
                if not isinstance(event, dict) or event.get("event_type") != event_type:
                    continue
                context = event.get("context")
                if not isinstance(context, dict) or any(field not in context for field in context_fields):
                    continue
                keys.add(tuple(context[field] for field in context_fields))
        return frozenset(keys)

    def append_event(self, event):
        allowed = {"timestamp", "event_type", "wallet", "asset", "signature", "context"}
        if not isinstance(event, dict) or set(event) != allowed:
            raise ValueError("invalid campaign activity event")
        with self.log_path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
