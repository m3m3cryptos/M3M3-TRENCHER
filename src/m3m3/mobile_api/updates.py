"""Android self-update storage: release manifest, signing-certificate policy and publish logic.

Files live under ``<repository-root>/config/local/mobile_api/updates/``:
``manifest.json`` (published releases), ``policy.json`` (pinned signing certificate) and the APK
files.  Writes happen under the mobile API's inter-process state lock (``sessions.lock``) and are
published atomically with ``replace_with_retry``.  The server only reads.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import time
from typing import Any, Callable
import zipfile

from ..core.atomic_replace_v1 import replace_with_retry
from .apksig import ApkSignatureError, signing_certificate_sha256_from_file
from .auth import StateError
from .filelock import InterProcessLock, LockTimeout

UPDATES_SUBDIR = "updates"
MANIFEST_NAME = "manifest.json"
POLICY_NAME = "policy.json"
LOCK_NAME = "sessions.lock"
PACKAGE = "com.m3m3.trencher"
UPDATE_SCHEMA = "m3m3.mobile.android_update.v1"
MANIFEST_SCHEMA = "m3m3.mobile.android_manifest.v1"
MAX_VERSION_CODE = 10_000_000
MAX_NOTES = 2000
MAX_APK_BYTES = 512 * 1024 * 1024
MAX_PART = 99
LOCK_TIMEOUT = 5.0
REPLACE_SECONDS = 2.0
IO_RETRIES = 3
IO_RETRY_DELAY = 0.02
COPY_CHUNK = 1024 * 1024
SEMVER_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
TIMESTAMP_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
FILE_RE = re.compile(r"^m3m3-android-[0-9]{1,2}\.[0-9]{1,2}\.[0-9]{1,2}\.apk$")
REQUIRED_ZIP_ENTRIES = ("AndroidManifest.xml", "classes.dex")
_RELEASE_KEYS = (
    "version_name", "version_code", "sha256", "size_bytes", "signing_cert_sha256",
    "mandatory", "minimum_version_code", "release_notes", "published_at_utc", "file",
)


class UpdateError(StateError):
    """Operator-facing problem with an update operation (message carries no local paths)."""


def version_code_for(version_name: str) -> int:
    """Same rule as apps/mobile/scripts/version-from-tag.js (X*10000 + Y*100 + Z)."""
    match = SEMVER_RE.fullmatch(version_name or "")
    if not match:
        raise UpdateError("version name must be X.Y.Z (digits only, no leading zeros)")
    x, y, z = (int(part) for part in match.groups())
    if max(x, y, z) > MAX_PART:
        raise UpdateError(f"each version part must be <= {MAX_PART}")
    return x * 10000 + y * 100 + z


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _valid_timestamp(value: Any) -> bool:
    if not isinstance(value, str) or not TIMESTAMP_RE.fullmatch(value):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return False
    return True


def _valid_release(item: Any) -> bool:
    if not isinstance(item, dict) or set(item) != set(_RELEASE_KEYS):
        return False
    code, minimum, size = item["version_code"], item["minimum_version_code"], item["size_bytes"]
    return (
        isinstance(item["version_name"], str) and SEMVER_RE.fullmatch(item["version_name"]) is not None
        and type(code) is int and 1 <= code <= MAX_VERSION_CODE
        and type(minimum) is int and 1 <= minimum <= code
        and type(size) is int and 0 < size <= MAX_APK_BYTES
        and isinstance(item["sha256"], str) and HEX64_RE.fullmatch(item["sha256"]) is not None
        and isinstance(item["signing_cert_sha256"], str)
        and HEX64_RE.fullmatch(item["signing_cert_sha256"]) is not None
        and type(item["mandatory"]) is bool
        and isinstance(item["release_notes"], str) and len(item["release_notes"]) <= MAX_NOTES
        and _valid_timestamp(item["published_at_utc"])
        and isinstance(item["file"], str) and FILE_RE.fullmatch(item["file"]) is not None
    )


class UpdateStore:
    def __init__(
        self, state_dir: str | Path, *, clock: Callable[[], float] = time.time,
        lock_timeout: float = LOCK_TIMEOUT,
    ) -> None:
        self.state_dir = Path(state_dir)
        self.dir = self.state_dir / UPDATES_SUBDIR
        self.clock = clock
        self.lock_timeout = lock_timeout

    # ---- reads (server and CLI) -------------------------------------------------
    @staticmethod
    def _io(operation: Callable[[], Any]) -> Any:
        for attempt in range(IO_RETRIES):
            try:
                return operation()
            except FileNotFoundError:
                raise
            except OSError:
                if attempt == IO_RETRIES - 1:
                    raise StateError("update files are temporarily unavailable") from None
                time.sleep(IO_RETRY_DELAY)

    def _read_json(self, name: str) -> dict[str, Any] | None:
        path = self.dir / name
        try:
            raw = self._io(lambda: path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except UnicodeDecodeError:
            raise StateError(f"cannot read update file {name}") from None
        try:
            data = json.loads(raw)
        except ValueError:
            raise StateError(f"cannot read update file {name}") from None
        if not isinstance(data, dict):
            raise StateError(f"update file {name} is malformed")
        return data

    def releases(self) -> list[dict[str, Any]]:
        """Published releases, ascending by version code. Malformed manifest -> StateError."""
        data = self._read_json(MANIFEST_NAME)
        if data is None:
            return []
        items = data.get("releases")
        if not isinstance(items, list) or not all(_valid_release(i) for i in items):
            raise StateError("update manifest is malformed")
        codes = [i["version_code"] for i in items]
        if len(set(codes)) != len(codes):
            raise StateError("update manifest is malformed")
        return sorted(items, key=lambda i: i["version_code"])

    def latest(self) -> dict[str, Any] | None:
        releases = self.releases()
        return releases[-1] if releases else None

    def find(self, version_code: int) -> dict[str, Any] | None:
        for release in self.releases():
            if release["version_code"] == version_code:
                return release
        return None

    def apk_path(self, release: dict[str, Any]) -> Path:
        return self.dir / release["file"]

    def pinned_certificate(self) -> str | None:
        data = self._read_json(POLICY_NAME)
        if data is None:
            return None
        value = data.get("signing_cert_sha256")
        if not isinstance(value, str) or not HEX64_RE.fullmatch(value):
            raise StateError("update policy is malformed")
        return value

    @staticmethod
    def public_release(release: dict[str, Any]) -> dict[str, Any]:
        return {k: release[k] for k in _RELEASE_KEYS if k != "file"}

    # ---- writes (CLI) ------------------------------------------------------------
    def _write_json(self, name: str, data: dict[str, Any]) -> None:
        path = self.dir / name
        tmp = path.with_name(f".{name}.{secrets.token_hex(4)}.tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(data, sort_keys=True, indent=1))
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.chmod(tmp, 0o600)
            except OSError:
                pass
            replace_with_retry(tmp, path, max_total_seconds=REPLACE_SECONDS)
        except BaseException:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise

    def _lock(self) -> InterProcessLock:
        return InterProcessLock(self.state_dir / LOCK_NAME, self.lock_timeout)

    def _acquire(self) -> InterProcessLock:
        lock = self._lock()
        try:
            lock.acquire()
        except LockTimeout as error:
            raise UpdateError(str(error)) from None
        return lock

    def _ensure_dir(self) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.dir, 0o700)
        except OSError:
            pass

    def publish(
        self, apk: Path, *, version_name: str, version_code: int, sha256: str,
        mandatory: bool = False, minimum_version_code: int | None = None, notes: str = "",
        pin_cert: str | None = None,
    ) -> dict[str, Any]:
        sha256 = sha256.lower()
        if not HEX64_RE.fullmatch(sha256):
            raise UpdateError("SHA-256 must be 64 hex characters")
        if pin_cert is not None:
            pin_cert = pin_cert.lower()
            if not HEX64_RE.fullmatch(pin_cert):
                raise UpdateError("pinned certificate fingerprint must be 64 hex characters")
        if type(version_code) is not int or not 1 <= version_code <= MAX_VERSION_CODE:
            raise UpdateError("version code must be a positive integer")
        if version_code_for(version_name) != version_code:
            raise UpdateError("version code does not match the version name (X*10000+Y*100+Z)")
        minimum = 1 if minimum_version_code is None else minimum_version_code
        if type(minimum) is not int or not 1 <= minimum <= version_code:
            raise UpdateError("minimum version code must be between 1 and the version code")
        if len(notes) > MAX_NOTES:
            raise UpdateError(f"release notes must be at most {MAX_NOTES} characters")
        apk = Path(apk)
        file_name = f"m3m3-android-{version_name}.apk"
        final = self.dir / file_name
        tmp = self.dir / f".{file_name}.{secrets.token_hex(4)}.tmp"
        try:
            source = open(apk, "rb")
        except OSError:
            raise UpdateError("APK file not found") from None
        # Copy first (the source is opened exactly once), then verify the private copy, so a source
        # file swapped after this point cannot change what is checked or published.
        with source:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise UpdateError("APK file not found")
            self._ensure_dir()
            try:
                total = 0
                with open(tmp, "wb") as target:
                    for chunk in iter(lambda: source.read(COPY_CHUNK), b""):
                        total += len(chunk)
                        if total > MAX_APK_BYTES:
                            raise UpdateError("APK size is out of range")
                        target.write(chunk)
                    target.flush()
                    os.fsync(target.fileno())
            except BaseException:
                self._unlink_quiet(tmp)
                raise
        try:
            try:
                os.chmod(tmp, 0o640)
            except OSError:
                pass
            size, certificate = self._verify_copy(tmp, sha256)
            self._check_pin(certificate, pin_cert, self.pinned_certificate())  # early, advisory
            release = {
                "version_name": version_name, "version_code": version_code, "sha256": sha256,
                "size_bytes": size, "signing_cert_sha256": certificate,
                "mandatory": bool(mandatory), "minimum_version_code": minimum,
                "release_notes": notes, "published_at_utc": _iso(self.clock()), "file": file_name,
            }
            lock = self._acquire()
            created = not final.exists()
            moved = pin_written = False
            try:
                current = self.releases()
                if any(version_code <= r["version_code"] for r in current):
                    raise UpdateError("version code must be greater than every published version code")
                pinned = self.pinned_certificate()  # authoritative: re-read inside the lock
                self._check_pin(certificate, pin_cert, pinned)
                if pinned is None:
                    self._write_json(POLICY_NAME, {"signing_cert_sha256": certificate})
                    pin_written = True
                replace_with_retry(tmp, final, max_total_seconds=REPLACE_SECONDS)
                moved = True
                self._write_json(MANIFEST_NAME, {
                    "schema_version": MANIFEST_SCHEMA, "releases": current + [release]})
            except BaseException:
                # one critical section: undo what this call created if the manifest did not land
                if moved and created:
                    self._unlink_quiet(final)
                if pin_written:
                    self._unlink_quiet(self.dir / POLICY_NAME)
                raise
            finally:
                lock.release()
        finally:
            self._unlink_quiet(tmp)
        return release

    @staticmethod
    def _unlink_quiet(path: Path) -> None:
        try:
            path.unlink()
        except OSError:
            pass

    @staticmethod
    def _check_pin(certificate: str, pin_cert: str | None, pinned: str | None) -> None:
        if pinned is None:
            if pin_cert is None:
                raise UpdateError("no signing certificate is pinned yet; pass --pin-cert <sha256>")
            expected = pin_cert
        else:
            if pin_cert is not None and pin_cert != pinned:
                raise UpdateError("--pin-cert differs from the already pinned certificate")
            expected = pinned
        if certificate != expected:
            raise UpdateError("APK signing certificate does not match the pinned fingerprint")

    @staticmethod
    def _verify_copy(copy: Path, sha256: str) -> tuple[int, str]:
        """Size, SHA-256, ZIP and signing-certificate checks on one open handle of the copy."""
        with open(copy, "rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            if not 0 < size <= MAX_APK_BYTES:
                raise UpdateError("APK size is out of range")
            digest = hashlib.sha256()
            for chunk in iter(lambda: handle.read(COPY_CHUNK), b""):
                digest.update(chunk)
            if digest.hexdigest() != sha256:
                raise UpdateError("SHA-256 of the APK does not match the expected value")
            try:
                with zipfile.ZipFile(handle) as archive:
                    names = set(archive.namelist())
            except (zipfile.BadZipFile, OSError, ValueError, NotImplementedError):
                raise UpdateError("file is not a valid APK (ZIP)") from None
            for entry in REQUIRED_ZIP_ENTRIES:
                if entry not in names:
                    raise UpdateError(f"APK is missing {entry}")
            try:
                return size, signing_certificate_sha256_from_file(handle)
            except ApkSignatureError as error:
                raise UpdateError(f"cannot read the APK signing certificate: {error}") from None

    def open_apk(self, release: dict[str, Any]) -> Any:
        """Open a published APK for serving; refuses symlinks, non-regular files and foreign names."""
        expected = f"m3m3-android-{release['version_name']}.apk"
        if release["file"] != expected:
            raise StateError("manifest file name does not match the release")
        path = self.dir / expected
        real = Path(os.path.realpath(path))
        if real.name != expected or real.parent != Path(os.path.realpath(self.dir)):
            raise StateError("APK file is not inside the updates directory")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        try:
            fd = os.open(path, flags)
        except FileNotFoundError:
            raise
        except OSError:
            raise StateError("APK file cannot be opened") from None
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise StateError("APK file is not a regular file")
            return os.fdopen(fd, "rb")
        except BaseException:
            os.close(fd)
            raise

    def withdraw(self, version_code: int, *, delete_file: bool = False) -> dict[str, Any]:
        self._ensure_dir()
        lock = self._acquire()
        try:
            current = self.releases()
            target = next((r for r in current if r["version_code"] == version_code), None)
            if target is None:
                raise UpdateError("no published release with that version code")
            remaining = [r for r in current if r is not target]
            self._write_json(MANIFEST_NAME, {"schema_version": MANIFEST_SCHEMA, "releases": remaining})
        finally:
            lock.release()
        if delete_file:
            try:
                (self.dir / target["file"]).unlink()
            except FileNotFoundError:
                pass
            except OSError:
                raise UpdateError("release withdrawn but the APK file could not be deleted") from None
        return target


__all__ = [
    "UpdateError", "UpdateStore", "version_code_for", "PACKAGE", "UPDATE_SCHEMA", "MAX_VERSION_CODE",
]
