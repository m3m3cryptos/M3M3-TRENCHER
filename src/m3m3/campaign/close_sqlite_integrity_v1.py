"""Read-only, bounded SQLite close checks."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time

import psutil


_SCRATCH_PREFIX = ".close-integrity-"
_SCRATCH_OWNER = re.compile(r"\.close-integrity-([1-9][0-9]{0,9})-([0-9]{1,12}\.[0-9]+)-[a-z0-9_]{8}")


def _stamp(path: Path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"CLOSE_SQLITE_NOT_REGULAR:{path}")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


def store_stamp(path: Path):
    if path.resolve(strict=True) != path:
        raise ValueError(f"CLOSE_SQLITE_REDIRECTED:{path}")
    main = _stamp(path)
    if main is None:
        raise FileNotFoundError(path)
    return {
        "main": main, "wal": _stamp(Path(f"{path}-wal")), "shm": _stamp(Path(f"{path}-shm")),
        "journal": _stamp(Path(f"{path}-journal")),
    }


def _header(path: Path, stamp):
    with path.open("rb") as stream:
        header = stream.read(100)
    size = int.from_bytes(header[16:18], "big")
    size = 65536 if size == 1 else size
    if (len(header) != 100 or header[:16] != b"SQLite format 3\0"
            or size < 512 or size > 65536 or size & (size - 1)
            or stamp["main"][2] < size or stamp["main"][2] % size):
        raise ValueError(f"CLOSE_SQLITE_HEADER_INVALID:{path}")
    return header.hex(), size


def _wal_index(path: Path):
    with Path(f"{path}-shm").open("rb") as stream:
        headers = stream.read(96)
    if len(headers) != 96 or headers[:48] != headers[48:]:
        raise ValueError(f"CLOSE_SQLITE_WAL_INDEX_INVALID:{path}")
    version, _, _, initialized, *view = struct.unpack("=IIIBBH8I", headers[:48])
    if version != 3007000 or initialized != 1:
        raise ValueError(f"CLOSE_SQLITE_WAL_INDEX_INVALID:{path}")
    # Ignore the writer's transient change counter and SHM header checksums.
    # Include frame boundary, page count, salt and last frame checksum.
    return view[:-2]


def _wal_checksum(data, words, checksum):
    first, second = checksum
    for left, right in words.iter_unpack(data):
        first = (first + left + second) & 0xFFFFFFFF
        second = (second + right + first) & 0xFFFFFFFF
    return first, second


def _verify_wal_snapshot(path: Path, size, wal_index):
    # SQLite can recover into a heap WAL index on read-only opens. Compare the
    # copied WAL's recoverable commit to the source SHM without using a scratch SHM.
    # https://sqlite.org/fileformat2.html#walformat
    big_endian, index_size, end_frame, pages, c1, c2, salt1, salt2 = wal_index
    mismatch = f"CLOSE_SQLITE_WAL_SNAPSHOT_MISMATCH:{path}"
    with Path(f"{path}-wal").open("rb") as stream:
        header = stream.read(32)
        if len(header) != 32:
            raise ValueError(mismatch)
        magic, version, wal_size = struct.unpack_from(">III", header)
        salt = header[16:24]
        if (magic not in (0x377F0682, 0x377F0683) or magic & 1 != big_endian or version != 3007000
                or wal_size != size or index_size != (1 if size == 65536 else size)
                or salt != struct.pack("=II", salt1, salt2)):
            raise ValueError(mismatch)
        words = struct.Struct(">II" if big_endian else "<II")
        checksum = _wal_checksum(header[:24], words, (0, 0))
        if checksum != struct.unpack_from(">II", header, 24):
            raise ValueError(mismatch)

        frame_size = 24 + size
        frame_number = 0
        last_commit = None
        # WAL resets can leave old frames after the commit. Recovery stops at
        # the first incomplete/invalid frame and ignores uncommitted frames.
        while len(frame := stream.read(frame_size)) == frame_size:
            page_number, commit_pages = struct.unpack_from(">II", frame)
            if not page_number or frame[8:16] != salt:
                break
            checksum = _wal_checksum(frame[24:], words, _wal_checksum(frame[:8], words, checksum))
            if checksum != struct.unpack_from(">II", frame, 16):
                break
            frame_number += 1
            if commit_pages:
                last_commit = (frame_number, commit_pages, checksum)
        if last_commit != ((end_frame, pages, (c1, c2)) if end_frame else None):
            raise ValueError(mismatch)


def _run_checks(path, size, wal_index):
    uri = path.as_uri() + ("?mode=ro" if wal_index is not None else "?mode=ro&immutable=1")
    with closing(sqlite3.connect(uri, uri=True, timeout=1.0)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        db.execute("SELECT COUNT(*) FROM sqlite_schema").fetchone()
        pages = db.execute("PRAGMA page_count").fetchone()[0]
        if db.execute("PRAGMA page_size").fetchone()[0] != size or pages < 1:
            raise ValueError(f"CLOSE_SQLITE_PAGE_IDENTITY_INVALID:{path}")
        if wal_index and wal_index[2] and pages != wal_index[3]:
            raise ValueError(f"CLOSE_SQLITE_WAL_SNAPSHOT_MISMATCH:{path}")
        return {
            "query_only": db.execute("PRAGMA query_only").fetchone()[0],
            "quick_check": [row[0] for row in db.execute("PRAGMA quick_check")],
            "integrity_check": [row[0] for row in db.execute("PRAGMA integrity_check")],
            "page_count": pages,
        }


def check_store(job):
    path = Path(job["path"])
    stamp = job["stamp"]
    wal, shm = stamp["wal"], stamp["shm"]
    if store_stamp(path) != stamp:
        raise ValueError(f"CLOSE_SQLITE_FILE_CHANGED:{path}")
    if stamp["journal"] is not None or (wal is None) != (shm is None) or (
        wal is not None and (not job["allow_pinned_wal"] or shm[2] == 0)
    ):
        raise ValueError(f"CLOSE_SQLITE_UNPINNABLE_SIDECARS:{path}")
    header, size = _header(path, stamp)
    started = time.monotonic()
    wal_index = None
    if wal is None:
        result = _run_checks(path, size, None)
    else:
        if bytes.fromhex(header)[18:20] != b"\x02\x02" or not job.get("scratch"):
            raise ValueError(f"CLOSE_SQLITE_UNEXPECTED_WAL:{path}")
        # A normal read-only WAL connection updates read marks in SHM. Pin
        # the frozen main inode and copy its WAL under a private filename so
        # the checker can recover its own index. The main link is opened mode=ro.
        original_index = _wal_index(path)
        if not wal[2] and original_index[2]:
            raise ValueError(f"CLOSE_SQLITE_WAL_FRAMES_MISSING:{path}")
        wal_index = original_index if wal[2] else []
        with tempfile.TemporaryDirectory(dir=job["scratch"]) as directory:
            pinned = Path(directory) / "pinned.sqlite3"
            os.link(path, pinned)
            shutil.copyfile(Path(f"{path}-wal"), Path(f"{pinned}-wal"))
            if store_stamp(path) != stamp or not os.path.samefile(path, pinned):
                raise ValueError(f"CLOSE_SQLITE_FILE_CHANGED:{path}")
            if wal_index:
                _verify_wal_snapshot(pinned, size, wal_index)
            result = _run_checks(pinned, size, wal_index)
        if _wal_index(path) != original_index:
            raise ValueError(f"CLOSE_SQLITE_WAL_CHANGED:{path}")
    if store_stamp(path) != stamp or _header(path, stamp)[0] != header:
        raise ValueError(f"CLOSE_SQLITE_FILE_CHANGED:{path}")
    return {
        **result, "job": job, "header": header, "page_size": size, "wal_index": wal_index,
        "checker_sha256": _checker_digest(), "sqlite_version": sqlite3.sqlite_version,
        "elapsed_seconds": time.monotonic() - started,
    }


def _checker_digest():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _watch_parent(parent_pid, created_at, deadline):
    parent = psutil.Process(parent_pid)
    if parent.create_time() != created_at:
        raise RuntimeError("CLOSE_SQLITE_CHECKER_PARENT_CHANGED")
    if time.monotonic() >= deadline:
        raise TimeoutError("CLOSE_SQLITE_WORKER_TIMEOUT")

    def monitor():
        try:
            while time.monotonic() < deadline and parent.is_running() and parent.status() != psutil.STATUS_ZOMBIE:
                time.sleep(0.25)
        finally:
            # A dead coordinator cannot publish or collect this checker.
            os._exit(2)

    threading.Thread(target=monitor, daemon=True).start()


def _clean_stale_scratch(root: Path, check_budget):
    for directory in root.glob(f"{_SCRATCH_PREFIX}*"):
        check_budget()
        owner = _SCRATCH_OWNER.fullmatch(directory.name)
        if owner is None:
            continue
        pid, created_at = owner.groups()
        try:
            process = psutil.Process(int(pid))
            # Allow for create-time rounding and boot-clock drift.
            if abs(process.create_time() - float(created_at)) <= 1.0 and process.status() != psutil.STATUS_ZOMBIE:
                continue
        except psutil.NoSuchProcess:
            pass
        except (psutil.Error, OverflowError, ValueError):
            continue
        try:
            if stat.S_ISDIR(directory.lstat().st_mode) and directory.resolve(strict=True) == directory:
                shutil.rmtree(directory)
        except OSError:
            # A concurrent coordinator may have removed it, or a worker may
            # still be releasing an open file. Retry at the next barrier.
            continue


def run_close_integrity_v1(paths, *, workers, cut, code, check_budget, allow_pinned_wal, scratch_root=None):
    """Check all declared stores or raise before any verdict can be published."""
    if type(workers) is not int or workers not in (1, 2, 4):
        raise ValueError("CLOSE_SQLITE_INVALID_WORKER_COUNT")
    paths = sorted(set(paths))
    started = time.monotonic()
    checker_digest = _checker_digest()
    deadline = started + check_budget()
    parent = {"pid": os.getpid(), "created_at": psutil.Process().create_time()}
    if scratch_root is not None:
        scratch_root = Path(scratch_root).resolve(strict=True)
        _clean_stale_scratch(scratch_root, check_budget)
    jobs = []
    for path in paths:
        check_budget()
        jobs.append({"path": str(path), "stamp": store_stamp(path), "cut": cut, "code": code,
                     "allow_pinned_wal": allow_pinned_wal, "parent": parent, "deadline": deadline})

    def run(job):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("CLOSE_SQLITE_WORKER_TIMEOUT")
        try:
            completed = subprocess.run(
                [sys.executable, "-I", "-B", __file__], input=json.dumps(job),
                capture_output=True, encoding="utf-8", check=True, timeout=remaining,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            result = json.loads(completed.stdout)
        except subprocess.TimeoutExpired as error:
            raise TimeoutError(f"CLOSE_SQLITE_WORKER_TIMEOUT:{job['path']}") from error
        except (OSError, subprocess.SubprocessError, ValueError) as error:
            raise RuntimeError(f"CLOSE_SQLITE_WORKER_FAILED:{job['path']}") from error
        if (not isinstance(result, dict) or result.get("job") != job
                or result.get("checker_sha256") != checker_digest
                or result.get("sqlite_version") != sqlite3.sqlite_version
                or type(result.get("header")) is not str or len(result["header"]) != 200
                or not result["header"].startswith("53514c69746520666f726d6174203300")
                or any(char not in "0123456789abcdef" for char in result["header"])
                or type(result.get("page_count")) is not int or result["page_count"] < 1
                or type(result.get("page_size")) is not int
                or result["page_size"] not in (512, 1024, 2048, 4096, 8192, 16384, 32768, 65536)
                or type(result.get("elapsed_seconds")) not in (int, float)
                or not 0 <= result["elapsed_seconds"] <= remaining
                or result.get("query_only") != 1
                or result.get("quick_check") != ["ok"] or result.get("integrity_check") != ["ok"]):
            raise RuntimeError(f"CLOSE_SQLITE_WORKER_RESULT_INVALID:{job['path']}")
        if job["stamp"]["wal"] is None and (result.get("wal_index") is not None
                or result["page_count"] * result["page_size"] != job["stamp"]["main"][2]):
            raise RuntimeError(f"CLOSE_SQLITE_WORKER_PAGE_COUNT_INVALID:{job['path']}")
        return result

    # Each child has its own hard timeout. A queued job shares the barrier's
    # deadline, including worker startup and time spent waiting for its slot.
    needs_scratch = allow_pinned_wal and any(job["stamp"]["wal"] is not None for job in jobs)
    if needs_scratch and scratch_root is None:
        raise ValueError("CLOSE_SQLITE_WAL_SCRATCH_REQUIRED")
    # Encode the owner at mkdir time so an interrupted startup is collectible.
    prefix = f"{_SCRATCH_PREFIX}{parent['pid']}-{parent['created_at']}-"
    scratch = tempfile.TemporaryDirectory(prefix=prefix, dir=scratch_root) if needs_scratch else nullcontext()
    with scratch as directory:
        for job in jobs:
            if job["stamp"]["wal"] is not None and directory is not None:
                job["scratch"] = directory
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(run, jobs))
    if _checker_digest() != checker_digest:
        raise ValueError("CLOSE_SQLITE_CHECKER_CHANGED")
    rows = {}
    for path, job, result in zip(paths, jobs, results, strict=True):
        check_budget()
        if store_stamp(path) != job["stamp"]:
            raise ValueError(f"CLOSE_SQLITE_FILE_CHANGED:{path}")
        rows[path] = {
            **result, "query_only": 1, "quick_check": "ok", "integrity_check": "ok",
            "wal_present": job["stamp"]["wal"] is not None, "shm_present": job["stamp"]["shm"] is not None,
        }
    return rows, time.monotonic() - started


if __name__ == "__main__":
    request = json.load(sys.stdin)
    _watch_parent(request["parent"]["pid"], request["parent"]["created_at"], request["deadline"])
    print(json.dumps(check_store(request)))
