"""Proof helpers for a close attempt without a live campaign pipeline."""
from __future__ import annotations

from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3
from typing import Callable

import psutil

from m3m3.storage.sqlite_file_evidence import sqlite_header_and_size


def process_disappeared(error: psutil.Error, pid: int) -> bool:
    return isinstance(error, psutil.NoSuchProcess) or (
        isinstance(error, psutil.AccessDenied) and not psutil.pid_exists(pid)
    )


def require_stopped_process(pid, created_at, *, is_running: Callable[[psutil.Process], bool]) -> None:
    """Refuse live or uninspectable identities, allowing proven PID reuse."""
    if type(pid) is not int or pid <= 0 or type(created_at) not in (float, int) or created_at <= 0:
        raise ValueError("CLOSE_PROCESS_IDENTITY_UNVERIFIABLE")
    try:
        process = psutil.Process(pid)
        if process.create_time() == created_at and is_running(process):
            raise ValueError("CLOSE_PROCESS_STILL_RUNNING")
    except psutil.Error as error:
        if not process_disappeared(error, pid):
            raise


def require_sqlite_header(path: Path) -> None:
    """Reject damaged main files even if WAL frames mask their header."""
    header, size = sqlite_header_and_size(path)
    page_size = int.from_bytes(header[16:18], "big")
    if page_size == 1:
        page_size = 65536
    if (len(header) != 100 or header[:16] != b"SQLite format 3\0"
            or page_size < 512 or page_size > 65536 or page_size & (page_size - 1)
            or size < page_size or size % page_size):
        raise ValueError(f"CLOSE_SQLITE_HEADER_INVALID:{path.name}")


def close_input_digest(path: Path, *, sqlite: bool, check_budget: Callable[[], float]) -> str:
    """Hash committed SQLite content independently of WAL checkpointing."""
    digest = hashlib.sha256()
    if sqlite:
        require_sqlite_header(path)
        timeout = min(1.0, check_budget())
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=timeout)) as db:
            db.execute("BEGIN")
            for statement in db.iterdump():
                check_budget()
                digest.update(statement.encode("utf-8") + b"\n")
    else:
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                check_budget()
                digest.update(block)
    check_budget()
    return digest.hexdigest()
