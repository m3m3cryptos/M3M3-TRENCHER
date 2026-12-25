"""Bounded-retry ``os.replace`` for atomic file publication.

On Windows ``os.replace(tmp, target)`` fails with ``PermissionError``
(``WinError 5``, also 32/33 for sharing/lock violations) while any other
handle is open on ``target``, even one opened with ``FILE_SHARE_DELETE``.
Typical holders are a dashboard or ``status`` reader, an indexer or antivirus.
The holder usually lets go within milliseconds, so publication retries with
exponential backoff under a hard total-time limit.  When the limit is
exhausted the last ``PermissionError`` is raised unchanged (fail closed):
the helper never falls back to a non-atomic write and never swallows it.

A ``PermissionError`` without one of those ``winerror`` codes (every POSIX
error) is a real permission problem and is raised immediately.

The other side of the same race has two more helpers. A reader that opens the
target while it is being replaced, and an owner that deletes a file while
another process reads it, are denied for the same few milliseconds.
"""

from __future__ import annotations

import math
import os
import time
from pathlib import Path
from typing import Callable, TypeVar

T = TypeVar("T")

# 5 = ERROR_ACCESS_DENIED, 32 = ERROR_SHARING_VIOLATION, 33 = ERROR_LOCK_VIOLATION
RETRYABLE_WINERRORS = frozenset({5, 32, 33})
DEFAULT_MAX_TOTAL_SECONDS = 10.0
DEFAULT_INITIAL_DELAY_SECONDS = 0.02
DEFAULT_MAX_DELAY_SECONDS = 0.5
READ_MAX_TOTAL_SECONDS = 2.0


def _is_sharing_violation(exc: PermissionError) -> bool:
    return getattr(exc, "winerror", None) in RETRYABLE_WINERRORS


def replace_with_retry(
    source: str | os.PathLike[str],
    target: str | os.PathLike[str],
    *,
    max_total_seconds: float = DEFAULT_MAX_TOTAL_SECONDS,
    max_attempts: int | None = None,
    initial_delay_seconds: float = DEFAULT_INITIAL_DELAY_SECONDS,
    max_delay_seconds: float = DEFAULT_MAX_DELAY_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> int:
    """``os.replace(source, target)``; return how many retries were needed.

    Only a Windows sharing/access violation is retried.  Retrying stops when
    ``max_total_seconds`` (measured with ``monotonic``) or ``max_attempts``
    is exhausted, and the last ``PermissionError`` is re-raised.
    """
    if not math.isfinite(max_total_seconds) or max_total_seconds < 0:
        raise ValueError("max_total_seconds must be a finite, non-negative number")
    if max_attempts is not None and max_attempts < 1:
        raise ValueError("max_attempts must be positive")
    deadline = monotonic() + max_total_seconds
    delay = initial_delay_seconds
    retries = 0
    while True:
        try:
            os.replace(source, target)
            return retries
        except PermissionError as exc:
            if not _is_sharing_violation(exc):
                raise
            if max_attempts is not None and retries + 1 >= max_attempts:
                raise
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise
            retries += 1
            sleep(min(delay, max_delay_seconds, remaining))
            delay = min(delay * 2, max_delay_seconds)


def _retry_while_shared(operation: Callable[[], T], transient: Callable[[PermissionError], bool],
                        max_total_seconds: float) -> T:
    deadline = time.monotonic() + max_total_seconds
    delay = DEFAULT_INITIAL_DELAY_SECONDS
    while True:
        try:
            return operation()
        except PermissionError as exc:
            remaining = deadline - time.monotonic()
            if not transient(exc) or remaining <= 0:
                raise
            time.sleep(min(delay, DEFAULT_MAX_DELAY_SECONDS, remaining))
            delay *= 2


def read_text_with_retry(path: Path, *, max_total_seconds: float = READ_MAX_TOTAL_SECONDS) -> str:
    """Read UTF-8 text another process may be replacing right now.

    ``open`` goes through the C runtime, which reports only ``errno`` 13 and
    no ``winerror``. Every denied read on Windows is therefore retried, under
    a shorter limit, and then raised unchanged.
    """
    return _retry_while_shared(lambda: path.read_text(encoding="utf-8"), lambda _: os.name == "nt", max_total_seconds)


def unlink_with_retry(path: Path, *, max_total_seconds: float = DEFAULT_MAX_TOTAL_SECONDS) -> None:
    """Delete a file another process may be reading; a missing file is fine."""
    _retry_while_shared(lambda: path.unlink(missing_ok=True), _is_sharing_violation, max_total_seconds)


__all__ = ["read_text_with_retry", "replace_with_retry", "unlink_with_retry", "RETRYABLE_WINERRORS"]
