"""Windows sharing violations during atomic publication (2h 142329 failure).

``WinError 5`` from ``os.replace(tmp, lifecycle.json)`` was reproduced with any
open handle on the target, including one opened with ``FILE_SHARE_DELETE``.
A reader that has finished (``read_text``) does not block.
"""
from __future__ import annotations

import ctypes
import os

import pytest

from m3m3.campaign.prospective_calibration_campaign_v1 import _atomic_json
from m3m3.core.atomic_replace_v1 import replace_with_retry

WINDOWS = os.name == "nt"
windows_only = pytest.mark.skipif(not WINDOWS, reason="Windows sharing semantics")


def _violation(code: int = 5) -> PermissionError:
    error = PermissionError(13, "Access denied")
    error.winerror = code
    return error


def _pair(tmp_path):
    target = tmp_path / "lifecycle.json"
    target.write_text("old", encoding="utf-8")
    source = tmp_path / ".lifecycle.json.tmp"
    source.write_text("new", encoding="utf-8")
    return source, target


class _ShareHandle:
    """CreateFileW read handle with an explicit share mode (Windows only)."""

    def __init__(self, path, share_mode: int) -> None:
        kernel = ctypes.windll.kernel32
        kernel.CreateFileW.restype = ctypes.c_void_p
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        self._kernel = kernel
        self.handle = kernel.CreateFileW(
            str(path), 0x80000000, share_mode, None, 3, 0x80, None)
        assert self.handle not in (None, ctypes.c_void_p(-1).value)

    def close(self) -> None:
        if self.handle is not None:
            self._kernel.CloseHandle(ctypes.c_void_p(self.handle))
            self.handle = None


def test_retries_sharing_violation_then_succeeds(tmp_path, monkeypatch):
    source, target = _pair(tmp_path)
    real, calls, sleeps = os.replace, {"n": 0}, []

    def flaky(a, b):
        calls["n"] += 1
        if calls["n"] < 4:
            raise _violation(32 if calls["n"] == 2 else 5)
        real(a, b)

    monkeypatch.setattr(os, "replace", flaky)
    assert replace_with_retry(source, target, sleep=sleeps.append) == 3
    assert target.read_text(encoding="utf-8") == "new"
    assert sleeps == [0.02, 0.04, 0.08]


def test_fail_closed_when_total_time_is_exhausted(tmp_path, monkeypatch):
    source, target = _pair(tmp_path)
    clock = {"t": 0.0}

    def always(a, b):
        raise _violation()

    def sleep(seconds):
        clock["t"] += seconds

    monkeypatch.setattr(os, "replace", always)
    with pytest.raises(PermissionError):
        replace_with_retry(
            source, target, max_total_seconds=1.0, sleep=sleep,
            monotonic=lambda: clock["t"],
        )
    assert 0.9 <= clock["t"] <= 1.0
    assert target.read_text(encoding="utf-8") == "old"


def test_backoff_is_capped_and_sleep_never_exceeds_remaining(tmp_path, monkeypatch):
    source, target = _pair(tmp_path)
    clock, sleeps = {"t": 0.0}, []

    def always(a, b):
        raise _violation()

    def sleep(seconds):
        sleeps.append(seconds)
        clock["t"] += seconds

    monkeypatch.setattr(os, "replace", always)
    with pytest.raises(PermissionError):
        replace_with_retry(
            source, target, max_total_seconds=2.0, sleep=sleep,
            monotonic=lambda: clock["t"],
        )
    assert max(sleeps) <= 0.5
    assert sum(sleeps) <= 2.0 + 1e-9


def test_max_attempts_is_a_hard_limit(tmp_path, monkeypatch):
    source, target = _pair(tmp_path)
    calls = {"n": 0}

    def always(a, b):
        calls["n"] += 1
        raise _violation()

    monkeypatch.setattr(os, "replace", always)
    with pytest.raises(PermissionError):
        replace_with_retry(source, target, max_attempts=3, sleep=lambda s: None)
    assert calls["n"] == 3


@pytest.mark.parametrize("bad", [float("inf"), float("nan"), -1.0])
def test_total_time_limit_must_be_finite_and_non_negative(tmp_path, bad):
    source, target = _pair(tmp_path)
    with pytest.raises(ValueError):
        replace_with_retry(source, target, max_total_seconds=bad)


@pytest.mark.parametrize("error", [
    PermissionError(13, "plain permission error"),
    _violation(2),
    FileNotFoundError(2, "gone"),
])
def test_other_errors_fail_immediately(tmp_path, monkeypatch, error):
    source, target = _pair(tmp_path)
    calls = {"n": 0}

    def boom(a, b):
        calls["n"] += 1
        raise error

    monkeypatch.setattr(os, "replace", boom)
    with pytest.raises(type(error)):
        replace_with_retry(source, target, sleep=lambda s: None)
    assert calls["n"] == 1


@windows_only
@pytest.mark.parametrize("share_mode,label", [
    (3, "read+write share, no delete"),
    (7, "read+write+delete share"),
])
def test_windows_open_handle_on_target_blocks_raw_replace(tmp_path, share_mode, label):
    """Reproduction: any open handle on the target breaks a bare os.replace."""
    source, target = _pair(tmp_path)
    holder = _ShareHandle(target, share_mode)
    try:
        with pytest.raises(PermissionError) as raised:
            os.replace(source, target)
        assert raised.value.winerror == 5, label
    finally:
        holder.close()
    os.replace(source, target)
    assert target.read_text(encoding="utf-8") == "new"


@windows_only
def test_windows_finished_reader_does_not_block_replace(tmp_path):
    source, target = _pair(tmp_path)
    assert target.read_text(encoding="utf-8") == "old"
    os.replace(source, target)
    assert target.read_text(encoding="utf-8") == "new"


@windows_only
def test_windows_held_reader_is_survived_by_retry_and_released_mid_retry(tmp_path):
    source, target = _pair(tmp_path)
    reader = open(target, "rb")
    sleeps = []

    def release_on_third_sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 3:
            reader.close()

    try:
        retries = replace_with_retry(source, target, sleep=release_on_third_sleep)
    finally:
        reader.close()
    assert retries >= 3  # an antivirus scan may add retries
    assert target.read_text(encoding="utf-8") == "new"


@windows_only
def test_windows_permanently_held_reader_fails_closed_without_corruption(tmp_path):
    source, target = _pair(tmp_path)
    reader = open(target, "rb")
    try:
        with pytest.raises(PermissionError):
            replace_with_retry(source, target, max_total_seconds=0.2)
    finally:
        reader.close()
    assert target.read_text(encoding="utf-8") == "old"


@windows_only
def test_windows_campaign_atomic_json_survives_a_dashboard_style_reader(tmp_path):
    """The exact call that failed the 2h run (_transition -> _atomic_json)."""
    target = tmp_path / "lifecycle.json"
    _atomic_json(target, {"state": "RUNNING", "seq": 1})
    reader = open(target, "rb")
    import threading
    import time
    threading.Timer(0.15, reader.close).start()
    started = time.monotonic()
    _atomic_json(target, {"state": "STOPPING", "seq": 2})
    assert time.monotonic() - started >= 0.1
    assert '"STOPPING"' in target.read_text(encoding="utf-8")
    assert [p.name for p in tmp_path.iterdir()] == ["lifecycle.json"]
