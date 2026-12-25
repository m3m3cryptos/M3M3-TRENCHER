"""Tie the servers' lifetime to the launcher's: when the launcher ends, however it ends, they end too.

* Windows: the launcher puts itself in a job object with KILL_ON_JOB_CLOSE before starting anything. Processes it
  starts afterwards (and their descendants) belong to the job, and the kernel kills them all when the last handle to
  the job closes, i.e. when the launcher exits for any reason: Ctrl+C, closing its window, logoff, a crash, or being
  terminated.
* Linux: each server is started with PR_SET_PDEATHSIG (SIGTERM when the launcher dies), and the launcher turns
  SIGTERM/SIGHUP into an orderly stop of both.
* Elsewhere nothing is tied; the supervisor still stops one server when the other exits.
"""
from __future__ import annotations

import ctypes
import os
import signal
import sys
from typing import Any, Callable

_JOB_HANDLE: Any = None


def tie_children_to_this_process() -> bool:
    """Windows only: put the current process in a kill-on-close job. True when the job is in place."""
    global _JOB_HANDLE
    if os.name != "nt":
        return False
    if _JOB_HANDLE is not None:
        return True
    from ctypes import wintypes

    class _BasicLimits(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_int64), ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD)]

    class _IoCounters(ctypes.Structure):
        _fields_ = [(name, ctypes.c_uint64) for name in (
            "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
            "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

    class _ExtendedLimits(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", _BasicLimits), ("IoInfo", _IoCounters),
                    ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = (wintypes.LPVOID, wintypes.LPCWSTR)
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = (wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD)
    kernel.SetInformationJobObject.restype = wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel.GetCurrentProcess.restype = wintypes.HANDLE

    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    limits = _ExtendedLimits()
    limits.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if not kernel.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits)):  # Extended info
        raise ctypes.WinError(ctypes.get_last_error())
    if not kernel.AssignProcessToJobObject(job, kernel.GetCurrentProcess()):
        raise ctypes.WinError(ctypes.get_last_error())
    _JOB_HANDLE = job  # never closed explicitly: the kernel closes it when this process ends
    return True


def child_preexec() -> Callable[[], None] | None:
    """Linux only: a preexec_fn that makes the child receive SIGTERM when the launcher dies."""
    if not sys.platform.startswith("linux"):
        return None
    libc = ctypes.CDLL(None, use_errno=True)
    parent = os.getpid()

    def _set() -> None:
        libc.prctl(1, signal.SIGTERM, 0, 0, 0)  # PR_SET_PDEATHSIG
        if os.getppid() != parent:  # the launcher already died before the call
            os.kill(os.getpid(), signal.SIGTERM)
    return _set


def stop_on_termination_signals(handler: Callable[[], None]) -> None:
    """POSIX: SIGTERM/SIGHUP run ``handler`` (stop both servers) and then exit."""
    def _on_signal(signum: int, _frame: Any) -> None:
        handler()
        raise SystemExit(128 + signum)
    for name in ("SIGTERM", "SIGHUP"):
        if hasattr(signal, name) and os.name != "nt":
            signal.signal(getattr(signal, name), _on_signal)
