"""Start a Windows CLI inside a job before it can create descendants."""
from __future__ import annotations

from contextlib import ExitStack
import ctypes
from ctypes import wintypes
import msvcrt
import os
import subprocess
from tempfile import TemporaryFile
import time
from typing import Callable
import _winapi


class _JobAccounting(ctypes.Structure):
    _fields_ = [
        ("total_user_time", ctypes.c_longlong),
        ("total_kernel_time", ctypes.c_longlong),
        ("period_user_time", ctypes.c_longlong),
        ("period_kernel_time", ctypes.c_longlong),
        ("page_faults", wintypes.DWORD),
        ("total_processes", wintypes.DWORD),
        ("active_processes", wintypes.DWORD),
        ("terminated_processes", wintypes.DWORD),
    ]


_kernel = ctypes.WinDLL("kernel32", use_last_error=True)
_kernel.CreateJobObjectW.argtypes = (wintypes.LPVOID, wintypes.LPCWSTR)
_kernel.CreateJobObjectW.restype = wintypes.HANDLE
_kernel.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
_kernel.AssignProcessToJobObject.restype = wintypes.BOOL
_kernel.TerminateJobObject.argtypes = (wintypes.HANDLE, wintypes.UINT)
_kernel.TerminateJobObject.restype = wintypes.BOOL
_kernel.QueryInformationJobObject.argtypes = (
    wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD, wintypes.LPVOID,
)
_kernel.QueryInformationJobObject.restype = wintypes.BOOL
_kernel.ResumeThread.argtypes = (wintypes.HANDLE,)
_kernel.ResumeThread.restype = wintypes.DWORD

_CREATE_SUSPENDED = 0x00000004
_JOB_BASIC_ACCOUNTING_INFORMATION = 1


def _active_processes(job: int) -> int:
    accounting = _JobAccounting()
    if not _kernel.QueryInformationJobObject(
        job, _JOB_BASIC_ACCOUNTING_INFORMATION, ctypes.byref(accounting),
        ctypes.sizeof(accounting), None,
    ):
        raise ctypes.WinError(ctypes.get_last_error())
    return accounting.active_processes


def run_in_job(
    command: list[str], environment: dict[str, str], remaining: Callable[[], float], *, transfer=None,
) -> tuple[int, str, str]:
    # File-backed capture needs no reader threads or pipe drain during cleanup.
    with ExitStack() as stack:
        stdin = stack.enter_context(open(os.devnull, "rb"))
        stdout = stack.enter_context(TemporaryFile(mode="w+t", encoding="utf-8", errors="replace"))
        stderr = stack.enter_context(TemporaryFile(mode="w+t", encoding="utf-8", errors="replace"))
        job = _kernel.CreateJobObjectW(None, None)
        if not job:
            raise ctypes.WinError(ctypes.get_last_error())
        stack.callback(_winapi.CloseHandle, job)

        owner = _winapi.GetCurrentProcess()
        with ExitStack() as inherited:
            handles = []
            for stream in (stdin, stdout, stderr):
                handle = _winapi.DuplicateHandle(
                    owner, msvcrt.get_osfhandle(stream.fileno()), owner, 0, True,
                    _winapi.DUPLICATE_SAME_ACCESS,
                )
                inherited.callback(_winapi.CloseHandle, handle)
                handles.append(handle)
            startup = subprocess.STARTUPINFO(
                dwFlags=subprocess.STARTF_USESTDHANDLES, hStdInput=handles[0],
                hStdOutput=handles[1], hStdError=handles[2],
                lpAttributeList={"handle_list": handles},
            )
            remaining()
            process, thread, _, _ = _winapi.CreateProcess(
                None, subprocess.list2cmdline(command), None, None, True,
                _CREATE_SUSPENDED, environment, None, startup,
            )
            stack.callback(_winapi.CloseHandle, process)
            stack.callback(_winapi.CloseHandle, thread)

        assigned = False
        try:
            if not _kernel.AssignProcessToJobObject(job, process):
                raise ctypes.WinError(ctypes.get_last_error())
            assigned = True
            remaining()
            if _kernel.ResumeThread(thread) == 0xFFFFFFFF:
                raise ctypes.WinError(ctypes.get_last_error())
            if transfer is not None:
                transfer.requests += 1
            while _active_processes(job):
                time.sleep(min(0.02, remaining()))
            remaining()
        except BaseException:
            if assigned:
                if not _kernel.TerminateJobObject(job, 1):
                    raise ctypes.WinError(ctypes.get_last_error())
                cleanup_deadline = time.monotonic() + 0.25
                while _active_processes(job) and time.monotonic() < cleanup_deadline:
                    time.sleep(0.01)
            else:
                _winapi.TerminateProcess(process, 1)
            _winapi.WaitForSingleObject(process, 0 if assigned else 250)
            raise
        finally:
            if transfer is not None:
                transfer.received = stdout.buffer.tell()
        stdout.seek(0)
        stderr.seek(0)
        return _winapi.GetExitCodeProcess(process), stdout.read(), stderr.read()
