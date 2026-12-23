"""Provider transport for GMGN CLI.

This class is deliberately unaware of token scoring, SQLite and trading. The
legacy adapter remains the source of command semantics until its acquisition
code is split out completely.
"""
from __future__ import annotations

import os
import signal
import subprocess
from dataclasses import dataclass
from threading import Thread
import time
from typing import Callable, Sequence

from m3m3.core.config import GMGN_CLI, subprocess_environment
from m3m3.providers.acquisition_limit import POLL_SECONDS
from .parser import parse_json_payload

if os.name == "nt":
    from ._windows_job import run_in_job


class GMGNCancelled(Exception):
    """The campaign stopped while waiting on the CLI."""


@dataclass(frozen=True)
class GMGNResponse:
    payload: dict
    stdout: str
    stderr: str
    returncode: int


class GMGNClient:
    """Small, injectable wrapper around an already-installed gmgn-cli."""

    def __init__(self, executable: str = GMGN_CLI, timeout_seconds: int = 30):
        self.executable = executable
        self.transfer = None
        self.timeout_seconds = timeout_seconds

    def run(
        self, args: Sequence[str], *, timeout_seconds: float | None = None,
        cancelled: Callable[[], bool] | None = None,
    ) -> GMGNResponse:
        command = [self.executable, *map(str, args)]
        timeout = self.timeout_seconds if timeout_seconds is None else min(
            self.timeout_seconds, timeout_seconds,
        )
        deadline = time.monotonic() + timeout

        def remaining() -> float:
            if cancelled is not None and cancelled():
                raise GMGNCancelled()
            seconds = deadline - time.monotonic()
            if seconds <= 0:
                raise subprocess.TimeoutExpired(command, timeout)
            return seconds

        environment = subprocess_environment()
        # This transport is intentionally read-only.  Never pass signing
        # material to the child even when an unrelated shell configured it.
        environment.pop("GMGN_PRIVATE_KEY", None)
        transfer = self.transfer if tuple(args[:2]) == ("market", "trenches") else None
        if os.name == "nt":
            returncode, stdout, stderr = run_in_job(command, environment, remaining, transfer=transfer)
        else:
            remaining()
            process = subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                **({} if transfer is not None else {"encoding": "utf-8", "errors": "replace"}),
                env=environment, start_new_session=True,
            )
            if transfer is not None:
                transfer.requests += 1
            try:
                while True:
                    try:
                        wait = remaining()
                        stdout, stderr = process.communicate(
                            timeout=min(wait, POLL_SECONDS) if cancelled is not None else wait,
                        )
                        if transfer is not None:
                            transfer.received = len(stdout)
                            # Match subprocess text mode, including universal newlines.
                            stdout, stderr = (s.decode("utf-8", "replace").replace("\r\n", "\n").replace("\r", "\n")
                                              for s in (stdout, stderr))
                        returncode = process.returncode
                        break
                    except subprocess.TimeoutExpired as exc:
                        if transfer is not None and exc.output is not None:
                            transfer.received = len(exc.output)  # communicate returns cumulative output.
                        remaining()
            except BaseException:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=0.25)
                except subprocess.TimeoutExpired:
                    Thread(target=process.wait, name="gmgn-reaper", daemon=True).start()
                raise
            finally:
                process.stdout.close()
                process.stderr.close()
        payload = parse_json_payload(stdout) if stdout.strip() else {}
        return GMGNResponse(
            payload=payload,
            stdout=stdout,
            stderr=stderr,
            returncode=returncode,
        )
