"""Start the dashboard and the Android mobile API together, on one repository root (owner rule, 2026-12-25).

What the dashboard shows, the app must show, and the two always run together. This launcher starts both
servers from this checkout, each in its own visible console on Windows, over the same ``--repository-root``
and ``--run-id``; the mobile API keeps its users, sessions and published APKs in ``--state-dir``.

Fail closed, and touch only what it started:

* arguments go to the servers as an argument list (no shell, no string building), so paths and run ids are
  never interpreted as commands;
* a port that already has a listener refuses the start;
* the start succeeds only when, in the same check, both started processes are alive, the listener on each
  port is the started process or one of its descendants (a Windows virtual environment runs the real Python as
  a child of the launcher stub), the dashboard answers ``/api/v1/status`` with ``--run-id`` (required), and the
  API answers ``/api/v1/capabilities`` with the ``instance_id`` stored in ``--state-dir``;
* on any failure (timeout, a process exiting, an exception) it stops every process it started and every
  descendant it has seen, each only while its PID still has the recorded creation time;
* then it stays running as the pair's supervisor: if either server exits, it stops the other. The servers'
  lifetime is tied to the launcher's (``_tie_lifetime``: a kill-on-close job on Windows, PDEATHSIG on Linux), so
  closing the launcher's window, logging off or killing it stops both too; one never runs without the other.
* health checks wait as long as the start allows (one request at a time, never abandoned and re-sent every few
  seconds), because ``/api/v1/status`` of a large live run can take well over 5 seconds;
* ``--tls-cert``/``--tls-key`` are passed to the API, and its health check then uses HTTPS against that cert.

Run data is served read-only. The API writes only its ``--state-dir`` and the Wallet tab's watchlist under
``<repository-root>/var/wallet-view`` (never ``data/``).
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import ipaddress
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Callable, Sequence
from urllib.error import URLError
from urllib.request import HTTPSHandler, ProxyHandler, build_opener
import ssl

import psutil

from .auth import AuthService, StateError
from ._tie_lifetime import child_preexec, stop_on_termination_signals, tie_children_to_this_process
from .cli import resolve_state_dir

CHECKOUT = Path(__file__).resolve().parents[3]
EXIT_OK, EXIT_FAILED = 0, 1


@dataclass
class Started:
    name: str
    process: Any  # subprocess.Popen
    create_time: float | None
    port: int
    seen: dict[int, float] | None = None  # descendants observed: pid -> creation time


def _remember_descendants(item: Started) -> set[int]:
    """The started process and its live descendants (pids); records each descendant's creation time."""
    if item.seen is None:
        item.seen = {}
    pids = {item.process.pid}
    try:
        for child in psutil.Process(item.process.pid).children(recursive=True):
            try:
                item.seen.setdefault(child.pid, child.create_time())
                pids.add(child.pid)
            except psutil.Error:
                continue
    except psutil.Error:
        pass
    return pids


def _probe_host(host: str) -> str:
    """Where to send the health check for a bind address (a wildcard bind is checked on loopback)."""
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return host
    if address.is_unspecified:
        return "::1" if address.version == 6 else "127.0.0.1"
    return host


def _url(host: str, port: int, path: str, scheme: str = "http") -> str:
    probe = _probe_host(host)
    return f"{scheme}://[{probe}]:{port}{path}" if ":" in probe else f"{scheme}://{probe}:{port}{path}"


def listener_pids(port: int) -> set[int]:
    """PIDs listening on ``port`` (any address). An unreadable table raises: the caller fails closed."""
    return {c.pid for c in psutil.net_connections(kind="inet")
            if c.status == psutil.CONN_LISTEN and c.laddr and c.laddr.port == port and c.pid is not None}


_OPENER = build_opener(ProxyHandler({}))  # health checks of our own servers never go through a proxy
_TLS_OPENER: Any = None


def use_tls_certificate(cert: Path) -> None:
    """HTTPS health checks trust exactly the API's own certificate (self-signed is fine; no hostname check,
    the identity is proven by the instance id the API returns)."""
    global _TLS_OPENER
    context = ssl.create_default_context(cafile=str(cert))
    context.check_hostname = False
    # Trust the given file itself even when it is a leaf issued by a CA (or a fullchain), not only self-signed.
    context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
    _TLS_OPENER = build_opener(ProxyHandler({}), HTTPSHandler(context=context))


def get_json(url: str, timeout: float) -> Any:
    opener = _TLS_OPENER if url.startswith("https://") and _TLS_OPENER is not None else _OPENER
    with opener.open(url, timeout=timeout) as response:  # noqa: S310 - local health check of our own servers
        if response.status != 200:
            raise URLError(f"HTTP {response.status}")
        return json.loads(response.read(1 << 20))


def server_commands(python: str, args: argparse.Namespace, state_dir: Path) -> dict[str, list[str]]:
    run = ["--run-id", args.run_id] if args.run_id else []
    tls = ["--tls-cert", str(args.tls_cert), "--tls-key", str(args.tls_key)] if getattr(args, "tls_cert", None) else []
    root = str(args.repository_root)
    return {
        "dashboard": [python, "-u", "-m", "m3m3.dashboard.server", "--mode", "real", "--repository-root", root,
                      *run, "--host", args.dashboard_host, "--port", str(args.dashboard_port)],
        "mobile_api": [python, "-u", "-m", "m3m3.mobile_api", "serve", "--mode", "real", "--repository-root", root,
                       "--state-dir", str(state_dir), *run, "--host", args.api_host, "--port", str(args.api_port),
                       *tls],
    }


def _spawn(command: Sequence[str]) -> Any:
    flags = getattr(subprocess, "CREATE_NEW_CONSOLE", 0)  # a visible window per server on Windows
    return subprocess.Popen(list(command), cwd=str(CHECKOUT), creationflags=flags,  # noqa: S603 - argument list
                            preexec_fn=child_preexec())


def _create_time(pid: int) -> float | None:
    try:
        return psutil.Process(pid).create_time()
    except psutil.Error:
        return None


def _owned(pid: int, create_time: float | None) -> Any:
    """psutil.Process for ``pid`` if it is still the process with that creation time, else None."""
    if create_time is None:
        return None
    try:
        process = psutil.Process(pid)
        return process if process.create_time() == create_time else None
    except psutil.Error:
        return None


def stop(started: Sequence[Started], log: Callable[[str], None]) -> None:
    """Stop every process this launcher started and every descendant it saw (current descendants included),
    each only while its PID still has the recorded creation time. One failure never stops the rest."""
    for item in started:
        if item.create_time is None:
            item.create_time = _create_time(item.process.pid)  # best effort; None leaves the parent alone
        _remember_descendants(item) if _owned(item.process.pid, item.create_time) else None
        candidates = [(pid, created) for pid, created in (item.seen or {}).items()]
        candidates.append((item.process.pid, item.create_time))
        victims = []
        for pid, created in candidates:
            process = _owned(pid, created)
            if process is None:
                if psutil.pid_exists(pid) and pid == item.process.pid:
                    log(f"{item.name}: PID {pid} no longer (or not provably) the process started here; left alone")
                continue
            victims.append(process)
        for victim in victims:
            try:
                victim.kill()
            except psutil.NoSuchProcess:
                pass
            except psutil.Error as error:
                log(f"{item.name}: cannot stop PID {victim.pid}: {error}")
        _gone, alive = psutil.wait_procs(victims, timeout=10)
        if alive:
            log(f"{item.name}: could not stop PIDs {[p.pid for p in alive]}")


def check_once(started: Sequence[Started], args: argparse.Namespace, instance_id: str, timeout: float,
               *, listeners: Callable[[int], set[int]] = listener_pids,
               fetch: Callable[[str, float], Any] = get_json) -> str | None:
    """None when both servers are healthy right now; otherwise the reason. All conditions in one pass."""
    for item in started:
        if item.process.poll() is not None:
            return f"{item.name} exited with code {item.process.returncode}"
    for item in started:
        owners = listeners(item.port)
        ours = _remember_descendants(item)
        if not owners or not owners <= ours:
            return f"{item.name}: port {item.port} is not served by PID {item.process.pid} or its children (listeners {sorted(owners)})"
    status = fetch(_url(args.dashboard_host, args.dashboard_port, "/api/v1/status"), timeout)
    served = status.get("run_id") if isinstance(status, dict) else None
    if served != args.run_id:
        return f"dashboard serves run {served!r}, expected {args.run_id!r}"
    scheme = "https" if getattr(args, "tls_cert", None) else "http"
    capabilities = fetch(_url(args.api_host, args.api_port, "/api/v1/capabilities", scheme), timeout)
    if not isinstance(capabilities, dict) or capabilities.get("api_version") != "v1" \
            or capabilities.get("instance_id") != instance_id:
        return "mobile API: capabilities do not match this state directory's instance"
    for item in started:  # still alive after the checks: a server that died meanwhile never counts as healthy
        if item.process.poll() is not None:
            return f"{item.name} exited with code {item.process.returncode}"
    return None


def wait_healthy(started: Sequence[Started], args: argparse.Namespace, instance_id: str, *,
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep,
                 **check: Any) -> str | None:
    deadline = clock() + args.timeout_seconds
    reason = "not checked"
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            return f"timeout after {args.timeout_seconds}s: {reason}"
        try:
            # The whole remaining time: a slow status (large live run) is waited for, never abandoned and re-sent.
            reason = check_once(started, args, instance_id, max(0.5, remaining), **check)
        except (OSError, ValueError, psutil.Error) as error:
            reason = f"health check: {type(error).__name__}: {error}"
        if reason is None:
            return None
        if any(item.process.poll() is not None for item in started):
            return reason  # a server died: no point waiting
        sleep(min(2.0, max(0.0, deadline - clock())))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="m3m3-dashboard-and-mobile-api")
    parser.add_argument("--repository-root", type=Path, required=True, help="the root that hosts the campaigns")
    parser.add_argument("--state-dir", type=Path, required=True, help="absolute; users, sessions, published APKs")
    parser.add_argument("--api-host", required=True)
    parser.add_argument("--run-id", required=True, help="the run the dashboard shows; both serve exactly this run")
    parser.add_argument("--dashboard-host", default="127.0.0.1", help="0.0.0.0 only for a trusted LAN")
    parser.add_argument("--dashboard-port", type=int, default=8765)
    parser.add_argument("--api-port", type=int, default=8766)
    parser.add_argument("--timeout-seconds", type=float, default=300.0)
    parser.add_argument("--tls-cert", type=Path, help="passed to the API (with --tls-key); off loopback use TLS or a trusted tunnel")
    parser.add_argument("--tls-key", type=Path)
    return parser


def supervise(started: Sequence[Started], log: Callable[[str], None], *,
              sleep: Callable[[float], None] = time.sleep, interval: float = 5.0) -> int:
    """Keep the pair together: when either server exits, stop the other and return EXIT_FAILED."""
    while True:
        for item in started:
            _remember_descendants(item)
            if item.process.poll() is not None:
                log(f"{item.name} exited with code {item.process.returncode}: stopping the other one")
                stop(started, log)
                return EXIT_FAILED
        sleep(interval)


def main(argv: list[str] | None = None, *, spawn: Callable[[Sequence[str]], Any] = _spawn,
         supervise_pair: bool = True, tie: Callable[[], bool] = tie_children_to_this_process,
         on_signals: Callable[[Callable[[], None]], None] = stop_on_termination_signals) -> int:
    args = _parser().parse_args(argv)
    log = lambda message: print(message, flush=True)  # noqa: E731
    try:
        if bool(args.tls_cert) != bool(args.tls_key):
            raise StateError("--tls-cert and --tls-key must be given together")
        if args.tls_cert:
            # The servers start in the checkout: pass absolute paths, as for the repository root.
            args.tls_cert, args.tls_key = args.tls_cert.resolve(), args.tls_key.resolve()
            use_tls_certificate(args.tls_cert)
        if not args.state_dir.is_absolute():
            raise StateError("--state-dir must be an absolute path")
        if not args.repository_root.is_dir():
            raise StateError("--repository-root is not a directory")
        args.repository_root = args.repository_root.resolve()
        state_dir = resolve_state_dir(args.repository_root, args.state_dir)
        instance_id = AuthService(state_dir).instance_id()
        for port in (args.dashboard_port, args.api_port):
            if listener_pids(port):
                raise StateError(f"port {port} already has a listener: nothing started (stop it first, by exact PID)")
    except (StateError, OSError, psutil.Error) as error:
        log(f"error: {error}")
        return EXIT_FAILED
    commands = server_commands(sys.executable, args, state_dir)
    started: list[Started] = []
    healthy = False
    if tie():
        log("servers tied to this window: closing it stops both")
    on_signals(lambda: stop(started, log))
    try:
        for name, port in (("dashboard", args.dashboard_port), ("mobile_api", args.api_port)):
            process = spawn(commands[name])
            started.append(Started(name, process, _create_time(process.pid), port))
            log(f"{name}: started PID {process.pid}")
        reason = wait_healthy(started, args, instance_id)
        if reason is None:
            log(f"OK: dashboard and mobile API answer on root {args.repository_root}, run {args.run_id}, "
                f"API instance {instance_id}")
            if not supervise_pair:  # tests only: the operator CLI always supervises
                healthy = True
                return EXIT_OK
            log("supervising the pair: Ctrl+C in this window stops both")
            return supervise(started, log)
        log(f"FAILED: {reason}")
        log("to see a server's own error, run its command by hand:")
        for name, command in commands.items():
            log(f"  {name}: {subprocess.list2cmdline(command)}")
        return EXIT_FAILED
    finally:
        if not healthy:
            log("stopping the processes started here")
            stop(started, log)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
