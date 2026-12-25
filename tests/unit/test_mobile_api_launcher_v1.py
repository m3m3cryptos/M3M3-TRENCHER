"""Dashboard + mobile API launcher (owner rule 2026-12-25: both always together, on one root)."""
from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys
import time

import psutil
import pytest

from m3m3.mobile_api import launcher_v1 as launcher
from m3m3.mobile_api.auth import AuthService


def _args(tmp_path: Path, **over) -> argparse.Namespace:
    values = dict(repository_root=tmp_path / "root", state_dir=tmp_path / "state", api_host="127.0.0.1",
                  run_id="run-1", dashboard_host="0.0.0.0", dashboard_port=18765, api_port=18766,
                  timeout_seconds=5.0)
    values.update(over)
    return argparse.Namespace(**values)


class FakeProcess:
    def __init__(self, pid: int, code: int | None = None) -> None:
        self.pid, self.returncode = pid, code

    def poll(self):
        return self.returncode


def _started(dash_pid=101, api_pid=202):
    return [launcher.Started("dashboard", FakeProcess(dash_pid), 1.0, 18765),
            launcher.Started("mobile_api", FakeProcess(api_pid), 1.0, 18766)]


def _fetch(run_id="run-1", instance="m3m3-0123456789abcdef"):
    def fetch(url, timeout):
        if url.endswith("/api/v1/status"):
            assert url.startswith("http://127.0.0.1:18765")  # wildcard bind probed on loopback
            return {"run_id": run_id}
        return {"api_version": "v1", "instance_id": instance}
    return fetch


OWNERS = {18765: {101}, 18766: {202}}


def test_commands_are_argument_lists_with_the_same_root_and_run(tmp_path):
    args = _args(tmp_path, repository_root=tmp_path / "it's a root; Remove-Item x", run_id="r'; calc")
    commands = launcher.server_commands("py", args, tmp_path / "state")
    dash, api = commands["dashboard"], commands["mobile_api"]
    for command in (dash, api):
        assert command[command.index("--repository-root") + 1] == str(args.repository_root)  # one argv item
        assert command[command.index("--run-id") + 1] == "r'; calc"
        assert command[:3] == ["py", "-u", "-m"]
    assert api[api.index("--state-dir") + 1] == str(tmp_path / "state")


def test_healthy_only_when_everything_holds_in_the_same_pass(tmp_path):
    args = _args(tmp_path)
    assert launcher.check_once(_started(), args, "m3m3-0123456789abcdef", 1.0,
                               listeners=lambda p: OWNERS[p], fetch=_fetch()) is None
    # another process owns the dashboard port (it took the port first): not ours
    reason = launcher.check_once(_started(), args, "m3m3-0123456789abcdef", 1.0,
                                 listeners=lambda p: {999} if p == 18765 else OWNERS[p], fetch=_fetch())
    assert "not served by PID 101" in reason
    # wrong run, or an API with another state (another instance)
    assert "expected 'run-1'" in launcher.check_once(_started(), args, "m3m3-0123456789abcdef", 1.0,
                                                     listeners=lambda p: OWNERS[p], fetch=_fetch(run_id="other"))
    assert "instance" in launcher.check_once(_started(), args, "m3m3-ffffffffffffffff", 1.0,
                                             listeners=lambda p: OWNERS[p], fetch=_fetch())
    # an empty root ("unavailable" sentinel) never passes
    assert "expected 'run-1'" in launcher.check_once(_started(), args, "m3m3-0123456789abcdef", 1.0,
                                                     listeners=lambda p: OWNERS[p], fetch=_fetch(run_id="unavailable"))


def test_a_listener_that_is_a_child_of_the_started_process_counts(tmp_path, monkeypatch):
    """Second review: a Windows venv stub starts the real Python as a child, which owns the socket."""
    monkeypatch.setattr(launcher, "_remember_descendants", lambda item: {item.process.pid, item.process.pid + 1})
    owners = {18765: {102}, 18766: {203}}
    assert launcher.check_once(_started(), _args(tmp_path), "m3m3-0123456789abcdef", 1.0,
                               listeners=lambda p: owners[p], fetch=_fetch()) is None
    stranger = {18765: {102, 999}, 18766: {203}}
    assert "not served" in launcher.check_once(_started(), _args(tmp_path), "m3m3-0123456789abcdef", 1.0,
                                               listeners=lambda p: stranger[p], fetch=_fetch())


def test_a_server_that_dies_after_its_check_fails_the_start(tmp_path):
    """Review: no latched success. A dashboard that was healthy and then exited never yields OK."""
    started = _started()
    calls = {"n": 0}

    def fetch(url, timeout):
        calls["n"] += 1
        if calls["n"] == 2:  # the API not ready yet on the first pass
            raise OSError("connection refused")
        if calls["n"] == 3:
            started[0].process.returncode = 1  # the dashboard dies before the next pass
        return _fetch()(url, timeout)
    clock = iter(range(1000))
    reason = launcher.wait_healthy(started, _args(tmp_path), "m3m3-0123456789abcdef",
                                   clock=lambda: next(clock) * 0.1, sleep=lambda s: None,
                                   listeners=lambda p: OWNERS[p], fetch=fetch)
    assert reason and "dashboard exited" in reason


def test_timeout_is_a_failure(tmp_path):
    t = {"now": 0.0}

    def clock():
        t["now"] += 1.0
        return t["now"]

    def fetch(url, timeout):
        assert timeout <= 5.0
        raise OSError("refused")
    reason = launcher.wait_healthy(_started(), _args(tmp_path), "x", clock=clock, sleep=lambda s: None,
                                   listeners=lambda p: OWNERS[p], fetch=fetch)
    assert reason.startswith("timeout after 5.0s")


def test_stop_kills_only_what_it_started_with_children(tmp_path):
    code = "import subprocess,sys,time; subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); time.sleep(60)"
    parent = subprocess.Popen([sys.executable, "-c", code])
    try:
        deadline = time.monotonic() + 10
        while not psutil.Process(parent.pid).children() and time.monotonic() < deadline:
            time.sleep(0.05)
        child = psutil.Process(parent.pid).children()[0]
        item = launcher.Started("dashboard", parent, psutil.Process(parent.pid).create_time(), 1)
        stale = launcher.Started("mobile_api", FakeProcess(parent.pid), 12345.0, 2)  # a recycled PID
        messages = []
        launcher.stop([stale], messages.append)
        assert parent.poll() is None and "left alone" in messages[0]
        launcher.stop([item], messages.append)
        assert parent.wait(10) is not None
        assert not child.is_running() or child.status() == psutil.STATUS_ZOMBIE
    finally:
        if parent.poll() is None:
            parent.kill()


def test_main_refuses_relative_or_data_state_dirs_and_busy_ports(tmp_path, monkeypatch, capsys):
    (tmp_path / "root").mkdir()
    spawned = []
    spawn = lambda command: spawned.append(command)  # noqa: E731
    base = ["--repository-root", str(tmp_path / "root"), "--api-host", "127.0.0.1", "--run-id", "r"]
    assert launcher.main([*base, "--state-dir", "relative/state"], spawn=spawn) == 1
    assert launcher.main([*base, "--state-dir", str(tmp_path / "root" / "data" / "s")], spawn=spawn) == 1
    assert launcher.main([*base, "--state-dir", str(tmp_path / "root")], spawn=spawn) == 1
    monkeypatch.setattr(launcher, "listener_pids", lambda port: {4242} if port == 8766 else set())
    assert launcher.main([*base, "--state-dir", str(tmp_path / "state")], spawn=spawn) == 1
    assert "port 8766 already has a listener" in capsys.readouterr().out
    assert spawned == []


def test_main_stops_both_when_the_second_start_fails(tmp_path, monkeypatch):
    (tmp_path / "root").mkdir()
    monkeypatch.setattr(launcher, "listener_pids", lambda port: set())
    first = FakeProcess(4321)
    stopped = []
    monkeypatch.setattr(launcher, "stop", lambda started, log: stopped.extend(s.name for s in started))
    monkeypatch.setattr(launcher, "_create_time", lambda pid: 1.0)
    calls = []

    def spawn(command):
        calls.append(command)
        if len(calls) == 2:
            raise OSError("cannot start")
        return first
    with pytest.raises(OSError):
        launcher.main(["--repository-root", str(tmp_path / "root"), "--api-host", "127.0.0.1", "--run-id", "r",
                       "--state-dir", str(tmp_path / "state")], spawn=spawn, tie=lambda: False, on_signals=lambda h: None)
    assert stopped == ["dashboard"]


def test_main_success_leaves_both_running(tmp_path, monkeypatch, capsys):
    (tmp_path / "root").mkdir()
    state = tmp_path / "state"
    instance = AuthService(state).instance_id()
    monkeypatch.setattr(launcher, "listener_pids", lambda port: set())
    monkeypatch.setattr(launcher, "_create_time", lambda pid: 1.0)
    monkeypatch.setattr(launcher, "wait_healthy", lambda started, args, inst: None if inst == instance else "bad")
    monkeypatch.setattr(launcher, "stop", lambda started, log: pytest.fail("must not stop healthy servers"))
    pids = iter([11, 22])
    assert launcher.main(["--repository-root", str(tmp_path / "root"), "--api-host", "127.0.0.1", "--run-id", "r",
                          "--state-dir", str(state)], spawn=lambda c: FakeProcess(next(pids)),
                         supervise_pair=False, tie=lambda: False, on_signals=lambda h: None) == 0
    assert "OK: dashboard and mobile API answer" in capsys.readouterr().out


def test_the_supervisor_stops_the_other_when_one_exits(tmp_path, monkeypatch):
    """Second review: the pairing holds at runtime, not only at start."""
    started = _started()
    stopped = []
    monkeypatch.setattr(launcher, "stop", lambda items, log: stopped.extend(i.name for i in items))
    monkeypatch.setattr(launcher, "_remember_descendants", lambda item: {item.process.pid})
    ticks = {"n": 0}

    def sleep(seconds):
        ticks["n"] += 1
        if ticks["n"] == 3:
            started[1].process.returncode = 1  # the API dies
    assert launcher.supervise(started, lambda m: None, sleep=sleep, interval=0) == launcher.EXIT_FAILED
    assert stopped == ["dashboard", "mobile_api"]


def test_main_without_run_id_is_refused():
    with pytest.raises(SystemExit):
        launcher.main(["--repository-root", ".", "--api-host", "127.0.0.1", "--state-dir", "/x"])


def test_stop_covers_descendants_seen_even_after_the_parent_exited(tmp_path):
    """Second review: a stub that exits must not leave its child (the real server) running."""
    code = "import subprocess,sys,time; subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); time.sleep(1.5)"
    parent = subprocess.Popen([sys.executable, "-c", code])
    item = launcher.Started("dashboard", parent, psutil.Process(parent.pid).create_time(), 1)
    # Keep recording descendants until the parent exits (a Windows venv stub adds intermediate processes).
    while parent.poll() is None:
        launcher._remember_descendants(item)
        time.sleep(0.02)
    assert item.seen
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        alive = [pid for pid in item.seen if psutil.pid_exists(pid)]
        launcher._remember_descendants(item)
        if alive:
            break
        time.sleep(0.05)
    assert alive
    child_pid = alive[0]
    launcher.stop([item], lambda m: None)
    try:
        assert psutil.Process(child_pid).status() == psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        pass



# ---- independent audit (2026-12-25) -----------------------------------------------------------------------

def test_a_slow_status_is_waited_for_not_abandoned(tmp_path):
    """Audit ALTA: /api/v1/status of a large live run can take > 5 s; the check waits the remaining time."""
    timeouts = []

    def fetch(url, timeout):
        timeouts.append(timeout)
        return _fetch()(url, timeout)
    t = {"now": 0.0}
    assert launcher.wait_healthy(_started(), _args(tmp_path, timeout_seconds=300.0), "m3m3-0123456789abcdef",
                                 clock=lambda: t["now"], sleep=lambda s: None,
                                 listeners=lambda p: OWNERS[p], fetch=fetch) is None
    assert timeouts[0] == 300.0


def test_tls_is_passed_to_the_api_and_checked_over_https(tmp_path):
    args = _args(tmp_path, tls_cert=tmp_path / "c.pem", tls_key=tmp_path / "k.pem")
    api = launcher.server_commands("py", args, tmp_path / "state")["mobile_api"]
    assert api[api.index("--tls-cert") + 1] == str(tmp_path / "c.pem") and "--tls-key" in api
    urls = []

    def fetch(url, timeout):
        urls.append(url)
        return _fetch()(url, timeout)
    assert launcher.check_once(_started(), args, "m3m3-0123456789abcdef", 1.0,
                               listeners=lambda p: OWNERS[p], fetch=fetch) is None
    assert urls[1].startswith("https://127.0.0.1:18766")


def test_the_operator_cli_always_supervises():
    with pytest.raises(SystemExit):
        launcher._parser().parse_args(["--repository-root", ".", "--api-host", "h", "--run-id", "r",
                                       "--state-dir", "/x", "--no-supervise"])


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="PR_SET_PDEATHSIG is Linux-only")
def test_servers_die_with_the_launcher_on_linux(tmp_path):
    """Audit MEDIA: a launcher that is killed (not Ctrl+C) does not leave the servers running."""
    script = tmp_path / "fake_launcher.py"
    script.write_text(
        "import subprocess, sys, time\n"
        "from m3m3.mobile_api._tie_lifetime import child_preexec\n"
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], preexec_fn=child_preexec())\n"
        "print(p.pid, flush=True)\n"
        "time.sleep(60)\n")
    import os
    env = {**os.environ, "PYTHONPATH": str(Path(launcher.__file__).resolve().parents[2])}
    parent = subprocess.Popen([sys.executable, str(script)], stdout=subprocess.PIPE, text=True, env=env)
    child_pid = int(parent.stdout.readline())
    parent.kill()
    parent.wait(10)
    deadline = time.monotonic() + 10
    while psutil.pid_exists(child_pid) and time.monotonic() < deadline:
        try:
            if psutil.Process(child_pid).status() == psutil.STATUS_ZOMBIE:
                break
        except psutil.NoSuchProcess:
            break
        time.sleep(0.05)
    assert not psutil.pid_exists(child_pid) or psutil.Process(child_pid).status() == psutil.STATUS_ZOMBIE


@pytest.mark.skipif(sys.platform != "win32", reason="job objects are Windows-only")
def test_servers_die_with_the_launcher_on_windows(tmp_path):
    """Audit MEDIA: closing or killing the launcher (kill-on-close job) stops the servers too."""
    script = tmp_path / "fake_launcher.py"
    script.write_text(
        "import subprocess, sys, time\n"
        "from m3m3.mobile_api._tie_lifetime import tie_children_to_this_process\n"
        "assert tie_children_to_this_process()\n"
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
        "print(p.pid, flush=True)\n"
        "time.sleep(60)\n")
    import os
    env = {**os.environ, "PYTHONPATH": str(Path(launcher.__file__).resolve().parents[2])}
    parent = subprocess.Popen([sys.executable, str(script)], stdout=subprocess.PIPE, text=True, env=env)
    child_pid = int(parent.stdout.readline())
    assert psutil.pid_exists(child_pid)
    parent.kill()
    parent.wait(10)
    deadline = time.monotonic() + 10
    while psutil.pid_exists(child_pid) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not psutil.pid_exists(child_pid)



def test_tls_health_check_trusts_a_ca_issued_leaf(tmp_path):
    """Second audit: a leaf signed by a private CA (or a fullchain) is trusted as given, not only self-signed."""
    import shutil
    import ssl
    if shutil.which("openssl") is None:
        pytest.skip("openssl unavailable")
    run = lambda *a: subprocess.run(["openssl", *a], cwd=tmp_path, check=True, capture_output=True)  # noqa: E731
    run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.pem", "-days", "2",
        "-subj", "/CN=test-ca")
    run("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf.key", "-out", "leaf.csr", "-subj", "/CN=leaf")
    run("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
        "-out", "leaf.pem", "-days", "2")
    import http.server
    import threading

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = b'{"ok": true}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "leaf.pem", tmp_path / "leaf.key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        launcher.use_tls_certificate(tmp_path / "leaf.pem")
        assert launcher.get_json(f"https://127.0.0.1:{server.server_port}/x", 5) == {"ok": True}
    finally:
        server.shutdown()
        launcher._TLS_OPENER = None


def test_relative_tls_paths_are_made_absolute(tmp_path, monkeypatch):
    (tmp_path / "root").mkdir()
    monkeypatch.chdir(tmp_path)
    (tmp_path / "c.pem").write_text("x")
    monkeypatch.setattr(launcher, "use_tls_certificate", lambda cert: None)
    monkeypatch.setattr(launcher, "listener_pids", lambda port: {1})  # stop before spawning
    seen = {}
    real = launcher._parser

    def parser():
        p = real()
        original = p.parse_args

        def parse(argv):
            seen["args"] = original(argv)
            return seen["args"]
        p.parse_args = parse
        return p
    monkeypatch.setattr(launcher, "_parser", parser)
    launcher.main(["--repository-root", "root", "--api-host", "127.0.0.1", "--run-id", "r",
                   "--state-dir", str(tmp_path / "state"), "--tls-cert", "c.pem", "--tls-key", "k.pem"],
                  spawn=lambda c: pytest.fail("no spawn"), tie=lambda: False, on_signals=lambda h: None)
    assert seen["args"].tls_cert.is_absolute() and seen["args"].tls_key.is_absolute()
