"""Local installation check. Uses synthetic fixtures and a disposable user."""
from contextlib import contextmanager
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile

from m3m3.mobile_api.auth import AuthService, state_dir_for


@contextmanager
def serve(root, module, *args):
    command = [sys.executable, "-u", "-m", module, *args, "--mode", "fixture",
               "--repository-root", str(root), "--host", "127.0.0.1", "--port", "0"]
    with subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, text=True) as proc:
        try:
            for line in proc.stdout:
                match = re.search(r"url=http://127\.0\.0\.1:(\d+)", line)
                if match:
                    yield int(match.group(1))
                    return
            raise RuntimeError(f"{module} failed to start")
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()


def request(port, path, *, payload=None, token=None, expected=200):
    client = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        body = json.dumps(payload) if payload is not None else None
        client.request("POST" if body else "GET", path, body=body, headers=headers)
        response = client.getresponse()
        data = response.read()
        if response.status != expected or not data:
            raise RuntimeError(f"{path}: HTTP {response.status}, expected {expected} and content")
        return json.loads(data) if path.startswith("/api/") else data
    finally:
        client.close()


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        password = secrets.token_urlsafe(24)
        AuthService(state_dir_for(root)).add_user("demo", password)
        with serve(root, "m3m3.dashboard.server") as web:
            for path in ("/", "/styles.css", "/app.js", "/api/v1/status"):
                request(web, path)
            print("PASS dashboard")
        with serve(root, "m3m3.mobile_api.cli", "serve") as api:
            request(api, "/api/v1/capabilities")
            request(api, "/api/v1/runs", expected=401)
            login = request(api, "/api/v1/auth/login",
                            payload={"username": "demo", "password": password})
            token = login["access_token"]
            request(api, "/api/v1/runs", token=token)
            request(api, "/api/v1/status", token=token)
            request(api, "/api/v1/auth/logout", payload={}, token=token)
            request(api, "/api/v1/runs", token=token, expected=401)
            print("PASS mobile API, login, protected reads and logout")


if __name__ == "__main__":
    main()
