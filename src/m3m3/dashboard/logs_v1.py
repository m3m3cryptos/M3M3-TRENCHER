"""Incremental, redacted tails of a run's service logs.

Only append-only text logs under the repository root are read; no SQLite is
opened.  Every line passes through secret redaction before it leaves the
process, including exact values of the configured provider secrets.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
from typing import Any

from dotenv import dotenv_values


LOGS_SCHEMA_V1 = "m3m3-dashboard-logs/v1"
MAX_CHUNK_BYTES = 64 * 1024
TAIL_BYTES = 48 * 1024
MAX_LINES = 1000
SECRET_ENV_NAMES = ("GMGN_API_KEY", "COINGECKO_DEMO_API_KEY", "SOLANA_RPC_URL", "ROBINHOOD_RPC_URL")
_ASSIGNMENT = re.compile(
    r"(?i)((?:api[_-]?key|access[_-]?token|token|secret|password|authorization|bearer)"
    r"[\"']?\s*[:=]\s*[\"']?)([^\s\"',&}]+)"
)
_QUERY = re.compile(r"(?i)([?&](?:api[_-]?key|key|token|access_token)=)[^&\s\"']+")
_USERINFO = re.compile(r"(://)[^/\s:@]+:[^/\s@]+@")


def _secret_values(repository_root: Path) -> list[str]:
    values = {os.environ.get(name, "") for name in SECRET_ENV_NAMES}
    env_file = repository_root / ".env"
    if env_file.exists():
        file_values = dotenv_values(env_file)
        values.update(file_values.get(name) or "" for name in SECRET_ENV_NAMES)
    return sorted((value for value in values if len(value) >= 6), key=len, reverse=True)


def redact_line(line: str, secrets: list[str]) -> str:
    for value in secrets:
        line = line.replace(value, "[REDACTED]")
    line = _USERINFO.sub(r"\1[REDACTED]@", line)
    line = _QUERY.sub(r"\1[REDACTED]", line)
    return _ASSIGNMENT.sub(r"\1[REDACTED]", line)


def _contract_roots(campaign_root: Path) -> dict[str, Any]:
    try:
        return json.loads((campaign_root / "contract.json").read_text(encoding="utf-8")).get("roots", {})
    except (OSError, ValueError, AttributeError):
        return {}


def log_services_v1(
    repository_root: Path, run_id: str, campaign_root: Path, market_root: Path,
    *, provenance_v1: bool = False,
) -> dict[str, Path]:
    """Map a stable service name to each existing log file of one run."""
    root = repository_root.resolve()
    services: dict[str, Path] = {}

    def add(name: str, path: Path) -> None:
        try:
            resolved = path.resolve()
        except OSError:
            return
        if resolved.is_file() and resolved.is_relative_to(root):
            services[name] = resolved

    for path in sorted((campaign_root / "logs").glob("*.log")):
        add(path.stem, path)
    add("drain", campaign_root / "reports" / "drain-progress.jsonl")
    for path in sorted(market_root.glob("*.log")):
        add(path.stem.replace("m3m3_shadow_v1", "market").replace("_", "-"), path)
    if provenance_v1:
        # A copied campaign retains the writer's absolute contract paths.
        # Discover its local logs from the same layout as the read model.
        from .read_model_v1 import DashboardPathsV1

        add("market-native", market_root / "m3m3_shadow_v1_native.jsonl")
        for chain, chain_run_id in (("solana", run_id), ("robinhood", f"{run_id}-robinhood")):
            paths = DashboardPathsV1(root, chain_run_id)
            add(f"intake-{chain}", paths.intake / "telemetry/warnings.jsonl")
            add(f"runtime-{chain}", paths.runtime / "telemetry/warnings.jsonl")
            add(f"collector-{chain}", root / "data/shadow/prospective_evidence/v6_8_3a"
                / chain_run_id / "warnings/warnings.jsonl")
        return services
    roots = _contract_roots(campaign_root)
    for kind, label in (("intake", "intake"), ("decision_runtime", "runtime")):
        for chain, value in sorted((roots.get(kind) or {}).items()):
            add(f"{label}-{chain}", Path(value) / "telemetry" / "warnings.jsonl")
    if not roots:
        add("runtime", repository_root / "data/shadow/decision_runtime/v6_8_1" / run_id / "telemetry" / "warnings.jsonl")
    return services


def read_log_chunk_v1(path: Path, cursor: int | None, secrets: list[str]) -> dict[str, Any]:
    size = path.stat().st_size
    reset = cursor is None or cursor < 0 or cursor > size
    start = max(0, size - TAIL_BYTES) if reset else cursor
    with path.open("rb") as stream:
        stream.seek(start)
        data = stream.read(MAX_CHUNK_BYTES)
    if reset and start > 0:
        # Drop the partial first line of a tail.
        newline = data.find(b"\n")
        skipped = newline + 1 if newline >= 0 else len(data)
        start += skipped
        data = data[skipped:]
    end = data.rfind(b"\n")
    complete = data[:end + 1] if end >= 0 else b""
    lines = complete.decode("utf-8", errors="replace").splitlines()[-MAX_LINES:]
    return {
        "cursor": start + len(complete),
        "size": size,
        "reset": reset,
        "lines": [redact_line(line, secrets) for line in lines],
    }


def logs_payload_v1(
    repository_root: Path, run_id: str, campaign_root: Path, market_root: Path,
    *, service: str | None, cursor: int | None, provenance_v1: bool = False,
) -> dict[str, Any]:
    services = log_services_v1(repository_root, run_id, campaign_root, market_root, provenance_v1=provenance_v1)
    listing = []
    for name, path in services.items():
        stat = path.stat()
        listing.append({
            "name": name, "path": path.relative_to(repository_root.resolve()).as_posix(),
            "size": stat.st_size, "modified_ns": stat.st_mtime_ns,
        })
    payload: dict[str, Any] = {"schema_version": LOGS_SCHEMA_V1, "run_id": run_id, "services": listing}
    if service is not None:
        if service not in services:
            raise KeyError(service)
        payload["service"] = service
        payload.update(read_log_chunk_v1(services[service], cursor, _secret_values(repository_root)))
    return payload


__all__ = ["LOGS_SCHEMA_V1", "log_services_v1", "logs_payload_v1", "read_log_chunk_v1", "redact_line"]
