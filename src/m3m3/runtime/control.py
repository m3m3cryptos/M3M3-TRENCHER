"""Portable M3M3 runtime census and diagnostics.

This module is deliberately read-only in V1. It discovers M3M3 Python
processes through psutil, groups known services, identifies supervisor-owned
workers and flags duplicate standalone services without stopping anything.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import os
import psutil
from typing import Any, Iterable, Mapping, Sequence


SCHEMA_VERSION = "m3m3-runtime-control/v1"

KNOWN_MODULES: dict[str, str] = {
    "m3m3.runtime.supervisor": "runtime-supervisor",
    "m3m3.campaign.shadow_v1": "gmgn-shadow-supervisor",
    "m3m3.ingestion.gmgn.shadow_runner_v1": "gmgn-trenches",
    "m3m3.ingestion.gmgn.shadow_enrichment_v1": "gmgn-enrichment",
    "m3m3.fusion.materializer_v1": "gmgn-fusion",
    "m3m3.campaign.wallet_intelligence_v1": "wallet-intelligence",
    "m3m3.ingestion.gecko.shadow_v1": "gecko-shadow",
}

SUPERVISOR_WORKERS = frozenset({
    "gmgn-trenches",
    "gmgn-enrichment",
    "gmgn-fusion",
})

TOP_LEVEL_SERVICES = frozenset({
    "gmgn-shadow-supervisor",
    "wallet-intelligence",
    "gecko-shadow",
})


@dataclass(frozen=True)
class RuntimeProcess:
    pid: int
    parent_pid: int | None
    service: str
    module: str
    created_at_utc: str | None
    command: tuple[str, ...]
    status: str
    username: str | None

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["command"] = list(self.command)
        return payload


def _utc_from_epoch(value: float | None) -> str | None:
    if value is None:
        return None
    try:
        return datetime.fromtimestamp(
            float(value), tz=timezone.utc
        ).isoformat().replace("+00:00", "Z")
    except (OverflowError, OSError, TypeError, ValueError):
        return None


def _module_from_cmdline(command: Sequence[str]) -> str | None:
    items = list(command)
    for index, value in enumerate(items[:-1]):
        if value == "-m":
            module = items[index + 1]
            return module if module in KNOWN_MODULES else None
    return None


RUN_SUBCOMMAND_MODULES = frozenset({
    "m3m3.runtime.supervisor",
    "m3m3.campaign.shadow_v1",
    "m3m3.campaign.wallet_intelligence_v1",
    "m3m3.ingestion.gecko.shadow_v1",
})


def _is_long_lived_runtime_invocation(
    module: str,
    command: Sequence[str],
) -> bool:
    """Exclude diagnostic/administrative CLI invocations from the census."""
    if module not in RUN_SUBCOMMAND_MODULES:
        return True
    items = list(command)
    try:
        module_index = items.index(module)
    except ValueError:
        return False
    tail = items[module_index + 1:]
    return bool(tail) and tail[0] == "run"


def discover_processes(
    *,
    process_iter: Iterable[Any] | None = None,
) -> tuple[RuntimeProcess, ...]:
    """Discover only known M3M3 module processes."""
    iterator = process_iter or psutil.process_iter(
        ["pid", "ppid", "cmdline", "create_time", "status", "username"]
    )
    found: list[RuntimeProcess] = []
    for process in iterator:
        try:
            info = getattr(process, "info", None)
            if info is None:
                info = {
                    "pid": process.pid,
                    "ppid": process.ppid(),
                    "cmdline": process.cmdline(),
                    "create_time": process.create_time(),
                    "status": process.status(),
                    "username": process.username(),
                }
            command = tuple(str(item) for item in (info.get("cmdline") or ()))
            module = _module_from_cmdline(command)
            if module is None or not _is_long_lived_runtime_invocation(
                module,
                command,
            ):
                continue
            pid = int(info["pid"])
            parent = info.get("ppid")
            found.append(
                RuntimeProcess(
                    pid=pid,
                    parent_pid=int(parent) if parent is not None else None,
                    service=KNOWN_MODULES[module],
                    module=module,
                    created_at_utc=_utc_from_epoch(info.get("create_time")),
                    command=command,
                    status=str(info.get("status") or "unknown"),
                    username=(
                        str(info["username"])
                        if info.get("username") is not None
                        else None
                    ),
                )
            )
        except (
            psutil.AccessDenied,
            psutil.NoSuchProcess,
            psutil.ZombieProcess,
            OSError,
            ValueError,
        ):
            continue
    return tuple(sorted(found, key=lambda item: (item.service, item.pid)))


def _group(
    processes: Iterable[RuntimeProcess],
) -> dict[str, list[RuntimeProcess]]:
    grouped: dict[str, list[RuntimeProcess]] = {}
    for process in processes:
        grouped.setdefault(process.service, []).append(process)
    return grouped


def build_status(
    processes: Iterable[RuntimeProcess],
) -> dict[str, Any]:
    """Build a deterministic runtime report without changing processes."""
    rows = tuple(processes)
    grouped = _group(rows)
    supervisor_pids = {
        process.pid
        for process in grouped.get("gmgn-shadow-supervisor", ())
    }
    runtime_supervisors = grouped.get("runtime-supervisor", [])
    runtime_supervisor_pids = {item.pid for item in runtime_supervisors}

    top_level: dict[str, Any] = {}
    warnings: list[dict[str, Any]] = []

    for service in sorted(TOP_LEVEL_SERVICES):
        service_rows = grouped.get(service, [])
        count = len(service_rows)
        state = "STOPPED" if count == 0 else "RUNNING" if count == 1 else "DUPLICATE"
        top_level[service] = {
            "state": state,
            "count": count,
            "pids": [item.pid for item in service_rows],
            "created_at_utc": [
                item.created_at_utc for item in service_rows
            ],
        }
        if count == 0:
            warnings.append({
                "kind": "MISSING_TOP_LEVEL_SERVICE",
                "service": service,
                "pids": [],
            })
        elif count > 1:
            warnings.append({
                "kind": "DUPLICATE_TOP_LEVEL_SERVICE",
                "service": service,
                "pids": [item.pid for item in service_rows],
            })

    runtime_supervisor = {
        "state": (
            "STOPPED"
            if not runtime_supervisors
            else "RUNNING"
            if len(runtime_supervisors) == 1
            else "DUPLICATE"
        ),
        "count": len(runtime_supervisors),
        "pids": [item.pid for item in runtime_supervisors],
        "created_at_utc": [item.created_at_utc for item in runtime_supervisors],
    }
    if len(runtime_supervisors) > 1:
        warnings.append({
            "kind": "DUPLICATE_RUNTIME_SUPERVISOR",
            "service": "runtime-supervisor",
            "pids": [item.pid for item in runtime_supervisors],
        })
    elif len(runtime_supervisors) == 1:
        runtime_pid = runtime_supervisors[0].pid
        unmanaged = [
            item
            for service in TOP_LEVEL_SERVICES
            for item in grouped.get(service, ())
            if item.parent_pid != runtime_pid
        ]
        if unmanaged:
            warnings.append({
                "kind": "UNMANAGED_TOP_LEVEL_SERVICE",
                "service": "runtime-supervisor",
                "pids": [item.pid for item in unmanaged],
            })

    workers: dict[str, Any] = {}
    for service in sorted(SUPERVISOR_WORKERS):
        service_rows = grouped.get(service, [])
        owned = [
            item for item in service_rows
            if item.parent_pid in supervisor_pids
        ]
        orphan = [
            item for item in service_rows
            if item.parent_pid not in supervisor_pids
        ]
        workers[service] = {
            "count": len(service_rows),
            "owned_count": len(owned),
            "orphan_count": len(orphan),
            "pids": [item.pid for item in service_rows],
            "owned_pids": [item.pid for item in owned],
            "orphan_pids": [item.pid for item in orphan],
        }
        if orphan:
            warnings.append({
                "kind": "ORPHAN_SUPERVISOR_WORKER",
                "service": service,
                "pids": [item.pid for item in orphan],
            })

    expected_workers = (
        bool(supervisor_pids)
        and all(workers[name]["owned_count"] == 1 for name in SUPERVISOR_WORKERS)
    )
    supervisor_extra = (
        any(workers[name]["owned_count"] != 1 for name in SUPERVISOR_WORKERS)
        if supervisor_pids
        else False
    )
    if supervisor_extra:
        warnings.append({
            "kind": "GMGN_SUPERVISOR_WORKER_TOPOLOGY",
            "message": "running supervisor does not own exactly one of each worker",
        })

    if len(supervisor_pids) > 1:
        expected_workers = False

    top_level_complete = all(
        top_level[name]["count"] == 1 for name in TOP_LEVEL_SERVICES
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "controller_pid": os.getpid(),
        "process_count": len(rows),
        "healthy_topology": (
            not warnings and expected_workers and top_level_complete
        ),
        "runtime_supervisor": runtime_supervisor,
        "top_level": top_level,
        "gmgn_workers": workers,
        "warnings": warnings,
        "processes": [item.to_dict() for item in rows],
    }


def runtime_status() -> dict[str, Any]:
    return build_status(discover_processes())


def _format_age(created_at_utc: str | None) -> str:
    if created_at_utc is None:
        return "?"
    try:
        created = datetime.fromisoformat(created_at_utc.replace("Z", "+00:00"))
        seconds = max(
            0,
            int((datetime.now(timezone.utc) - created).total_seconds()),
        )
    except ValueError:
        return "?"
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"
    return f"{seconds // 86400}d{(seconds % 86400) // 3600:02d}h"


def _print_human(report: Mapping[str, Any]) -> None:
    print("M3M3 RUNTIME")
    print("=" * 72)
    runtime = report["runtime_supervisor"]
    runtime_pids = ",".join(str(pid) for pid in runtime["pids"]) or "-"
    runtime_ages = ",".join(
        _format_age(value) for value in runtime["created_at_utc"]
    ) or "-"
    print(
        f"{'runtime-supervisor':<26} {runtime['state']:<10} "
        f"pid={runtime_pids:<14} age={runtime_ages}"
    )
    print("-" * 72)
    for service in (
        "gmgn-shadow-supervisor",
        "wallet-intelligence",
        "gecko-shadow",
    ):
        item = report["top_level"][service]
        pid_text = ",".join(str(pid) for pid in item["pids"]) or "-"
        ages = ",".join(
            _format_age(value) for value in item["created_at_utc"]
        ) or "-"
        print(
            f"{service:<26} {item['state']:<10} "
            f"pid={pid_text:<14} age={ages}"
        )

    print("-" * 72)
    for service in ("gmgn-trenches", "gmgn-enrichment", "gmgn-fusion"):
        item = report["gmgn_workers"][service]
        pid_text = ",".join(str(pid) for pid in item["pids"]) or "-"
        ownership = (
            "owned"
            if item["owned_count"] == 1 and item["orphan_count"] == 0
            else f"owned={item['owned_count']} orphan={item['orphan_count']}"
        )
        print(f"{service:<26} WORKER     pid={pid_text:<14} {ownership}")

    print("=" * 72)
    print(
        f"known_processes={report['process_count']} "
        f"healthy_topology={str(report['healthy_topology']).lower()}"
    )
    warnings = report["warnings"]
    if not warnings:
        print("warnings=none")
    else:
        print("WARNINGS:")
        for warning in warnings:
            pids = warning.get("pids")
            suffix = f" pids={','.join(str(pid) for pid in pids)}" if pids else ""
            print(
                f"  - {warning['kind']}: "
                f"{warning.get('service') or warning.get('message') or ''}{suffix}"
            )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    status = commands.add_parser("status")
    status.add_argument("--json", action="store_true")
    commands.add_parser("doctor")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    report = runtime_status()
    if args.command == "status" and args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    _print_human(report)
    if args.command == "doctor":
        return 0 if report["healthy_topology"] else 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "KNOWN_MODULES",
    "RuntimeProcess",
    "SCHEMA_VERSION",
    "build_status",
    "discover_processes",
    "runtime_status",
]
