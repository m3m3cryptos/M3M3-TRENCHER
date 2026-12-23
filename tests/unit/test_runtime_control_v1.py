"""Regression tests for portable Runtime Control V1."""
from __future__ import annotations

from types import SimpleNamespace

from m3m3.runtime.control import RuntimeProcess, build_status, discover_processes


def proc(pid, parent, service, module, created="2026-09-20T17:00:00Z"):
    return RuntimeProcess(
        pid=pid,
        parent_pid=parent,
        service=service,
        module=module,
        created_at_utc=created,
        command=("python", "-m", module, "run"),
        status="running",
        username="tester",
    )


def healthy_processes():
    supervisor = proc(
        100,
        1,
        "gmgn-shadow-supervisor",
        "m3m3.campaign.shadow_v1",
    )
    return (
        supervisor,
        proc(
            101,
            100,
            "gmgn-trenches",
            "m3m3.ingestion.gmgn.shadow_runner_v1",
        ),
        proc(
            102,
            100,
            "gmgn-enrichment",
            "m3m3.ingestion.gmgn.shadow_enrichment_v1",
        ),
        proc(
            103,
            100,
            "gmgn-fusion",
            "m3m3.fusion.materializer_v1",
        ),
        proc(
            200,
            1,
            "wallet-intelligence",
            "m3m3.campaign.wallet_intelligence_v1",
        ),
        proc(
            300,
            1,
            "gecko-shadow",
            "m3m3.ingestion.gecko.shadow_v1",
        ),
    )


def test_healthy_topology_requires_one_top_level_service_and_owned_workers():
    report = build_status(healthy_processes())

    assert report["process_count"] == 6
    assert report["healthy_topology"] is True
    assert report["warnings"] == []
    assert report["top_level"]["gecko-shadow"]["state"] == "RUNNING"
    assert report["gmgn_workers"]["gmgn-trenches"]["owned_pids"] == [101]


def test_master_supervisor_owned_top_level_topology_is_healthy():
    master = proc(
        50,
        1,
        "runtime-supervisor",
        "m3m3.runtime.supervisor",
    )
    rows = (
        master,
        proc(
            100,
            50,
            "gmgn-shadow-supervisor",
            "m3m3.campaign.shadow_v1",
        ),
        proc(
            101,
            100,
            "gmgn-trenches",
            "m3m3.ingestion.gmgn.shadow_runner_v1",
        ),
        proc(
            102,
            100,
            "gmgn-enrichment",
            "m3m3.ingestion.gmgn.shadow_enrichment_v1",
        ),
        proc(
            103,
            100,
            "gmgn-fusion",
            "m3m3.fusion.materializer_v1",
        ),
        proc(
            200,
            50,
            "wallet-intelligence",
            "m3m3.campaign.wallet_intelligence_v1",
        ),
        proc(
            300,
            50,
            "gecko-shadow",
            "m3m3.ingestion.gecko.shadow_v1",
        ),
    )

    report = build_status(rows)

    assert report["process_count"] == 7
    assert report["runtime_supervisor"]["state"] == "RUNNING"
    assert report["runtime_supervisor"]["pids"] == [50]
    assert report["healthy_topology"] is True
    assert report["warnings"] == []


def test_master_supervisor_flags_unmanaged_top_level_service():
    rows = (
        proc(
            50,
            1,
            "runtime-supervisor",
            "m3m3.runtime.supervisor",
        ),
        *healthy_processes(),
    )

    report = build_status(rows)

    assert report["healthy_topology"] is False
    warning = next(
        item for item in report["warnings"]
        if item["kind"] == "UNMANAGED_TOP_LEVEL_SERVICE"
    )
    assert set(warning["pids"]) == {100, 200, 300}


def test_duplicate_gecko_is_flagged_without_mutating_processes():
    rows = healthy_processes() + (
        proc(
            301,
            1,
            "gecko-shadow",
            "m3m3.ingestion.gecko.shadow_v1",
            "2026-09-20T17:10:00Z",
        ),
    )

    report = build_status(rows)

    assert report["healthy_topology"] is False
    assert report["top_level"]["gecko-shadow"] == {
        "state": "DUPLICATE",
        "count": 2,
        "pids": [300, 301],
        "created_at_utc": [
            "2026-09-20T17:00:00Z",
            "2026-09-20T17:10:00Z",
        ],
    }
    warning = next(
        item for item in report["warnings"]
        if item["kind"] == "DUPLICATE_TOP_LEVEL_SERVICE"
    )
    assert warning["service"] == "gecko-shadow"
    assert warning["pids"] == [300, 301]


def test_orphan_gmgn_worker_is_flagged():
    rows = list(healthy_processes())
    rows[1] = proc(
        101,
        999,
        "gmgn-trenches",
        "m3m3.ingestion.gmgn.shadow_runner_v1",
    )

    report = build_status(rows)

    assert report["healthy_topology"] is False
    worker = report["gmgn_workers"]["gmgn-trenches"]
    assert worker["owned_count"] == 0
    assert worker["orphan_pids"] == [101]
    assert any(
        item["kind"] == "ORPHAN_SUPERVISOR_WORKER"
        for item in report["warnings"]
    )


def test_missing_wallet_intelligence_is_not_healthy():
    rows = tuple(
        item for item in healthy_processes()
        if item.service != "wallet-intelligence"
    )

    report = build_status(rows)

    assert report["top_level"]["wallet-intelligence"]["state"] == "STOPPED"
    assert report["healthy_topology"] is False
    assert any(
        item["kind"] == "MISSING_TOP_LEVEL_SERVICE"
        and item["service"] == "wallet-intelligence"
        for item in report["warnings"]
    )


class FakeProcess:
    def __init__(self, info):
        self.info = info


def test_discovery_recognizes_only_known_python_modules():
    fake = (
        FakeProcess({
            "pid": 11,
            "ppid": 1,
            "cmdline": [
                "python",
                "-m",
                "m3m3.ingestion.gecko.shadow_v1",
                "run",
            ],
            "create_time": 0,
            "status": "running",
            "username": "tester",
        }),
        FakeProcess({
            "pid": 12,
            "ppid": 1,
            "cmdline": ["python", "-m", "http.server"],
            "create_time": 0,
            "status": "running",
            "username": "tester",
        }),
    )

    rows = discover_processes(process_iter=fake)

    assert len(rows) == 1
    assert rows[0].pid == 11
    assert rows[0].service == "gecko-shadow"


def test_discovery_ignores_supervisor_status_command():
    fake = (
        FakeProcess({
            "pid": 21,
            "ppid": 1,
            "cmdline": [
                "python",
                "-m",
                "m3m3.runtime.supervisor",
                "run",
            ],
            "create_time": 0,
            "status": "running",
            "username": "tester",
        }),
        FakeProcess({
            "pid": 22,
            "ppid": 1,
            "cmdline": [
                "python",
                "-m",
                "m3m3.runtime.supervisor",
                "status",
                "--json",
            ],
            "create_time": 0,
            "status": "running",
            "username": "tester",
        }),
    )

    rows = discover_processes(process_iter=fake)

    assert [row.pid for row in rows] == [21]
    assert rows[0].service == "runtime-supervisor"


def test_discovery_ignores_other_short_lived_service_subcommands():
    fake = (
        FakeProcess({
            "pid": 31,
            "ppid": 1,
            "cmdline": [
                "python",
                "-m",
                "m3m3.campaign.wallet_intelligence_v1",
                "status",
            ],
            "create_time": 0,
            "status": "running",
            "username": "tester",
        }),
        FakeProcess({
            "pid": 32,
            "ppid": 1,
            "cmdline": [
                "python",
                "-m",
                "m3m3.ingestion.gecko.shadow_v1",
                "run",
            ],
            "create_time": 0,
            "status": "running",
            "username": "tester",
        }),
    )

    rows = discover_processes(process_iter=fake)

    assert [row.pid for row in rows] == [32]
    assert rows[0].service == "gecko-shadow"


def test_runtime_report_contains_commands_for_diagnostics():
    report = build_status(healthy_processes())

    gecko = next(
        item for item in report["processes"]
        if item["service"] == "gecko-shadow"
    )
    assert gecko["command"] == [
        "python",
        "-m",
        "m3m3.ingestion.gecko.shadow_v1",
        "run",
    ]
