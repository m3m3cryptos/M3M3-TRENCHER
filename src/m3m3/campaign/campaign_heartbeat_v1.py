"""Heartbeat and restart/gap record helpers for the prospective campaign manager.

Observation only.  A hard kill leaves the lifecycle ``RUNNING`` and ``resume``
simply starts a new manager; without these files nothing records that, or for
how long, the campaign was not running.

``reports/heartbeat.json``
    Rewritten atomically after every completed manager cycle and during a
    clock-floor wait. Holds the writer's identity and the last cycle's
    cursors. A waiting heartbeat includes ``clock_wait_utc``.
``reports/restarts.jsonl``
    One line appended when a manager opens its pipeline and finds a heartbeat
    that another process wrote.  Byte capped with one rotated sibling, like
    ``cycle-profile.jsonl``.

Neither file is part of the campaign contract, of any digest or of the close
criteria.  Every function here is exception safe: a failure returns ``None``/
``False``/an empty summary and never raises into the manager.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

from m3m3.campaign.cycle_profile_v1 import BoundedJsonlFileV1
from m3m3.decision.signal_contract_v1 import parse_utc

HEARTBEAT_SCHEMA_V1 = "m3m3-campaign-heartbeat/v1"
RESTART_SCHEMA_V1 = "m3m3-campaign-restart/v1"
HEARTBEAT_FILENAME = "heartbeat.json"
REFERENCE_FAILURE_MARKER = "logs/reference-worker.failed"
REFERENCE_WORKER_FAILED = "REFERENCE_WORKER_FAILED"
ORIGINALS_REJECTION_MARKER = "logs/market-originals.rejected"
ORIGINALS_REJECTED = "MARKET_ORIGINALS_SYSTEMATIC_REJECTION"
RESTARTS_FILENAME = "restarts.jsonl"
RESTARTS_MAX_BYTES = 8 * 1024 * 1024
CREATE_TIME_TOLERANCE_SECONDS = 1.0


def read_heartbeat_v1(path: Path) -> dict[str, Any] | None:
    """The heartbeat at ``path`` when it is a valid JSON object, else ``None``."""
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(value, dict) or value.get("schema_version") != HEARTBEAT_SCHEMA_V1:
        return None
    return value


def written_by_another_process_v1(
    heartbeat: Mapping[str, Any], *, pid: int, create_time: float | None,
) -> bool:
    """True unless ``heartbeat`` was written by this very process."""
    if heartbeat.get("pid") != pid:
        return True
    previous = heartbeat.get("process_create_time")
    if create_time is None or not isinstance(previous, (int, float)) or isinstance(previous, bool):
        return False  # same pid and no way to tell the processes apart
    return abs(float(previous) - float(create_time)) > CREATE_TIME_TOLERANCE_SECONDS


def gap_seconds_v1(last_cycle_completed_utc: Any, restarted_at_utc: str) -> float | None:
    try:
        return round(
            (parse_utc(restarted_at_utc) - parse_utc(str(last_cycle_completed_utc))).total_seconds(), 3,
        )
    except Exception:  # noqa: BLE001
        return None


def append_restart_record_v1(
    path: Path, record: Mapping[str, Any], *, max_bytes: int = RESTARTS_MAX_BYTES,
) -> bool:
    try:
        line = json.dumps(dict(record), sort_keys=True, separators=(",", ":"), allow_nan=False)
        return BoundedJsonlFileV1(Path(path), max_bytes=max_bytes).append_line(line)
    except Exception:  # noqa: BLE001
        return False


def restart_summary_v1(reports_root: Path) -> dict[str, Any]:
    """``count`` and the last record's gap/time over the current and rotated file."""
    result: dict[str, Any] = {
        "count": 0, "last_gap_seconds": None, "last_restarted_at_utc": None,
    }
    try:
        base = Path(reports_root) / RESTARTS_FILENAME
        last: str | None = None
        for candidate in (base.with_name(base.name + ".1"), base):
            try:
                with candidate.open("r", encoding="utf-8") as stream:
                    for line in stream:
                        if line.strip():
                            result["count"] += 1
                            last = line
            except OSError:
                continue
        if last is not None:
            record = json.loads(last)
            result["last_gap_seconds"] = record.get("gap_seconds")
            result["last_restarted_at_utc"] = record.get("restarted_at_utc")
    except Exception:  # noqa: BLE001
        pass
    return result


__all__ = [
    "HEARTBEAT_FILENAME", "HEARTBEAT_SCHEMA_V1", "RESTARTS_FILENAME", "RESTARTS_MAX_BYTES",
    "RESTART_SCHEMA_V1", "append_restart_record_v1", "gap_seconds_v1", "read_heartbeat_v1",
    "ORIGINALS_REJECTION_MARKER", "ORIGINALS_REJECTED",
    "restart_summary_v1", "written_by_another_process_v1", "REFERENCE_FAILURE_MARKER", "REFERENCE_WORKER_FAILED",
]
