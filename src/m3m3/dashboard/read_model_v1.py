"""Deterministic, fail-soft read model for the V1 command dashboard.

This module owns presentation mapping only. It opens existing SQLite stores in
read-only/query-only mode and never re-implements decision, risk, outcome, or
readiness policy.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any, Iterable, Mapping
from urllib.parse import urlsplit

import psutil

from m3m3.campaign import discard_sample_v1 as discard_sample
from m3m3.campaign import liquidity_diagnostics_v1 as diagnostics
from m3m3.campaign.admission_market_v1 import BASES, CURVE_VENUES, SEMANTICS
from m3m3.campaign.campaign_heartbeat_v1 import ORIGINALS_REJECTION_MARKER, REFERENCE_FAILURE_MARKER
from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME
from m3m3.decision.evidence_provenance_contract_v1 import (
    EVIDENCE_PROVENANCE_KEY, EVIDENCE_PROVENANCE_VERSION_V1, evidence_provenance_version_v1,
)
from m3m3.providers.singleflight import SingleFlight
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.evidence_provenance_comparison_v1 import evidence_journal_path_v1
from m3m3.storage.feature_evidence_v1 import LATEST_PROVIDER_HEALTH_SQL, unresolved_pending_count_v1


SCHEMA = "m3m3-dashboard-read-model/v1"
RUN_INDEX_SCHEMA = "m3m3-dashboard-run-index/v1"
RUN_CLASSIFICATION_POLICY = {
    "version": "m3m3-dashboard-run-classification-policy/v2",
    "live_activity_max_age_seconds": 300,
    # v2: activity evidence comes from JSON timestamps and DB/-wal file mtimes
    # (no SQLite is opened); a future-dated or unreadable timestamp counts as
    # activity now; recent DB activity with terminal metadata is UNKNOWN.
    "future_or_unreadable_activity": "CLAMPED_TO_NOW",
    "recent_db_activity_with_terminal_metadata": "UNKNOWN",
    "active_registry_states": ["RUNNING", "STOPPING"],
    "active_lifecycle_states": ["RUNNING", "DRAINING", "STOPPING", "STARTED"],
    "closed_finalization_barriers": ["VERIFIED"],
    "closed_registry_states": ["COMPLETE"],
    "closed_lifecycle_states": ["STOPPED"],
    "selection_priority": ["LIVE", "CLOSED", "HISTORICAL", "UNKNOWN"],
    "tie_break": ["last_activity_at_desc", "created_at_desc", "run_id_desc"],
}
RUN_CLASSIFICATION_POLICY_DIGEST = hashlib.sha256(json.dumps(
    RUN_CLASSIFICATION_POLICY, sort_keys=True, separators=(",", ":"),
).encode("utf-8")).hexdigest()
CALIBRATION_CAMPAIGN_ROOT = "data/shadow/calibration_campaign/v1"
CALIBRATION_CHAIN_SUFFIXES = ("-solana", "-robinhood")
_TOKEN_FEED_FLIGHTS = SingleFlight()
_TOKEN_FEED_CACHE: dict[tuple[Any, ...], tuple[Any, dict[str, Any]]] = {}
_TOKEN_FEED_CACHE_LOCK = threading.Lock()
TOKEN_SORT_FIELDS = {
    "liquidity": "liquidity_usd", "market_cap": "market_cap_usd", "fdv": "fdv_usd",
    "volume_1h": "volume_1h_usd", "volume_24h": "volume_24h_usd", "holders": "holder_count",
    "age": "pool_age_seconds", "score": "aggregate_score", "confidence": "confidence",
}
_TOKEN_FEED_BATCH_SIZE = 200
_LIVE_METRICS_CACHE: dict[tuple[Any, ...], tuple[Any, float, Any]] = {}
_LIVE_METRICS_LOCK = threading.Lock()
_LIVE_METRICS_FLIGHTS = SingleFlight()
LIVE_METRICS_MAX_AGE_SECONDS = 15.0


def _is_calibration_chain_subrun_v1(run_id: str, campaign_ids: frozenset[str]) -> bool:
    """True for ``<campaign>-<chain>`` when ``<campaign>`` is a calibration campaign.

    The prospective calibration campaign keeps per-chain sub-run folders beside
    its own runtime state (``chain_run_id``).  Those are not runs of their own.
    A run id with a chain suffix whose base is not a campaign folder is left
    alone, so older standalone layouts keep their behaviour.  A campaign folder
    that itself carries the suffix is never treated as a sub-run.
    """
    if run_id in campaign_ids:
        return False
    for suffix in CALIBRATION_CHAIN_SUFFIXES:
        if run_id.endswith(suffix) and len(run_id) > len(suffix):
            return run_id[: -len(suffix)] in campaign_ids
    return False


RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
RUN_INDEX_CACHE_TTL_SECONDS = 5.0
# Run discovery reads only small JSON files and file stat (no SQLite). If an
# index build is nevertheless slow (very many runs, slow disk), an expired index
# is served stale while one background thread rebuilds it.
RUN_INDEX_SLOW_BUILD_SECONDS = 0.5
RUN_ROOTS = (
    ("calibration_campaign", "data/shadow/calibration_campaign/v1"),
    ("orchestration", "data/shadow/v6_8_3b"),
    ("decision_runtime", "data/shadow/decision_runtime/v6_8_1"),
    ("outcomes", "data/shadow/outcome_observation/v6_8_2"),
    ("readiness_v2", "data/shadow/calibration_readiness/v6_8_12"),
    ("readiness_campaign", "data/shadow/calibration_readiness/v6_8_13"),
    ("readiness", "data/shadow/calibration_readiness/v6_8_4"),
    ("feature_evidence_v6_8_9", "data/shadow/feature_evidence/v6_8_9"),
    ("feature_evidence_v6_8_13", "data/shadow/feature_evidence/v6_8_13"),
    ("feature_evidence_v6_8_8", "data/shadow/feature_evidence/v6_8_8"),
    ("feature_evidence_v6_8_7", "data/shadow/feature_evidence/v6_8_7"),
)
FEATURE_COMPONENTS = (
    "wallet", "holder", "developer", "lineage", "migration", "activity", "security",
)
HORIZONS = (300, 600, 1800, 3600)
REQUIRED_ENDPOINT_KEYS = {
    "runs": {"schema_version", "run_id", "selected_run_id", "classification_policy", "classification_policy_digest", "runs"},
    "status": {"schema_version", "run_id", "system_status", "execution_enabled", "shadow_only", "counts", "components"},
    "tokens": {"schema_version", "run_id", "status", "count", "tokens"},
    "decisions": {"schema_version", "run_id", "decision", "risk", "top_reason_codes"},
    "providers": {"schema_version", "run_id", "status", "providers"},
    "readiness": {"schema_version", "run_id", "status", "verdict", "blockers", "blocker_count"},
    "outcomes": {"schema_version", "run_id", "status", "horizons", "not_pnl"},
    "activity": {"schema_version", "run_id", "status", "count", "filters", "events"},
    "analytics": {"schema_version", "run_id", "status", "rates", "distributions", "coverage", "providers", "series"},
    "engines": {"schema_version", "run_id", "status", "engines", "dependencies", "migration_evidence"},
    "coverage_timeline": {"schema_version", "run_id", "status", "bucket_seconds", "components", "buckets"},
    "admissions": {"schema_version", "run_id", "status", "admissions", "chains", "has_more"},
    "candidate_register": {"schema_version", "run_id", "status", "data_status", "dropped_writes", "chains", "hours"},
    "outcome_reference": {"schema_version", "run_id", "status", "as_of_utc", "chains", "horizons"},
    "cycle_profile": {"schema_version", "run_id", "status", "cycle", "checkpoint"},
}
COVERAGE_BUCKET_SECONDS = (60, 300, 900, 1800, 3600, 7200, 21600)
COVERAGE_MAX_BUCKETS = 48
ACTIVITY_FILTERS = (
    "ALL", "DISCOVERY", "EVIDENCE", "PROVIDER", "DECISION", "RISK",
    "OUTCOME", "SYSTEM", "ERROR",
)
ENGINE_DEPENDENCIES = (
    ("scanner", ()),
    ("market_intake", ("scanner",)),
    ("evidence_acquisition", ("market_intake",)),
    ("gecko", ("market_intake",)),
    ("rpc", ("evidence_acquisition",)),
    ("gmgn", ("evidence_acquisition",)),
    ("wallet_intelligence", ("evidence_acquisition",)),
    ("dev_reputation", ("evidence_acquisition",)),
    ("lineage", ("evidence_acquisition",)),
    ("cme", ("evidence_acquisition",)),
    ("signal_fusion", ("market_intake", "evidence_acquisition")),
    ("decision_gate", ("signal_fusion",)),
    ("risk_gate", ("decision_gate",)),
    ("outcome_observer", ("risk_gate",)),
    ("calibration_readiness", ("outcome_observer",)),
)


class InvalidRunIdError(ValueError):
    """The external run identifier is not a safe logical identifier."""


class UnknownRunIdError(LookupError):
    """The safe run identifier does not exist in the discovered index."""


def validate_run_id_v1(run_id: str) -> str:
    value = str(run_id)
    if (
        not RUN_ID_PATTERN.fullmatch(value)
        or "/" in value
        or "\\" in value
        or Path(value).is_absolute()
    ):
        raise InvalidRunIdError("invalid run_id")
    return value


def validate_dashboard_payload_v1(endpoint: str, payload: Mapping[str, Any]) -> None:
    """Validate the stable API envelope without inventing domain semantics."""
    required = REQUIRED_ENDPOINT_KEYS.get(endpoint)
    if required is None:
        raise ValueError(f"unknown dashboard endpoint:{endpoint}")
    missing = sorted(required - set(payload))
    if missing:
        raise ValueError(f"dashboard payload fields missing:{','.join(missing)}")
    if payload.get("schema_version") != SCHEMA:
        raise ValueError("unsupported dashboard read-model schema")
    if payload.get("run_id") in (None, ""):
        raise ValueError("dashboard run_id is required")
    availability = payload.get("counts_availability")
    if availability is not None:
        # null count <=> UNAVAILABLE; a number <=> AVAILABLE (0 is a counted zero).
        counts = payload.get("counts")
        if not isinstance(availability, Mapping) or not isinstance(counts, Mapping):
            raise ValueError("dashboard counts_availability must accompany counts")
        for name, state in availability.items():
            if state not in {"AVAILABLE", "UNAVAILABLE"}:
                raise ValueError(f"dashboard counts_availability invalid:{name}")
            if (counts.get(name) is None) != (state == "UNAVAILABLE"):
                raise ValueError(f"dashboard counts_availability inconsistent:{name}")


def component_panels_v1(signal_components: Mapping[str, Any]) -> dict[str, Any]:
    """Project the durable component contract without recomputing semantics."""
    return {
        name: {
            "score": signal_components.get(name, {}).get("score"),
            "status": signal_components.get(name, {}).get(
                "status", signal_components.get(name, {}).get(
                    "coverage_status", "MISSING")),
            "coverage": signal_components.get(name, {}).get(
                "coverage", signal_components.get(name, {}).get("coverage_ratio")),
            "freshness": signal_components.get(name, {}).get(
                "freshness", signal_components.get(name, {}).get(
                    "freshness_state", "MISSING")),
            "why": signal_components.get(name, {}).get("reason_codes", []),
            "provider": signal_components.get(name, {}).get(
                "source", signal_components.get(name, {}).get("source_references", [])),
        }
        for name in FEATURE_COMPONENTS
    }


def abbreviate_address(chain: str, address: str) -> str:
    if not address:
        return "N/A"
    if chain.lower() in {"ethereum", "evm", "base", "arbitrum", "bsc", "polygon", "robinhood"}:
        body = address[2:] if address.lower().startswith("0x") else address
        return f"0x{body[:6]}…{body[-4:]}" if len(body) > 10 else address
    return f"{address[:4]}…{address[-4:]}" if len(address) > 8 else address


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else None
    except (OSError, ValueError, json.JSONDecodeError):
        return None


def _unsupported_evidence_contract(repository_root: Path, run_id: str) -> bool:
    root = repository_root / CALIBRATION_CAMPAIGN_ROOT
    campaign = root / run_id
    if not campaign.is_dir():
        for suffix in CALIBRATION_CHAIN_SUFFIXES:
            if run_id.endswith(suffix):
                campaign = root / run_id[:-len(suffix)]
                break
    try:
        contract = json.loads((campaign / "contract.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except (OSError, ValueError):
        return True
    if not isinstance(contract, dict):
        return True
    try:
        evidence_provenance_version_v1(contract)
    except ValueError:
        return True
    return False


def _is_provenance_v1(campaign: Path) -> bool:
    return (_read_json(campaign / "contract.json") or {}).get(
        EVIDENCE_PROVENANCE_KEY,
    ) == EVIDENCE_PROVENANCE_VERSION_V1


def _nested(value: Mapping[str, Any] | None, *keys: str, default: Any = None) -> Any:
    current: Any = value
    for key in keys:
        if not isinstance(current, Mapping) or key not in current:
            return default
        current = current[key]
    return current


def _status(value: Any, fallback: str = "UNAVAILABLE") -> str:
    return str(value) if value not in (None, "") else fallback


def _mapping(value: Any) -> Mapping[str, Any]:
    """``value`` if it is a mapping, else ``{}`` (null / wrong-typed JSON = absent)."""
    return value if isinstance(value, Mapping) else {}


def _last_mapping(value: Any) -> Mapping[str, Any]:
    """Last element of a non-empty list when it is a mapping, else ``{}``."""
    if isinstance(value, list) and value and isinstance(value[-1], Mapping):
        return value[-1]
    return {}


def _real_number(value: Any) -> int | float | None:
    """A real (non-bool, finite) number, else ``None``; never coerces null to 0."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if math.isfinite(value) else None


def token_feed_sort_key(token: Mapping[str, Any], sort: str, direction: str) -> tuple[bool, float | None]:
    field = TOKEN_SORT_FIELDS[sort]
    market = _mapping(token.get("market"))
    if sort in {"score", "confidence"}:
        value = _real_number(token.get(field))
    elif sort == "holders":
        value = _real_number(_mapping(token.get("insights")).get(field))
        if value is None:
            value = _real_number(market.get(field))
    else:
        value = _real_number(market.get(field))
        if sort == "age":
            if value is None:
                created, evaluated = _parse_utc(token.get("pool_created_at")), _parse_utc(token.get("timestamp"))
                if created is not None and evaluated is not None:
                    value = (evaluated - created).total_seconds()
            if value is not None and value < 0:
                value = None
    return (True, None) if value is None else (False, value if direction == "asc" else -value)


def token_feed_matches(token: Mapping[str, Any], search: str) -> bool:
    return search in " ".join(str(token[key]) for key in ("name", "symbol", "address", "token", "chain")
                              if token.get(key)).casefold()


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if not isinstance(value, str):
        return {}
    try:
        decoded = json.loads(value)
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return dict(decoded) if isinstance(decoded, Mapping) else {}


def _admission_market(facts: Mapping[str, Any]) -> dict[str, Any]:
    fdv = _mapping(facts.get("fdv_usd"))
    cap = _mapping(facts.get("market_cap_usd"))
    age = _mapping(facts.get("pool_age_seconds"))
    liquidity = _mapping(facts.get("liquidity_usd"))
    return {
        "fdv_usd": _real_number(fdv.get("value")), "fdv_basis": fdv.get("basis"),
        "market_cap_usd": _real_number(cap.get("value")), "market_cap_basis": cap.get("basis"),
        "pool_age_seconds": _real_number(age.get("value")),
        "main_pool_liquidity_usd": _real_number(liquidity.get("value")),
        "liquidity_basis": liquidity.get("basis"),
        "pool_address": liquidity.get("pool_address"),
        "pool_created_at": liquidity.get("pool_created_at"),
        "source_observed_at": liquidity.get("source_observed_at"),
    }


ADMISSION_MARKET_STATES = ("launch_curve", "dex", "unknown")
_CURVE_VENUES_SQL = ", ".join(repr(venue) for venue in sorted(CURVE_VENUES))


def _admission_state_sql(state: str, venue_class: str, venue: str) -> str:
    return f"""CASE
        WHEN {state} IN ('launch_curve','dex','unknown') THEN {state}
        WHEN {venue_class}='launch_curve' OR {venue} IN ({_CURVE_VENUES_SQL}) THEN 'launch_curve'
        WHEN {venue_class} IN ('dex','other_pool') OR NULLIF({venue},'') IS NOT NULL THEN 'dex'
        ELSE 'unknown' END"""


_ADMISSION_STATE_SQL = _admission_state_sql(
    "json_extract(payload_json,'$.verdict.market_state')",
    "json_extract(payload_json,'$.verdict.venue_class')",
    """COALESCE(json_extract(payload_json,'$.verdict.venue'),
                json_extract(payload_json,'$.verdict.market_facts.liquidity_usd.venue'))""",
)


def _stable_digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")).hexdigest()


def _event_v1(
    run_id: str, timestamp: Any, event_type: str, category: str, component: str,
    *, token: str | None = None, reason_codes: Iterable[Any] = (),
    source: str | None = None, status: str | None = None,
    detail: Mapping[str, Any] | None = None, identity: str | None = None,
) -> dict[str, Any] | None:
    parsed = _parse_utc(timestamp)
    if parsed is None:
        return None
    timestamp_utc = _canonical_utc(parsed)
    seed = {
        "run_id": run_id, "timestamp": timestamp_utc, "type": event_type,
        "component": component, "token": token, "identity": identity,
    }
    return {
        "event_id": _stable_digest(seed), "run_id": run_id,
        "timestamp": timestamp_utc, "type": event_type, "category": category,
        "component": component, "token": token, "status": status,
        "reason_codes": sorted({str(code) for code in reason_codes if code}),
        "source": source or "durable_artifact", "detail": dict(detail or {}),
    }


def _parse_utc(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _canonical_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z",
    )


def _json_timestamps(
    value: Any, *, keys: frozenset[str],
) -> list[datetime]:
    result: list[datetime] = []
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key in keys:
                parsed = _parse_utc(item)
                if parsed is not None:
                    result.append(parsed)
            result.extend(_json_timestamps(item, keys=keys))
    elif isinstance(value, list):
        for item in value:
            result.extend(_json_timestamps(item, keys=keys))
    return result


def _connect_read_only(
    path: Path, *, immutable: bool = False,
) -> sqlite3.Connection | None:
    if not path.is_file():
        return None
    try:
        query = "mode=ro&immutable=1" if immutable else "mode=ro"
        connection = sqlite3.connect(
            path.resolve().as_uri() + "?" + query, uri=True, timeout=0,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        return connection
    except sqlite3.Error:
        return None


def _file_signature(path: Path, *, immutable: bool = False) -> tuple[Any, ...]:
    """Cache signature of a database that the dashboard itself cannot change.

    An immutable read ignores the WAL entirely, so only the main file counts.
    Otherwise a 0-byte ``-wal`` carries no committed data and is ignored: SQLite
    (notably on Windows) can create or touch one merely because a reader opened
    the database, which must not invalidate the cache. A non-empty WAL is real
    writer activity and stays part of the signature.
    """
    signature: list[Any] = []
    candidates = [path] if immutable else [path, path.with_name(path.name + "-wal")]
    for index, candidate in enumerate(candidates):
        try:
            stat = candidate.stat()
            if index == 1 and stat.st_size == 0:
                signature.append(None)
            else:
                signature.append((stat.st_size, stat.st_mtime_ns))
        except OSError:
            signature.append(None)
    return tuple(signature)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


# Campaign lifecycle states after which no writer exists any more. The run is
# never resumed for scientific validation (see assert_resumable_v1), so its
# SQLite files are read with immutable=1: SQLite then opens no -wal/-shm and
# cannot create, touch or recover anything. Trade-off: committed frames still
# sitting in a dead run's -wal are not visible, so counts/timestamps of a
# FAILED run reflect the last checkpoint. Acceptable for a dead run; the
# alternative (mode=ro) mutates files in the run directory.
TERMINAL_CAMPAIGN_STATES = frozenset({"CLOSED", "FAILED"})
ACTIVE_CAMPAIGN_STATES = frozenset({"STARTING", "RUNNING", "DEGRADED", "STOPPING"})
NON_RESUMABLE_CLASSIFICATIONS = frozenset({"INVALID", "ABORTED"})


def _provenance_lifecycle_state(campaign: Path, state: str) -> str:
    if state == "STOPPING":
        return state
    path = campaign / "classification.json"
    classification = _read_json(path)
    if classification is None and path.is_file():
        return ""
    verdict = str((classification or {}).get("classification", "")).upper()
    return verdict if verdict in NON_RESUMABLE_CLASSIFICATIONS else state


# A FAILED campaign is not proof that every process of the run is gone: the
# manager swallows MARKET_SUPERVISOR_STOP_TIMEOUT and still writes FAILED, so
# the market supervisor (and workers) may keep writing shadow.sqlite3. An
# immutable reader against a live WAL writer can see a torn file ("database
# disk image is malformed"), and mode=ro would touch -shm/-wal, so while any
# process of the run may be alive no SQLite is opened at all.
PID_REUSE_TOLERANCE_SECONDS = 30.0
RUN_LIVENESS_CACHE_SECONDS = 10.0
_RUN_LIVENESS_CACHE: dict[str, tuple[float, bool]] = {}
_RUN_LIVENESS_LOCK = threading.Lock()


def _pid_may_be_alive(
    pid: Any, *, create_time: Any = None, started_at: Any = None,
) -> bool:
    """True if ``pid`` is, or may be, the recorded process (fail closed).

    PID reuse is excluded with the recorded create_time when there is one,
    otherwise with the recorded start time: the genuine process was created
    before it recorded that it started, a reused PID belongs to a process
    created later.
    """
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        process = psutil.Process(pid)
        if not process.is_running() or process.status() == psutil.STATUS_ZOMBIE:
            return False
        observed = process.create_time()
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except psutil.Error:
        return True  # AccessDenied etc.: cannot tell
    if isinstance(create_time, (int, float)) and not isinstance(create_time, bool):
        return abs(observed - float(create_time)) <= 1.0
    started = _parse_utc(started_at)
    if started is not None:
        return observed <= started.timestamp() + PID_REUSE_TOLERANCE_SECONDS
    return True


def _run_process_evidence(paths: "DashboardPathsV1") -> list[tuple[Any, Any, Any]] | None:
    """(pid, create_time, started_at) candidates from the run's pid artifacts.

    None means an artifact exists but is unreadable, i.e. liveness is unknown.
    Missing artifacts are no evidence of a process.
    """
    entries: list[tuple[Any, Any, Any]] = []
    root = paths.repository_root
    run_ids = {paths.run_id, paths.campaign.name}

    def load(path: Path) -> dict[str, Any] | None | bool:
        if not path.is_file():
            return False
        return _read_json(path)

    manager = load(paths.campaign / "process/manager.json")
    if manager is None:
        return None
    if manager:
        entries.append((
            manager.get("pid"), manager.get("process_create_time"),
            manager.get("started_at_utc"),
        ))
    versioned = _is_provenance_v1(paths.campaign)
    if versioned:
        heartbeat = load(paths.campaign / "reports/heartbeat.json")
        owner = load(paths.campaign / "process/campaign-state.json.writer.lock")
        lifecycle = load(paths.campaign / "lifecycle.json")
        if None in (heartbeat, owner, lifecycle):
            return None
        for identity in (heartbeat, owner):
            if identity:
                entries.append((identity.get("pid"), identity.get("process_create_time"),
                                identity.get("last_cycle_completed_utc")))
        if lifecycle and not any(pid == lifecycle.get("manager_pid") for pid, _, _ in entries):
            entries.append((lifecycle.get("manager_pid"), None, lifecycle.get("updated_at_utc")))
        chains = (_read_json(paths.campaign / "contract.json") or {}).get("chains")
        if isinstance(chains, list) and "robinhood" in chains:
            run_ids.add(f"{paths.campaign.name}-robinhood")
        # Discovery workers leave a pending receipt until they shut down.
        try:
            for pending in (paths.campaign / REGISTER_FILENAME).with_suffix(".drops").glob("*.pending"):
                pid = int(pending.stem.split("-", 1)[0])
                recorded = datetime.fromtimestamp(pending.stat().st_mtime, timezone.utc)
                entries.append((pid, None, _canonical_utc(recorded)))
        except (OSError, ValueError, OverflowError):
            return None
    for run_id in sorted(run_ids):
        market = root / "data/shadow/v6_8_3b" / run_id
        supervisor = load(market / "shadow_supervisor.json")
        lock = load(market / "shadow_supervisor.lock")
        registry = load(market / "process/process-registry.json")
        pid_file = load(root / "data/shadow/decision_runtime/v6_8_1" / run_id / "process/pid.json")
        if None in (supervisor, lock, registry, pid_file):
            return None
        started = supervisor.get("started_at_utc") if supervisor else None
        if supervisor:
            entries.append((supervisor.get("supervisor_pid"),
                            supervisor.get("process_create_time") if versioned else None, started))
            workers = supervisor.get("workers")
            if isinstance(workers, Mapping):
                for worker in workers.values():
                    if isinstance(worker, Mapping):
                        entries.append((
                            worker.get("pid"), None,
                            worker.get("started_at_utc") or started,
                        ))
        if lock:
            entries.append((lock.get("pid"), None, started))
        if pid_file:
            entries.append((pid_file.get("pid"), None, pid_file.get("started_at_utc")))
        if versioned:
            capture = load(root / "data/shadow/prospective_evidence/v6_8_3a" / run_id / "process/pid.json")
            if capture is None:
                return None
            if capture:
                entries.append((capture.get("pid"), capture.get("process_create_time"), capture.get("started_at_utc")))
        components = registry.get("components") if registry else None
        if isinstance(components, Mapping):
            for sessions in components.values():
                for session in sessions if isinstance(sessions, list) else []:
                    if isinstance(session, Mapping):
                        for key in ("wrapper_pid", "worker_pid"):
                            entries.append((
                                session.get(key), None, session.get("start_utc"),
                            ))
    return entries


def _run_may_have_live_process(paths: "DashboardPathsV1", *, fresh: bool = False) -> bool:
    """Whether any process recorded for the run may still be alive.

    Reads only the run's existing pid artifacts and asks the OS; unknown means
    True. The answer is cached briefly for per-request reads; callers that are
    about to trust or store a result (SQLite access checks before caching)
    pass ``fresh=True`` to re-check the OS.
    """
    key = str(paths.campaign)
    now = time.monotonic()
    if not fresh:
        with _RUN_LIVENESS_LOCK:
            cached = _RUN_LIVENESS_CACHE.get(key)
        if cached is not None and now - cached[0] < RUN_LIVENESS_CACHE_SECONDS:
            return cached[1]
    entries = _run_process_evidence(paths)
    alive = entries is None or any(
        _pid_may_be_alive(pid, create_time=created, started_at=started)
        for pid, created, started in entries
    )
    with _RUN_LIVENESS_LOCK:
        _RUN_LIVENESS_CACHE[key] = (time.monotonic(), alive)
    return alive


def _campaign_sqlite_access(
    campaign_root: Path, state: str, *, run_paths: "DashboardPathsV1 | None" = None,
    fresh: bool = False,
) -> str:
    """Return how a run's SQLite may be read: "none", "immutable" or "ro".

    ``run_paths`` enables the dead-writer proof required before an immutable
    read of a FAILED (or INVALID/ABORTED-classified) run; without it only the
    lifecycle policy applies. CLOSED is unchanged.
    """
    state = state.upper()
    if state == "STOPPING":
        return "none"
    if state == "CLOSED":
        return "immutable"
    access = "ro"
    if state in TERMINAL_CAMPAIGN_STATES:
        access = "immutable"
    elif state not in ACTIVE_CAMPAIGN_STATES:
        # No lifecycle or an unknown one: an operator INVALID/ABORTED verdict
        # still marks the run as dead.
        classification = _read_json(campaign_root / "classification.json") or {}
        verdict = str(classification.get("classification", "")).upper()
        if verdict in NON_RESUMABLE_CLASSIFICATIONS:
            access = "immutable"
    if access == "immutable" and run_paths is not None:
        if _run_may_have_live_process(run_paths, fresh=fresh):
            return "none"
    return access


_ACTIVITY_NOW = datetime.max.replace(tzinfo=timezone.utc)


def _database_file_activity(path: Path) -> list[datetime]:
    """Cheap activity evidence of one SQLite file: stat mtimes, never the content.

    A non-empty -wal is included because a live writer touches it long before
    the main file. A file that exists but cannot be stat'ed, or whose mtime is
    out of range, yields ``_ACTIVITY_NOW`` (fail closed: treat as activity
    right now). Raw values are returned; :func:`_clamp_activity` is the single
    place that clamps them to the evaluation clock.
    """
    result: list[datetime] = []
    for candidate in (path, path.with_name(path.name + "-wal")):
        try:
            stat = candidate.stat()
            if candidate is not path and stat.st_size == 0:
                continue
            result.append(datetime.fromtimestamp(stat.st_mtime, timezone.utc))
        except (FileNotFoundError, NotADirectoryError):
            continue
        except (OSError, ValueError, OverflowError):
            result.append(_ACTIVITY_NOW)
    return result


def _clamp_activity(moments: Iterable[datetime], now: datetime) -> list[datetime]:
    """Future-dated (or unreadable) activity counts as "now", never later."""
    return [min(moment, now) for moment in moments]


# Heavy per-run metrics of TERMINAL runs (immutable access, no live process)
# are kept in memory only, keyed by the run, the metric and the size+mtime of
# every SQLite file read. Never written to disk, never used for a live run.
TERMINAL_METRICS_CACHE_MAX_ENTRIES = 64
_TERMINAL_METRICS_CACHE: "dict[tuple[Any, ...], Any]" = {}
_TERMINAL_METRICS_LOCK = threading.Lock()
# Reads that failed (connection refused, SQLite error) on this thread. A
# metric computed with any failure is never cached: 0/empty would be wrong.
_READ_FAILURES = threading.local()


def _note_read_failure() -> None:
    _READ_FAILURES.count = getattr(_READ_FAILURES, "count", 0) + 1


_CHAIN_ALIASES: dict[str, tuple[str, ...]] = {
    "solana": ("solana", "sol"), "sol": ("solana", "sol"),
}
# Logos are only shown from the providers the campaign already queries.
TOKEN_LOGO_HOSTS = frozenset({"gmgn.ai", "assets.geckoterminal.com", "coin-images.coingecko.com"})
_IDENTITY_TABLES = ("shadow_v1_raw_evidence", "gecko_shadow_v1_raw_evidence")
_IDENTITY_CACHE: dict[tuple[str, bool], dict[str, Any]] = {}
_IDENTITY_LOCK = threading.Lock()
_RECENT_IDENTITY_LOCK = threading.Lock()
_HANDLE = re.compile(r"^@?([A-Za-z0-9_]{1,64})$")


def chain_aliases_v1(chain: str) -> tuple[str, ...]:
    value = str(chain).lower()
    return _CHAIN_ALIASES.get(value, (value,))


def _identity_key(address: str) -> str:
    value = str(address).strip()
    return value.lower() if value.lower().startswith("0x") else value


def _lookup_keys(address: str) -> tuple[str, ...]:
    """Match canonical EVM storage and exact legacy spellings; preserve base58 case."""
    return tuple(dict.fromkeys((address, _identity_key(address))))


def _token_key(row: sqlite3.Row) -> tuple[str, str, str]:
    return row["chain"], row["network"], row["token_address"]


def _https_url(value: Any, hosts: frozenset[str] | None = None) -> str | None:
    if not isinstance(value, str) or len(value) > 2048:
        return None
    parts = urlsplit(value.strip())
    if parts.scheme != "https" or not parts.hostname:
        return None
    if hosts is not None and parts.hostname.lower() not in hosts:
        return None
    return value.strip()


def _text(value: Any, limit: int = 80) -> str | None:
    if not isinstance(value, str):
        return None
    value = " ".join(value.split())
    return value[:limit] or None


def _collect_token_identities(node: Any, found: dict[str, dict[str, str]]) -> None:
    if isinstance(node, list):
        for item in node:
            _collect_token_identities(item, found)
        return
    if not isinstance(node, dict):
        return
    address = node.get("address") or node.get("token_address")
    if isinstance(address, str) and 20 <= len(address) <= 64 and any(
        key in node for key in ("logo", "image_url", "symbol")
    ):
        link = node.get("link") if isinstance(node.get("link"), dict) else {}
        handle = node.get("twitter_username") or link.get("twitter_username") or node.get("twitter")
        handle_match = _HANDLE.match(handle) if isinstance(handle, str) else None
        values = {
            "name": _text(node.get("name")), "symbol": _text(node.get("symbol"), 32),
            "logo_url": _https_url(node.get("logo") or node.get("image_url"), TOKEN_LOGO_HOSTS),
            "website_url": _https_url(node.get("website") or link.get("website")),
            "telegram_url": _https_url(node.get("telegram") or link.get("telegram")),
            "twitter_username": handle_match.group(1) if handle_match else None,
        }
        record = found.setdefault(_identity_key(address), {})
        record.update({key: value for key, value in values.items() if value})
    for value in node.values():
        if isinstance(value, (dict, list)):
            _collect_token_identities(value, found)


def token_identity_index_v1(
    market_path: Path, query_all: Any, *, recent_only: bool = False,
) -> dict[str, dict[str, str]]:
    """Incrementally index token identity from append-only raw evidence rows."""
    key = (str(market_path), recent_only)
    with (_RECENT_IDENTITY_LOCK if recent_only else _IDENTITY_LOCK):
        cached = _IDENTITY_CACHE.setdefault(key, {"rowids": {}, "index": {}})
        for table in _IDENTITY_TABLES:
            after = cached["rowids"].get(table, 0)
            if recent_only:
                rows = reversed(query_all(
                    market_path,
                    f"""SELECT rowid,CASE WHEN length(canonical_raw_json)<=262144 THEN canonical_raw_json END
                        FROM {table} WHERE rowid>? ORDER BY rowid DESC LIMIT 32""",
                    (after,),
                ))
            else:
                rows = query_all(
                    market_path,
                    f"SELECT rowid,canonical_raw_json FROM {table} WHERE rowid>? ORDER BY rowid LIMIT 5000",
                    (after,),
                )
            for row in rows:
                try:
                    _collect_token_identities(json.loads(row[1]), cached["index"])
                except (TypeError, ValueError):
                    pass
                cached["rowids"][table] = int(row[0])
        return cached["index"]


CAMPAIGN_FRESHNESS_FACTOR = 3  # cycles; older than this is not "recent"
CAMPAIGN_CLOCK_SKEW_SECONDS = 5.0
CAMPAIGN_TAIL_READ_BYTES = 64 * 1024  # > the writer's 16 KiB line cap
CAMPAIGN_CREATE_TIME_TOLERANCE_SECONDS = 1.0
CAMPAIGN_COMPONENTS = (
    ("market", "market_producer"), ("intake", "intake"),
    ("runtime", "decision_runtime"), ("collector", "collector"),
)


def _read_last_jsonl_record_v1(
    path: Path, *, max_bytes: int = CAMPAIGN_TAIL_READ_BYTES, kind: str | None = None,
) -> dict[str, Any] | None:
    """Last complete JSON object of a JSONL file, read from its end and bounded.

    Returns ``None`` when the file is absent, empty, unreadable, or its last
    line is not a complete JSON object (for example a line still being written).
    """
    try:
        with path.open("rb") as handle:
            handle.seek(0, 2)
            size = handle.tell()
            if size == 0:
                return None
            start = max(0, size - max_bytes)
            handle.seek(start)
            data = handle.read(size - start)
    except OSError:
        return None
    if start > 0:
        newline = data.find(b"\n")
        if newline == -1:
            return None  # the tail window holds no complete line boundary
        data = data[newline + 1:]
    for line in reversed(data.splitlines()):
        try:
            value = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            value = None
        if isinstance(value, dict) and (kind is None or value.get("kind") == kind):
            return value
        if kind is None:
            break
    return None


def _pid_matches_v1(pid: Any, create_time: Any) -> bool:
    """True when ``pid`` is a live, non-zombie process started at ``create_time``.

    Read-only OS query (psutil), no SQLite.  Without a recorded create time the
    PID cannot be told apart from a reused PID, so it is not confirmed.
    """
    if not isinstance(pid, int) or isinstance(pid, bool) or not isinstance(create_time, (int, float)) or isinstance(create_time, bool):
        return False
    try:
        process = psutil.Process(pid)
        if process.status() == psutil.STATUS_ZOMBIE:
            return False
        return abs(float(process.create_time()) - float(create_time)) <= CAMPAIGN_CREATE_TIME_TOLERANCE_SECONDS
    except (psutil.Error, OSError, ValueError):
        return False


@dataclass(frozen=True)
class DashboardPathsV1:
    repository_root: Path
    run_id: str

    @classmethod
    def discover(cls, repository_root: str | Path, run_id: str | None = None) -> "DashboardPathsV1":
        root = Path(repository_root).resolve()
        if run_id is None:
            run_id = DashboardRunIndexV1(root).payload()["selected_run_id"] or "unavailable"
        else:
            validate_run_id_v1(run_id)
        return cls(root, run_id)

    @property
    def orchestration(self) -> Path:
        return self.repository_root / "data/shadow/v6_8_3b" / self.run_id

    @property
    def campaign(self) -> Path:
        direct = (
            self.repository_root / "data/shadow/calibration_campaign/v1"
            / self.run_id
        )
        if direct.exists() or not self.run_id.endswith("-robinhood"):
            return direct
        companion = direct.with_name(self.run_id.removesuffix("-robinhood"))
        return companion if companion.exists() else direct

    @property
    def runtime(self) -> Path:
        return self.repository_root / "data/shadow/decision_runtime/v6_8_1" / self.run_id

    @property
    def intake(self) -> Path:
        return self.repository_root / "data/shadow/decision_inputs/v6_8_1a" / self.run_id

    @property
    def outcome(self) -> Path:
        campaign = (
            self.repository_root / "data/shadow/prospective_evidence/v6_8_3a"
            / self.run_id / "outcomes"
        )
        baseline = self.repository_root / "data/shadow/outcome_observation/v6_8_2" / self.run_id
        return campaign if campaign.exists() else baseline

    @property
    def campaign_readiness(self) -> Path:
        return self.repository_root / "data/shadow/calibration_readiness/v6_8_13" / self.run_id

    def campaign_readiness_report(self) -> dict[str, Any] | None:
        from m3m3.campaign.prospective_calibration_campaign_v1 import (
            CampaignPathsV1, campaign_readiness_report_v1,
        )

        return campaign_readiness_report_v1(
            CampaignPathsV1(self.campaign.name, self.repository_root), report_root=self.campaign_readiness,
        )

    @property
    def readiness(self) -> Path:
        campaign = self.campaign_readiness
        reassessment = self.repository_root / "data/shadow/calibration_readiness/v6_8_12" / self.run_id
        baseline = self.repository_root / "data/shadow/calibration_readiness/v6_8_4" / self.run_id
        if (reassessment / "readiness-report.json").is_file():
            return reassessment
        return campaign if campaign.exists() else reassessment if reassessment.exists() else baseline

    @property
    def feature_evidence(self) -> Path:
        campaign = self.repository_root / "data/shadow/feature_evidence/v6_8_13" / self.run_id
        gmgn = self.repository_root / "data/shadow/feature_evidence/v6_8_9" / self.run_id
        hardened = self.repository_root / "data/shadow/feature_evidence/v6_8_8" / self.run_id
        return campaign if campaign.exists() else gmgn if gmgn.exists() else hardened if hardened.exists() else (
            self.repository_root / "data/shadow/feature_evidence/v6_8_7" / self.run_id
        )


class DashboardRunIndexV1:
    """Discover and conservatively classify durable runs without writing them."""

    _created_keys = frozenset({
        "created_at_utc", "start_timestamp_utc", "started_at_utc", "start_utc",
    })
    _activity_keys = frozenset({
        "created_at_utc", "start_timestamp_utc", "started_at_utc", "start_utc",
        "updated_at_utc", "actual_stop_utc", "finished_at_utc", "stopped_at_utc",
        "last_success_at_utc", "last_failure_at_utc", "recorded_at_utc",
    })

    def __init__(
        self, repository_root: str | Path, *, now_utc: str | datetime | None = None,
    ) -> None:
        self.repository_root = Path(repository_root).resolve()
        self._fixed_now: datetime | None = None
        if isinstance(now_utc, str):
            parsed = _parse_utc(now_utc)
            if parsed is None:
                raise ValueError("now_utc must be an ISO-8601 UTC timestamp")
            self._fixed_now = parsed
        elif isinstance(now_utc, datetime):
            self._fixed_now = (
                now_utc.replace(tzinfo=timezone.utc)
                if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
            )

    def _evaluation_now(self) -> datetime:
        """Clock for judging one run's recency.

        Reading it per run, after that run's databases were scanned, keeps a
        multi-minute index build from leaving a live run's newest timestamps
        "in the future" of a clock taken at construction. An explicit now_utc
        stays fixed (deterministic tests).
        """
        return self._fixed_now if self._fixed_now is not None else _utc_now()

    def _calibration_campaign_ids(self) -> frozenset[str]:
        base = self.repository_root / CALIBRATION_CAMPAIGN_ROOT
        try:
            return frozenset(path.name for path in base.iterdir() if path.is_dir())
        except OSError:
            return frozenset()

    def _roots(self) -> dict[str, list[dict[str, str]]]:
        result: dict[str, list[dict[str, str]]] = {}
        campaign_ids = self._calibration_campaign_ids()
        unsupported_ids = {
            run_id for run_id in campaign_ids if _unsupported_evidence_contract(self.repository_root, run_id)
        }
        for kind, relative in RUN_ROOTS:
            base = self.repository_root / relative
            if not base.is_dir():
                continue
            try:
                candidates = sorted(
                    (path for path in base.iterdir() if path.is_dir()),
                    key=lambda item: item.name,
                )
            except OSError:
                continue
            for candidate in candidates:
                if RUN_ID_PATTERN.fullmatch(candidate.name) is None or candidate.name in unsupported_ids:
                    continue
                if _is_calibration_chain_subrun_v1(candidate.name, campaign_ids):
                    # Per-chain bridge/runtime folder of a calibration campaign:
                    # part of the campaign's run, never a run of its own.
                    continue
                result.setdefault(candidate.name, []).append({
                    "kind": kind,
                    "path": candidate.relative_to(self.repository_root).as_posix(),
                })
        return result

    def _record(
        self, run_id: str, logical_roots: list[dict[str, str]],
    ) -> dict[str, Any]:
        paths = DashboardPathsV1(self.repository_root, run_id)
        registry_path = paths.orchestration / "process/process-registry.json"
        finalization_path = paths.orchestration / "reports/finalization.json"
        lifecycle_path = paths.runtime / "process/lifecycle.json"
        start_path = paths.runtime / "process/start.json"
        evidence_report_path = paths.feature_evidence / "report.json"
        campaign_root = paths.campaign
        campaign_lifecycle_path = campaign_root / "lifecycle.json"
        campaign_contract_path = campaign_root / "contract.json"
        json_paths = (
            registry_path, finalization_path, lifecycle_path, start_path,
            evidence_report_path, paths.readiness / "readiness-report.json",
            campaign_lifecycle_path, campaign_contract_path,
        )
        json_values: dict[Path, dict[str, Any]] = {}
        corrupt_metadata = False
        for path in json_paths:
            if not path.is_file():
                continue
            value = _read_json(path)
            if value is None:
                corrupt_metadata = True
            else:
                json_values[path] = value

        registry = json_values.get(registry_path, {})
        finalization = json_values.get(finalization_path, {})
        lifecycle = json_values.get(lifecycle_path, {})
        campaign_lifecycle = json_values.get(campaign_lifecycle_path, {})
        evidence_report = json_values.get(evidence_report_path, {})
        timestamps: list[datetime] = []
        created_timestamps: list[datetime] = []
        for value in json_values.values():
            timestamps.extend(_json_timestamps(value, keys=self._activity_keys))
            created_timestamps.extend(_json_timestamps(value, keys=self._created_keys))

        database_paths = (
            paths.orchestration / "shadow.sqlite3",
            paths.runtime / "state/runtime.sqlite3",
            paths.runtime / "ledger/shadow-decisions.sqlite3",
            paths.outcome / "state/outcomes.sqlite3",
            paths.feature_evidence / "feature-evidence.sqlite3",
        )
        campaign_state = str(campaign_lifecycle.get("state", "")).upper()
        classified_terminal = False
        if json_values.get(campaign_contract_path, {}).get(EVIDENCE_PROVENANCE_KEY) == EVIDENCE_PROVENANCE_VERSION_V1:
            campaign_state = _provenance_lifecycle_state(campaign_root, campaign_state)
            classified_terminal = campaign_state in NON_RESUMABLE_CLASSIFICATIONS
        # Discovery never opens SQLite: activity comes from file stat only.
        # Ordering/reporting prefers JSON timestamps; file mtimes are only a
        # fallback, so copying or touching files cannot reorder runs that have
        # JSON activity. For the LIVE decision both count (fresh DB activity
        # with stale JSON still proves a writer).
        raw_database_timestamps: list[datetime] = []
        for database_path in database_paths:
            raw_database_timestamps.extend(_database_file_activity(database_path))
        # Clock read after the stats. Every activity value (JSON and file) is
        # clamped here, once: future-dated evidence is activity now.
        evaluation_now = self._evaluation_now()
        database_timestamps = _clamp_activity(raw_database_timestamps, evaluation_now)
        timestamps = _clamp_activity(timestamps, evaluation_now)

        components = registry.get("components", {})
        latest_component_states = []
        if isinstance(components, Mapping):
            for sessions in components.values():
                if isinstance(sessions, list) and sessions and isinstance(sessions[-1], Mapping):
                    latest_component_states.append(str(sessions[-1].get("status", "")).upper())
        registry_state = str(registry.get("status", "")).upper()
        lifecycle_state = str(lifecycle.get("lifecycle_state", "")).upper()
        finalization_barrier = str(finalization.get("finalization_barrier", "")).upper()
        finalization_state = str(finalization.get("status", "")).upper()
        explicit_active = (
            registry_state in RUN_CLASSIFICATION_POLICY["active_registry_states"]
            and any(state in RUN_CLASSIFICATION_POLICY["active_registry_states"] for state in latest_component_states)
        ) or lifecycle_state in RUN_CLASSIFICATION_POLICY["active_lifecycle_states"] \
            or campaign_state in {"STARTING", "RUNNING", "DEGRADED", "STOPPING"}
        explicit_closed = (
            finalization_barrier in RUN_CLASSIFICATION_POLICY["closed_finalization_barriers"]
            and finalization_state == "COMPLETE"
        ) or campaign_state == "CLOSED" or (
            registry_state in RUN_CLASSIFICATION_POLICY["closed_registry_states"]
            and lifecycle_state in RUN_CLASSIFICATION_POLICY["closed_lifecycle_states"]
            and str(lifecycle.get("shutdown_state", "")).upper() == "CLEAN"
        )
        created = min(created_timestamps) if created_timestamps else None
        window = RUN_CLASSIFICATION_POLICY["live_activity_max_age_seconds"]

        def within_window(moments: list[datetime]) -> bool:
            return any(
                (evaluation_now - moment).total_seconds() <= window
                for moment in moments
            )

        # Recency is judged per item: any fresh timestamp counts.
        recent_activity = within_window(timestamps + database_timestamps)
        recent_db_activity = within_window(database_timestamps)
        if classified_terminal:
            explicit_active = explicit_closed = False
        terminal_metadata = explicit_closed or campaign_state in TERMINAL_CAMPAIGN_STATES or classified_terminal
        valid_artifact = bool(json_values) or any(path.is_file() for path in database_paths)
        reasons: list[str] = []
        if corrupt_metadata:
            status = "UNKNOWN"
            reasons.append("CORRUPT_DURABLE_METADATA")
        elif explicit_active and explicit_closed:
            status = "UNKNOWN"
            reasons.append("CONTRADICTORY_LIFECYCLE_EVIDENCE")
        elif explicit_active and recent_activity:
            status = "LIVE"
            reasons.extend(["EXPLICIT_ACTIVE_LIFECYCLE", "RECENT_DURABLE_ACTIVITY"])
        elif terminal_metadata and recent_db_activity:
            status = "UNKNOWN"
            reasons.append("RECENT_DB_ACTIVITY_WITH_TERMINAL_METADATA")
        elif explicit_closed:
            status = "CLOSED"
            reasons.append("EXPLICIT_CLEAN_CLOSURE")
        elif valid_artifact:
            status = "HISTORICAL"
            reasons.append(
                "STALE_ACTIVE_METADATA" if explicit_active else "NO_EXPLICIT_ACTIVE_OR_CLEAN_CLOSURE",
            )
        else:
            status = "UNKNOWN"
            reasons.append("INSUFFICIENT_DURABLE_METADATA")

        # Reporting: a LIVE run reports its freshest evidence (JSON or file);
        # other runs are JSON-first so touching or copying files cannot
        # reorder them, with file mtime only as fallback.
        if status == "LIVE":
            pool = timestamps + database_timestamps
            last_activity = max(pool) if pool else None
        else:
            last_activity = (
                max(timestamps) if timestamps
                else max(database_timestamps) if database_timestamps else None
            )

        # Heavy metrics (SQLite counts, providers, frontier) are NOT computed
        # here; they are lazy and served by status()/providers() for the
        # opened run. JSON-sourced fields stay eager.
        readiness_payload = DashboardReadModelV1(
            self.repository_root, run_id, _run_record={"status": status},
        ).readiness()
        convergence = _mapping(finalization.get("decision_convergence"))
        replay_status = convergence.get("replay_status") or _mapping(
            evidence_report.get("acquisition"),
        ).get("status")
        ledger_status = convergence.get("ledger_verification")
        ledger_entries = convergence.get("ledger_entry_count")
        decision_count = (
            ledger_entries
            if isinstance(ledger_entries, int) and not isinstance(ledger_entries, bool)
            else None
        )
        return {
            "run_id": run_id,
            "logical_roots": logical_roots,
            "created_at": _canonical_utc(created),
            "updated_at": _canonical_utc(last_activity),
            "last_activity_at": _canonical_utc(last_activity),
            "status": status,
            "classification_reasons": reasons,
            "metrics_state": "LAZY",
            "decision_count": decision_count,
            "pending_count": None,
            "failed_count": None,
            "provider_summary": {"status": None, "providers": []},
            "replay_status": replay_status or "UNAVAILABLE",
            "ledger_status": ledger_status or "UNAVAILABLE",
            "readiness_verdict": readiness_payload.get("verdict", "UNAVAILABLE"),
            "latest_generation": None,
            "frontier": {
                "generation": None, "lifecycle_state": None,
                "final_frozen": None,
            },
        }

    @staticmethod
    def _recency_key(record: Mapping[str, Any]) -> tuple[str, str, str]:
        return (
            str(record.get("last_activity_at") or ""),
            str(record.get("created_at") or ""),
            str(record.get("run_id") or ""),
        )

    def records(self) -> list[dict[str, Any]]:
        roots = self._roots()
        records = [
            self._record(run_id, logical_roots)
            for run_id, logical_roots in sorted(roots.items())
        ]
        return sorted(records, key=self._recency_key, reverse=True)

    def payload(self, *, preferred_run_id: str | None = None) -> dict[str, Any]:
        records = self.records()
        by_id = {record["run_id"]: record for record in records}
        selected: str | None = None
        if preferred_run_id is not None and preferred_run_id in by_id:
            selected = preferred_run_id
        else:
            for desired_status in RUN_CLASSIFICATION_POLICY["selection_priority"]:
                eligible = [record for record in records if record["status"] == desired_status]
                if eligible:
                    selected = max(eligible, key=self._recency_key)["run_id"]
                    break
        return {
            "schema_version": SCHEMA,
            "run_index_schema_version": RUN_INDEX_SCHEMA,
            "run_id": selected or "unavailable",
            "selected_run_id": selected,
            "classification_policy": RUN_CLASSIFICATION_POLICY["version"],
            "classification_policy_digest": RUN_CLASSIFICATION_POLICY_DIGEST,
            "runs": records,
        }

    def resolve(
        self, run_id: str | None = None, *, preferred_run_id: str | None = None,
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        if run_id is not None:
            run_id = validate_run_id_v1(run_id)
        payload = self.payload(preferred_run_id=preferred_run_id)
        selected = run_id or payload["selected_run_id"]
        if selected is None:
            raise UnknownRunIdError("no dashboard runs are available")
        record = next((item for item in payload["runs"] if item["run_id"] == selected), None)
        if record is None:
            raise UnknownRunIdError(f"unknown run_id:{selected}")
        return selected, record, payload


class DashboardReadModelV1:
    """Build versioned API payloads without mutating any source."""

    def __init__(
        self, repository_root: str | Path, run_id: str | None = None, *,
        _run_record: Mapping[str, Any] | None = None,
    ) -> None:
        self.repository_root = Path(repository_root).resolve()
        self.preferred_run_id = run_id
        self._run_record = dict(_run_record) if _run_record is not None else None
        self._run_index_cache: dict[str, Any] | None = None
        self._run_index_cache_deadline = 0.0
        self._run_index_build_seconds = 0.0
        self._run_index_refreshing = False
        self._run_index_lock = threading.Lock()
        if run_id is None:
            payload = self._cached_run_index()
            run_id = payload["selected_run_id"] or "unavailable"
        self.paths = DashboardPathsV1(self.repository_root, run_id)
        if _unsupported_evidence_contract(self.repository_root, self.paths.run_id):
            raise UnknownRunIdError(f"unknown run_id:{self.paths.run_id}")
        self.is_provenance_v1 = _is_provenance_v1(self.paths.campaign)

    @property
    def run_id(self) -> str:
        return self.paths.run_id

    def _build_run_index(self) -> tuple[dict[str, Any], float]:
        started = time.monotonic()
        payload = DashboardRunIndexV1(self.repository_root).payload(
            preferred_run_id=self.preferred_run_id,
        )
        return payload, time.monotonic() - started

    def _refresh_run_index_in_background(self) -> None:
        try:
            payload, seconds = self._build_run_index()
            with self._run_index_lock:
                self._run_index_cache = payload
                self._run_index_build_seconds = seconds
                self._run_index_cache_deadline = time.monotonic() + RUN_INDEX_CACHE_TTL_SECONDS
        finally:
            with self._run_index_lock:
                self._run_index_refreshing = False

    def _cached_run_index(self) -> dict[str, Any]:
        """Serve the run index; a slow rebuild runs in the background.

        An expired index whose last build was slow keeps being served while a
        single daemon thread rebuilds it, so a request never waits behind a
        large live-campaign scan. Each thread opens its own read-only
        connections.
        """
        now = time.monotonic()
        with self._run_index_lock:
            if self._run_index_cache is not None and now < self._run_index_cache_deadline:
                return self._run_index_cache
            if (
                self._run_index_cache is not None
                and self._run_index_build_seconds >= RUN_INDEX_SLOW_BUILD_SECONDS
            ):
                if not self._run_index_refreshing:
                    self._run_index_refreshing = True
                    threading.Thread(
                        target=self._refresh_run_index_in_background,
                        name="dashboard-run-index-refresh", daemon=True,
                    ).start()
                return self._run_index_cache
            payload, seconds = self._build_run_index()
            self._run_index_cache = payload
            self._run_index_build_seconds = seconds
            self._run_index_cache_deadline = time.monotonic() + RUN_INDEX_CACHE_TTL_SECONDS
            return self._run_index_cache

    def runs(self) -> dict[str, Any]:
        payload = deepcopy(self._cached_run_index())
        for record in payload["runs"]:
            paths = DashboardPathsV1(self.repository_root, record["run_id"])
            campaign = paths.campaign_readiness_report()
            if campaign and campaign.get("blockers"):
                record["readiness_verdict"] = "NOT_READY"
        return payload

    def select_run(self, run_id: str | None = None) -> "DashboardReadModelV1":
        if run_id is not None:
            run_id = validate_run_id_v1(run_id)
        payload = self._cached_run_index()
        selected = run_id or payload["selected_run_id"]
        record = next(
            (item for item in payload["runs"] if item["run_id"] == selected), None,
        )
        if record is None and run_id is not None:
            raise UnknownRunIdError(f"unknown run_id:{run_id}")
        if record is None:
            selected = "unavailable"
            record = {"run_id": selected, "status": "UNKNOWN",
                      "classification_reasons": ["NO_RUNS_DISCOVERED"]}
        return DashboardReadModelV1(
            self.repository_root, selected, _run_record=record,
        )

    def _current_run_record(self) -> dict[str, Any]:
        if self._run_record is not None:
            return dict(self._run_record)
        try:
            _, record, _ = DashboardRunIndexV1(self.repository_root).resolve(self.run_id)
            return record
        except (InvalidRunIdError, UnknownRunIdError):
            return {"run_id": self.run_id, "status": "UNKNOWN"}

    def _token_identity_index(self, *, recent_only: bool) -> dict[str, dict[str, str]]:
        """Token name/symbol/logo/links from persisted provider evidence."""
        return token_identity_index_v1(self._market_path, self._all, recent_only=recent_only)

    def _lifecycle_state(self, lifecycle: Mapping[str, Any]) -> str:
        state = str(lifecycle.get("state", "")).upper()
        return _provenance_lifecycle_state(self.paths.campaign, state) if self.is_provenance_v1 else state

    def _sqlite_access(self, lifecycle: Mapping[str, Any], *, fresh: bool = False) -> str:
        state = self._lifecycle_state(lifecycle)
        if self.is_provenance_v1 and state not in (
            ACTIVE_CAMPAIGN_STATES | TERMINAL_CAMPAIGN_STATES | NON_RESUMABLE_CLASSIFICATIONS
        ):
            return "none"
        if self.is_provenance_v1 and state in NON_RESUMABLE_CLASSIFICATIONS:
            state = "FAILED"
        return _campaign_sqlite_access(
            self.paths.campaign, state, run_paths=self.paths, fresh=fresh or self.is_provenance_v1,
        )

    def _connect(self, path: Path) -> sqlite3.Connection | None:
        lifecycle = _read_json(self.paths.campaign / "lifecycle.json") or {}
        access = self._sqlite_access(lifecycle)
        if access == "none":
            _note_read_failure()
            return None
        if access == "ro" and lifecycle and not all(
            path.with_name(path.name + suffix).is_file() for suffix in ("-wal", "-shm")
        ):
            # A read-only SQLite open can create missing WAL sidecars in a
            # writable directory. Wait for the campaign writer to own them.
            try:
                with path.open("rb") as handle:
                    header = handle.read(20)
                if header[18:20] == b"\x02\x02":
                    _note_read_failure()
                    return None
            except OSError:
                _note_read_failure()
                return None
        connection = _connect_read_only(path, immutable=access == "immutable")
        if connection is None:
            _note_read_failure()
        return connection

    def _one(self, path: Path, query: str, parameters: Iterable[Any] = ()) -> sqlite3.Row | None:
        connection = self._connect(path)
        if connection is None:
            return None
        try:
            return connection.execute(query, tuple(parameters)).fetchone()
        except sqlite3.Error:
            _note_read_failure()
            return None
        finally:
            connection.close()

    def _all_or_none(
        self, path: Path, query: str, parameters: Iterable[Any] = (),
    ) -> list[sqlite3.Row] | None:
        """Rows, or ``None`` when the source is unavailable.

        ``None`` means the store was absent, not opened by policy (STOPPING,
        FAILED with live processes) or unreadable; ``[]`` means it was read and
        the query matched nothing. Use it wherever a caller reports a count.
        """
        connection = self._connect(path)
        if connection is None:
            return None
        try:
            return list(connection.execute(query, tuple(parameters)).fetchall())
        except sqlite3.Error:
            _note_read_failure()
            return None
        finally:
            connection.close()

    def _all(self, path: Path, query: str, parameters: Iterable[Any] = ()) -> list[sqlite3.Row]:
        rows = self._all_or_none(path, query, parameters)
        return [] if rows is None else rows

    @property
    def _ledger_path(self) -> Path:
        return self.paths.runtime / "ledger/shadow-decisions.sqlite3"

    @property
    def _runtime_path(self) -> Path:
        return self.paths.runtime / "state/runtime.sqlite3"

    @property
    def _market_path(self) -> Path:
        return self.paths.orchestration / "shadow.sqlite3"

    @property
    def _outcome_path(self) -> Path:
        return self.paths.outcome / "state/outcomes.sqlite3"

    @property
    def _feature_evidence_path(self) -> Path:
        return self.paths.feature_evidence / "feature-evidence.sqlite3"

    @property
    def _source_history_path(self) -> Path:
        return self.paths.feature_evidence / "source-history.sqlite3"

    def _campaign_chains(self) -> tuple[str, ...]:
        contract = _read_json(self.paths.campaign / "contract.json") or {}
        chains = contract.get("chains")
        if self.paths.campaign.name != self.run_id or not isinstance(chains, list):
            return ()
        return tuple(chain for chain in ("solana", "robinhood") if chain in chains)

    def _chain_paths(self, chain: str) -> DashboardPathsV1:
        return self.paths if chain == "solana" else DashboardPathsV1(
            self.repository_root, f"{self.run_id}-{chain}",
        )

    def _bridge_path(self, chain: str) -> Path:
        return self._chain_paths(chain).intake / "bridge-state.sqlite3"

    def _provenance_heads(self) -> dict[str, Any]:
        owners = {"market": self._market_path, "feature": self._feature_evidence_path}
        owners.update({f"bridge_{chain}": self._bridge_path(chain) for chain in self._campaign_chains()})
        heads = {}
        for owner, path in owners.items():
            rows = self._all_or_none(evidence_journal_path_v1(path, strict=True), """
                SELECT sequence,digest FROM ep_v1_entry ORDER BY sequence DESC LIMIT 1
            """)
            heads[owner] = (None if rows is None else dict(rows[0]) if rows else
                            {"sequence": 0, "digest": None})
        return heads

    def _ledger_paths(self) -> tuple[Path, ...]:
        return tuple(
            self._chain_paths(chain).runtime / "ledger/shadow-decisions.sqlite3"
            for chain in self._campaign_chains()
        ) or (self._ledger_path,)

    def _runtime_paths(self) -> tuple[Path, ...]:
        return tuple(
            self._chain_paths(chain).runtime / "state/runtime.sqlite3"
            for chain in self._campaign_chains()
        ) or (self._runtime_path,)

    def _campaign_outcome_paths(self) -> dict[str, Path]:
        return {
            chain: self.repository_root / "data/shadow/prospective_evidence/v6_8_3a"
            / self._chain_paths(chain).run_id / "outcomes/state/outcomes.sqlite3"
            for chain in self._campaign_chains()
        }

    def _ledger_sample(self, limit: int) -> list[sqlite3.Row] | None:
        rows = [
            self._all_or_none(path, "SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence DESC LIMIT ?", (limit,))
            for path in self._ledger_paths()
        ]
        if all(batch is None for batch in rows):
            return None
        return sorted(
            (row for batch in rows for row in (batch or [])),
            key=lambda row: (row["evaluated_at_utc"], row["chain"], row["sequence"]),
            reverse=True,
        )[:limit]

    def _terminal_cached(
        self, name: str, databases: Iterable[Path], compute: Any,
    ) -> Any:
        """Run ``compute``; memoise in RAM only for a provably terminal run.

        Cached only when ALL hold: the run record is not LIVE/UNKNOWN; SQLite
        is read immutable (terminal state, no live process, liveness re-checked
        with fresh=True); no database or non-empty -wal changed within the live
        window (or is future-dated); every database exists and every query of
        ``compute`` succeeded (a swallowed read failure would cache 0/empty);
        and the run did not turn live meanwhile. Key: size+mtime of each
        database read. Nothing is written to disk.
        """
        paths = tuple(databases)

        def access_now() -> str:
            lifecycle = _read_json(self.paths.campaign / "lifecycle.json") or {}
            return self._sqlite_access(lifecycle, fresh=True)

        def signature() -> tuple[Any, ...]:
            return tuple(
                (str(path), _file_signature(path, immutable=True)) for path in paths
            )

        def quiet() -> bool:
            window = RUN_CLASSIFICATION_POLICY["live_activity_max_age_seconds"]
            now = _utc_now()
            for path in paths:
                for moment in _clamp_activity(_database_file_activity(path), now):
                    if (now - moment).total_seconds() <= window:
                        return False
            return True

        if (
            str(self._current_run_record().get("status", "UNKNOWN")).upper()
            in {"LIVE", "UNKNOWN"}
            or access_now() != "immutable"
        ):
            return compute()
        key = (str(self.repository_root), self.run_id, name, signature())
        with _TERMINAL_METRICS_LOCK:
            hit = _TERMINAL_METRICS_CACHE.get(key)
        if hit is not None and quiet():
            return deepcopy(hit)
        failures_before = getattr(_READ_FAILURES, "count", 0)
        value = compute()
        complete = (
            getattr(_READ_FAILURES, "count", 0) == failures_before
            and all(path.is_file() for path in paths)
        )
        if (
            complete and quiet() and access_now() == "immutable"
            and key[3] == signature()
        ):
            with _TERMINAL_METRICS_LOCK:
                while len(_TERMINAL_METRICS_CACHE) >= TERMINAL_METRICS_CACHE_MAX_ENTRIES:
                    _TERMINAL_METRICS_CACHE.pop(next(iter(_TERMINAL_METRICS_CACHE)))
                _TERMINAL_METRICS_CACHE[key] = deepcopy(value)
        return value

    def _file_cached(self, name: str, paths: Iterable[Path], compute: Any) -> Any:
        """Share successful reads by DB/WAL and report signatures across requests."""
        paths = tuple(paths)

        def access() -> str:
            lifecycle = _read_json(self.paths.campaign / "lifecycle.json") or {}
            return self._sqlite_access(lifecycle)

        mode = access()
        if mode == "immutable":
            return self._terminal_cached(name, paths, compute)
        if mode != "ro":
            return compute()

        key = (self.repository_root, self.run_id, name, paths)

        def signature():
            return tuple((_file_signature(path), path.with_name(path.name + "-wal").is_file(),
                          path.with_name(path.name + "-shm").is_file()) for path in paths)

        def load():
            if access() != "ro":
                return compute()
            version = signature()
            with _LIVE_METRICS_LOCK:
                cached = _LIVE_METRICS_CACHE.get(key)
            if cached and cached[0] == version and time.monotonic() < cached[1] and access() == "ro":
                return cached[2]
            failures = getattr(_READ_FAILURES, "count", 0)
            result = compute()
            if access() == "ro" and version == signature() and failures == getattr(_READ_FAILURES, "count", 0):
                with _LIVE_METRICS_LOCK:
                    if len(_LIVE_METRICS_CACHE) >= TERMINAL_METRICS_CACHE_MAX_ENTRIES:
                        _LIVE_METRICS_CACHE.pop(next(iter(_LIVE_METRICS_CACHE)))
                    # WAL mtime can lag during a long-lived in-place writer.
                    _LIVE_METRICS_CACHE[key] = (version, time.monotonic() + LIVE_METRICS_MAX_AGE_SECONDS, result)
            return result

        value = _LIVE_METRICS_FLIGHTS.do(key, load)
        return deepcopy(value) if access() == "ro" else compute()

    def readiness(self) -> dict[str, Any]:
        report = _read_json(self.paths.readiness / "readiness-report.json")
        campaign = self.paths.campaign_readiness_report()
        campaign_report = report is None
        if report is None:
            report = campaign
        if report is None:
            return {"schema_version": SCHEMA, "run_id": self.run_id, "status": "UNAVAILABLE", "verdict": "UNAVAILABLE", "blockers": [], "blocker_count": None}
        readiness = report if campaign_report else report.get("readiness", {})
        blockers = readiness.get("blockers", [])
        verdict = readiness.get("verdict", "UNAVAILABLE")
        if campaign and campaign.get("blockers"):
            blockers = list(dict.fromkeys([*campaign["blockers"], *blockers]))
            verdict = "NOT_READY"
        return {
            "schema_version": SCHEMA, "source_schema_version": report.get("schema_version"),
            "run_id": self.run_id, "status": "AVAILABLE",
            **{key: campaign[key] for key in ("certification_verdict", "certification_cause",
                                             "certification_summary", "independent_replay")
               if campaign and key in campaign},
            "verdict": verdict,
            "blockers": blockers,
            "blocker_count": len(blockers),
            "dataset": report.get("dataset", {}), "feature": report.get("feature", {}),
            "score_confidence_health": report.get("score_confidence_health", {}),
            "decision": report.get("decision", {}), "risk": report.get("risk", {}),
            "outcome": report.get("outcome", {}), "outliers": report.get("outliers", []),
            "provider": report.get("provider", {}), "paper_trading": report.get("paper_trading", {}),
            "blocker_diff": report.get("blocker_diff", []),
            "data_sufficiency": report.get("data_sufficiency", []),
            "bottleneck_ranking": report.get("bottleneck_ranking", []),
            "last_reassessment": report.get("generated_at_utc"),
            "corpus_stats": report.get("outcome_quality", {}),
            "report_digest": report.get("report_digest"),
        }

    def providers(self) -> dict[str, Any]:
        reports = tuple(
            path for path in (self.paths.campaign / "contract.json",
                              self.paths.campaign / "reports/admitted-token-watch.json")
            if path.is_file()
        )
        return self._file_cached(
            "providers", (self._market_path, self._feature_evidence_path, *reports),
            self._providers_uncached,
        )

    def _providers_uncached(self) -> dict[str, Any]:
        rows = self._all(self._market_path, "SELECT * FROM market_provider_health_v1 ORDER BY provider_name")
        providers = [dict(row) for row in rows]
        evidence_rows = self._all(self._feature_evidence_path, LATEST_PROVIDER_HEALTH_SQL)
        for row in evidence_rows:
            try:
                value = json.loads(row["status_json"])
                health = value.get("health", value)
                providers.append({
                    "provider_name": row["provider_name"],
                    "status": value.get(
                        "status", "DEGRADED" if health.get("consecutive_failures", 0) else "AVAILABLE"),
                    "requests": health.get("requests_started", 0),
                    "successes": health.get("successes", 0),
                    "failures": health.get("failures", 0),
                    "rate_limits": health.get("rate_limited", 0),
                    "timeouts": health.get("failure_kinds", {}).get("TIMEOUT", 0),
                    "auth_failures": health.get("auth_failures", 0),
                    "malformed_responses": health.get("malformed_responses", 0),
                    "budget_rejected": health.get("budget_rejected", 0),
                    "latency_p50_seconds": health.get("latency_p50_seconds"),
                    "latency_p95_seconds": health.get("latency_p95_seconds"),
                    "cache_hits": health.get("cache_hits", value.get("cache_hits", 0)),
                    "stale_cache_hits": health.get("stale_cache_hits", 0),
                    "cache_hit_rate": (
                        health.get("cache_hits", value.get("cache_hits", 0))
                        / max(1, health.get("requests_started", 0)
                              + health.get("cache_hits", value.get("cache_hits", 0)))
                    ),
                    "retries": health.get("retries", 0),
                    "suppressed_requests": health.get("suppressed_requests", 0),
                    "suppression_kinds": health.get("suppression_kinds", {}),
                    "cooldowns": value.get("cooldowns", {}),
                    "cooldown_seconds_remaining": value.get("cooldown_seconds_remaining", 0),
                    "cooldown_suppressed": value.get("cooldown_suppressed", 0),
                    "budget": value.get("budget", {}),
                    "operation_budgets": value.get("operation_budgets", {}),
                    "last_success_at_utc": health.get("last_success"),
                    "consecutive_failures": health.get("consecutive_failures", 0),
                    "enabled": value.get("enabled", True),
                    "auth_mode": value.get("auth_mode"),
                    "signed_auth": value.get("signed_auth"),
                    "endpoint_families": value.get("endpoint_families", []),
                    "enrichment_coverage": value.get("enrichment_coverage", {}),
                    "singleflight_hits": value.get("singleflight_hits", 0),
                })
            except (AttributeError, TypeError, ValueError, json.JSONDecodeError):
                continue
        if not any(str(item.get("provider_name", "")).lower() == "gmgn" for item in providers):
            providers.append({"provider_name": "gmgn", "status": "DISABLED", "attempts": 0, "successes": 0, "failures": 0, "rate_limits": 0, "consecutive_failures": 0, "last_success_at_utc": None, "observations": 0, "updated_at_utc": None})
        watch = self._admitted_watch_provider()
        if watch is not None:
            providers.append(watch)
        contract = _read_json(self.paths.campaign / "contract.json") or {}
        frozen_budget = _mapping(contract.get("policy")).get("gmgn_max_requests_per_minute")
        for provider in providers:
            if provider["provider_name"] == "gmgn" and type(frozen_budget) is int:
                provider["campaign_requests_per_minute"] = frozen_budget
        unresolved = None
        connection = self._connect(self._feature_evidence_path)
        if connection is not None:
            try:
                unresolved = unresolved_pending_count_v1(connection)
            except sqlite3.Error:
                _note_read_failure()
            finally:
                connection.close()
        plans = self._one(
            self._feature_evidence_path,
            "SELECT COUNT(*) count FROM feature_evidence_acquisition_plan_v1",
        )
        return {
            "schema_version": SCHEMA, "run_id": self.run_id,
            "status": "AVAILABLE" if rows or evidence_rows or watch else "DEGRADED",
            "providers": providers,
            "evidence_queue": {
                "pending": unresolved,
                "acquisition_attempts": int(plans["count"]) if plans else None,
            },
        }

    @staticmethod
    def _evidence_component_payload(value: Mapping[str, Any]) -> dict[str, Any]:
        features = value.get("normalized_feature_values", {})
        if not isinstance(features, Mapping):
            features = {}
        return {
            "status": value.get("availability", "MISSING"),
            "score": value.get("score"),
            "confidence": value.get("confidence"),
            "quality": value.get("quality"),
            "coverage": value.get("coverage"),
            "provider": value.get("provider"),
            "source": value.get("source"),
            "observed_at": value.get("observed_at_utc"),
            "source_cutoff": value.get("source_cutoff_utc"),
            "materialized_at": value.get("materialized_at_utc"),
            "reason_codes": value.get("reason_codes", []),
            "feature_values": dict(features),
            "snapshot_id": value.get("snapshot_id"),
        }

    def _evidence_panels(
        self, raw: Mapping[str, Any],
    ) -> dict[str, Any]:
        return {
            name: self._evidence_component_payload(value)
            for name, value in raw.items()
        }

    @staticmethod
    def _evidence_insights(raw: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
        def values(component: str) -> Mapping[str, Any]:
            value = raw.get(component, {}).get("normalized_feature_values", {})
            return value if isinstance(value, Mapping) else {}

        holder = values("holder")
        holder_provider = holder.get("gmgn_provider_fields", {})
        if not isinstance(holder_provider, Mapping):
            holder_provider = {}
        wallet = values("wallet")
        wallet_tags = wallet.get("gmgn_wallet_tags", {})
        if not isinstance(wallet_tags, Mapping):
            wallet_tags = {}
        developer = values("developer")
        return {
            "holder_count": holder.get("holder_count"),
            "top10_concentration": holder_provider.get("top_10_holder_rate"),
            "fresh_wallet_rate": holder_provider.get("fresh_wallet_rate"),
            "bundler_rate": holder_provider.get("top_bundler_trader_percentage"),
            "sniper_rate": holder_provider.get("top70_sniper_hold_rate"),
            "known_quality_wallet_count": wallet.get(
                "known_quality_wallet_count", wallet_tags.get("smart_wallets"),
            ),
            "fresh_wallet_count": wallet_tags.get("fresh_wallets"),
            "bundler_wallet_count": wallet_tags.get("bundler_wallets"),
            "sniper_wallet_count": wallet_tags.get("sniper_wallets"),
            "creator_identity": developer.get("creator_identity"),
        }

    def activity(self, limit: int = 200) -> dict[str, Any]:
        """Project a bounded, deterministic event stream from durable rows."""
        limit = max(1, min(int(limit), 500))
        record = self._current_run_record()
        paths = (self._feature_evidence_path, self._market_path, self._runtime_path,
                 *self._ledger_paths(), *self._campaign_activity_outcome_paths())
        events = self._file_cached("activity_events", paths, self._activity_events)
        return self._activity_payload(limit, record, events)

    def _campaign_activity_outcome_paths(self) -> tuple[Path, ...]:
        return tuple(self._campaign_outcome_paths().values()) or (self._outcome_path,)

    def _activity_events(self) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []

        for row in self._all(
            self._feature_evidence_path,
            """SELECT acquisition_id,created_at_utc,trigger_reason,plan_json
                 FROM feature_evidence_acquisition_plan_v1
                ORDER BY created_at_utc DESC,acquisition_id DESC LIMIT 100""",
        ):
            plan = _json_object(row["plan_json"])
            candidate = plan.get("candidate", {})
            event = _event_v1(
                self.run_id, row["created_at_utc"], "TOKEN_DISCOVERED",
                "DISCOVERY", "evidence_acquisition",
                token=candidate.get("token_address") if isinstance(candidate, Mapping) else None,
                reason_codes=[row["trigger_reason"]], source="acquisition_plan",
                status="CANDIDATE", identity=row["acquisition_id"],
                detail={"trigger_reason": row["trigger_reason"]},
            )
            if event:
                events.append(event)

        for row in self._all(
            self._feature_evidence_path,
            """SELECT snapshot_id,component_name,token_address,materialized_at_utc,
                      availability,provider,source,payload_json
                 FROM feature_evidence_snapshot_v1
                WHERE availability!='PENDING'
                ORDER BY materialized_at_utc DESC,snapshot_id DESC LIMIT 240""",
        ):
            value = _json_object(row["payload_json"])
            provider = str(row["provider"] or "")
            component = str(row["component_name"])
            if "gmgn" in provider.lower():
                event_type = "GMGN_ENRICHMENT"
            elif component == "security" and "rpc" in provider.lower():
                event_type = "RPC_SECURITY"
            else:
                event_type = "SNAPSHOT_ADDED"
            event = _event_v1(
                self.run_id, row["materialized_at_utc"], event_type,
                "EVIDENCE", component, token=row["token_address"],
                reason_codes=value.get("reason_codes", []),
                source=str(row["source"] or row["provider"] or "evidence_snapshot"),
                status=row["availability"], identity=row["snapshot_id"],
                detail={"provider": row["provider"], "availability": row["availability"]},
            )
            if event:
                events.append(event)

        previous_provider_status: dict[str, str] = {}
        for row in self._all(
            self._feature_evidence_path,
            """SELECT * FROM (
                   SELECT sequence,provider_name,observed_at_utc,status_json
                     FROM feature_evidence_provider_health_v1
                    ORDER BY sequence DESC LIMIT 500)
                ORDER BY provider_name,sequence ASC""",
        ):
            value = _json_object(row["status_json"])
            health = value.get("health", {})
            provider = str(row["provider_name"])
            status = str(value.get("status") or (
                "DEGRADED" if isinstance(health, Mapping)
                and health.get("consecutive_failures", 0) else "AVAILABLE"
            ))
            previous = previous_provider_status.get(provider)
            previous_provider_status[provider] = status
            event_type = None
            if status in {"DEGRADED", "UNAVAILABLE", "FAILED", "DISABLED"}:
                if previous != status:
                    event_type = "PROVIDER_DEGRADED"
            elif previous and previous != status:
                event_type = "PROVIDER_RECOVERED"
            if event_type:
                event = _event_v1(
                    self.run_id, row["observed_at_utc"], event_type,
                    "PROVIDER", provider, source="provider_health",
                    status=status, identity=f"{provider}:{row['sequence']}",
                    detail={"previous_status": previous, "status": status},
                )
                if event:
                    events.append(event)

        for row in self._ledger_sample(80) or []:
            content = _json_object(row["content_json"])
            created = row["created_at_utc"] if "created_at_utc" in row.keys() else row["evaluated_at_utc"]
            meta = content.get("meta", {})
            if not isinstance(meta, Mapping):
                meta = {}
            stage = content.get("stage_digests", {})
            event = _event_v1(
                self.run_id, row["evaluated_at_utc"], "FUSION_UPDATED",
                "DECISION", "signal_fusion", token=row["token_address"],
                source="decision_ledger", status="COMPLETE",
                identity=f"{row['ledger_entry_id']}:fusion",
                detail={"fusion_digest": stage.get("fusion_result_digest") if isinstance(stage, Mapping) else None},
            )
            if event:
                events.append(event)
            event = _event_v1(
                self.run_id, created, "DECISION", "DECISION",
                "decision_gate", token=row["token_address"],
                reason_codes=meta.get("decision_reason_codes", []),
                source="decision_ledger", status=row["analytical_decision"],
                identity=f"{row['ledger_entry_id']}:decision",
                detail={"decision": row["analytical_decision"], "chain": row["chain"]},
            )
            if event:
                events.append(event)
            event = _event_v1(
                self.run_id, created, "RISK", "RISK",
                "risk_gate", token=row["token_address"],
                reason_codes=meta.get("risk_reflex_codes", []),
                source="decision_ledger", status=row["risk_decision"],
                identity=f"{row['ledger_entry_id']}:risk",
                detail={"risk": row["risk_decision"], "chain": row["chain"]},
            )
            if event:
                events.append(event)

        outcome_rows = [row for path in self._campaign_activity_outcome_paths() for row in self._all(
            path,
            """SELECT observation_id,chain,token_address,horizon_seconds,status,
                      recorded_at_utc,content_json
                 FROM outcome_observation_v1
                ORDER BY sequence DESC LIMIT 80""",
        )]
        for row in outcome_rows:
            content = _json_object(row["content_json"])
            event = _event_v1(
                self.run_id, row["recorded_at_utc"], "OUTCOME", "OUTCOME",
                "outcome_observer", token=row["token_address"],
                reason_codes=content.get("reason_codes", []),
                source="outcome_observation", status=row["status"],
                identity=row["observation_id"],
                detail={"horizon_seconds": row["horizon_seconds"], "chain": row["chain"]},
            )
            if event:
                events.append(event)

        for path, table, source in (
            (self._market_path, "market_provider_warning_v1", "market_warning"),
            (self._runtime_path, "shadow_decision_runtime_warning_v1", "runtime_warning"),
        ):
            for row in self._all(
                path,
                f"SELECT warning_id,recorded_at_utc,code FROM {table} "
                "ORDER BY recorded_at_utc DESC LIMIT 40",
            ):
                event = _event_v1(
                    self.run_id, row["recorded_at_utc"], "ERROR", "ERROR",
                    source, reason_codes=[row["code"]], source=source,
                    status="WARNING", identity=row["warning_id"],
                )
                if event:
                    events.append(event)

        return events

    def _activity_payload(self, limit: int, run_record: Mapping[str, Any],
                          events: list[dict[str, Any]]) -> dict[str, Any]:
        run_event = _event_v1(
            self.run_id, run_record.get("last_activity_at"), "RUN_STATUS_CHANGE",
            "SYSTEM", "campaign", source="run_index",
            status=run_record.get("status"), identity=str(run_record.get("status")),
            reason_codes=run_record.get("classification_reasons", []),
        )
        if run_event:
            events.append(run_event)

        unique = {event["event_id"]: event for event in events}
        ordered = sorted(
            unique.values(), key=lambda item: (item["timestamp"], item["event_id"]),
            reverse=True,
        )[:limit]
        return {
            "schema_version": SCHEMA, "run_id": self.run_id,
            "status": "AVAILABLE" if ordered else "UNAVAILABLE",
            "count": len(ordered), "filters": list(ACTIVITY_FILTERS),
            "events": ordered, "derived": True, "bounded_limit": limit,
        }

    def analytics(self) -> dict[str, Any]:
        activity = self.activity(limit=500)
        events = activity["events"]
        parsed_times = [
            parsed for parsed in (_parse_utc(item.get("timestamp")) for item in events)
            if parsed is not None
        ]
        latest = max(parsed_times) if parsed_times else None
        window_seconds = 300
        cutoff = latest.timestamp() - window_seconds if latest else None

        def rate(event_type: str) -> float | None:
            if cutoff is None:
                return None
            count = sum(
                1 for item in events
                if item["type"] == event_type
                and (_parse_utc(item["timestamp"]) or datetime.min.replace(tzinfo=timezone.utc)).timestamp() >= cutoff
            )
            return count / (window_seconds / 60)

        decisions = [row for path in self._ledger_paths() for row in self._all(
            path,
            """SELECT analytical_decision,risk_decision,COUNT(*) count
                 FROM shadow_decision_ledger_v1
                GROUP BY analytical_decision,risk_decision
                ORDER BY analytical_decision,risk_decision""",
        )]
        evidence = self._all(
            self._feature_evidence_path,
            """SELECT component_name,availability,COUNT(*) count
                 FROM feature_evidence_snapshot_v1
                WHERE availability!='PENDING'
                GROUP BY component_name,availability
                ORDER BY component_name,availability""",
        )
        coverage: dict[str, dict[str, Any]] = {}
        for row in evidence:
            component = str(row["component_name"])
            bucket = coverage.setdefault(component, {"total": 0, "counts": {}})
            bucket["counts"][str(row["availability"])] = int(row["count"])
            bucket["total"] += int(row["count"])
        for bucket in coverage.values():
            useful = sum(bucket["counts"].get(key, 0) for key in ("AVAILABLE", "PARTIAL"))
            bucket["coverage_ratio"] = useful / max(1, bucket["total"])

        decision_counts: Counter[str] = Counter()
        risk_counts: Counter[str] = Counter()
        for row in decisions:
            decision_counts[str(row["analytical_decision"])] += int(row["count"])
            risk_counts[str(row["risk_decision"])] += int(row["count"])

        series: list[dict[str, Any]] = []
        if latest is not None:
            bucket_seconds = 300
            origin = int(latest.timestamp()) // bucket_seconds * bucket_seconds
            for offset in range(11, -1, -1):
                start = origin - offset * bucket_seconds
                end = start + bucket_seconds
                bucket_events = [
                    item for item in events
                    if (parsed := _parse_utc(item["timestamp"])) is not None
                    and start <= parsed.timestamp() < end
                ]
                series.append({
                    "timestamp": _canonical_utc(datetime.fromtimestamp(start, timezone.utc)),
                    "candidates": sum(item["type"] == "TOKEN_DISCOVERED" for item in bucket_events),
                    "decisions": sum(item["type"] == "DECISION" for item in bucket_events),
                    "evidence": sum(item["category"] == "EVIDENCE" for item in bucket_events),
                    "errors": sum(item["category"] == "ERROR" for item in bucket_events),
                })

        provider_payload = self.providers()
        provider_metrics = [{
            "provider": item.get("provider_name"), "status": item.get("status"),
            "requests": item.get("requests", item.get("attempts", 0)),
            "successes": item.get("successes", 0), "failures": item.get("failures", 0),
            "rate_limits": item.get("rate_limits", 0),
            "latency_p50_seconds": item.get("latency_p50_seconds"),
            "latency_p95_seconds": item.get("latency_p95_seconds"),
            "cache_hit_rate": item.get("cache_hit_rate"),
        } for item in provider_payload.get("providers", [])]
        return {
            "schema_version": SCHEMA, "run_id": self.run_id,
            "status": "AVAILABLE" if events or decisions or evidence else "UNAVAILABLE",
            "rates": {"window_seconds": window_seconds,
                      "candidates_per_minute": rate("TOKEN_DISCOVERED"),
                      "decisions_per_minute": rate("DECISION")},
            "distributions": {"decision": dict(sorted(decision_counts.items())),
                              "risk": dict(sorted(risk_counts.items()))},
            "coverage": coverage, "providers": provider_metrics,
            "series": series, "latest_event_at": _canonical_utc(latest),
            "blocker_count": self.readiness().get("blocker_count"),
        }

    def coverage_timeline(self) -> dict[str, Any]:
        """Component evidence availability per time bucket (read-only).

        Each cell counts final feature-evidence snapshots evaluated in the
        bucket; ``coverage_ratio`` is (AVAILABLE + PARTIAL) / total. Empty
        buckets stay empty rather than being filled with zeros.
        """
        return self._file_cached("coverage_timeline", (self._feature_evidence_path,),
                                 self._coverage_timeline_uncached)

    def _coverage_timeline_uncached(self) -> dict[str, Any]:
        rows = self._all(
            self._feature_evidence_path,
            """SELECT component_name,availability,evaluated_at_utc
                 FROM feature_evidence_snapshot_v1
                WHERE availability!='PENDING'""",
        )
        parsed = [
            (str(row["component_name"]), str(row["availability"]), _parse_utc(row["evaluated_at_utc"]))
            for row in rows
        ]
        parsed = [item for item in parsed if item[2] is not None]
        if not parsed:
            return {"schema_version": SCHEMA, "run_id": self.run_id, "status": "UNAVAILABLE",
                    "bucket_seconds": None, "components": [], "buckets": []}
        start = min(item[2] for item in parsed); end = max(item[2] for item in parsed)
        span = max(1.0, (end - start).total_seconds())
        bucket_seconds = next(
            (size for size in COVERAGE_BUCKET_SECONDS if span / size <= COVERAGE_MAX_BUCKETS),
            COVERAGE_BUCKET_SECONDS[-1],
        )
        origin = int(start.timestamp()) // bucket_seconds * bucket_seconds
        cells: dict[int, dict[str, Counter[str]]] = {}
        for component, availability, when in parsed:
            index = (int(when.timestamp()) - origin) // bucket_seconds
            cells.setdefault(index, {}).setdefault(component, Counter())[availability] += 1
        components = sorted({item[0] for item in parsed})
        buckets = []
        for index in sorted(cells):
            values = {}
            for component, counts in sorted(cells[index].items()):
                total = sum(counts.values())
                values[component] = {
                    "counts": dict(sorted(counts.items())), "total": total,
                    "coverage_ratio": (counts["AVAILABLE"] + counts["PARTIAL"]) / total,
                }
            bucket_start = datetime.fromtimestamp(origin + index * bucket_seconds, timezone.utc)
            buckets.append({"start_utc": _canonical_utc(bucket_start), "components": values})
        return {"schema_version": SCHEMA, "run_id": self.run_id, "status": "AVAILABLE",
                "bucket_seconds": bucket_seconds, "components": components, "buckets": buckets}

    def engines(self) -> dict[str, Any]:
        status_payload = self.status()
        provider_payload = self.providers()
        providers = {
            str(item.get("provider_name", "")).lower(): item
            for item in provider_payload.get("providers", [])
        }
        component_status = {
            str(item.get("name", "")): item for item in status_payload.get("components", [])
        }
        def evidence_rows_for_engines():
            rows = self._all_or_none(
                self._feature_evidence_path,
                """SELECT component_name,availability,COUNT(*) count,
                          MAX(materialized_at_utc) last_activity_at
                     FROM feature_evidence_snapshot_v1
                    WHERE availability!='PENDING'
                    GROUP BY component_name,availability
                    ORDER BY component_name,availability""",
            )
            return None if rows is None else [dict(row) for row in rows]

        evidence_rows_or_none = self._file_cached(
            "evidence_engine_counts", (self._feature_evidence_path,), evidence_rows_for_engines,
        )
        evidence_rows = evidence_rows_or_none or []
        evidence_by_component: dict[str, list[dict[str, Any]]] = {}
        for row in evidence_rows:
            evidence_by_component.setdefault(str(row["component_name"]), []).append(dict(row))

        def evidence_engine(component: str) -> tuple[str, str | None, int | None]:
            if evidence_rows_or_none is None:
                return "UNAVAILABLE", None, None  # store not readable: not a counted zero
            rows = evidence_by_component.get(component, [])
            count = sum(int(row["count"]) for row in rows)
            latest = max((str(row["last_activity_at"]) for row in rows if row["last_activity_at"]), default=None)
            states = {str(row["availability"]) for row in rows}
            state = next((candidate for candidate in ("AVAILABLE", "PARTIAL", "DEGRADED", "MISSING") if candidate in states), "UNAVAILABLE")
            return state, latest, count

        run_status = str(status_payload.get("run_status", "UNKNOWN"))
        engine_payloads: list[dict[str, Any]] = []
        display_names = {
            "scanner": "Scanner", "market_intake": "Market Intake",
            "evidence_acquisition": "Evidence Acquisition", "gecko": "Gecko",
            "rpc": "RPC", "gmgn": "GMGN", "wallet_intelligence": "Wallet Intelligence",
            "dev_reputation": "Dev Reputation", "lineage": "Lineage", "cme": "CME",
            "signal_fusion": "Signal Fusion", "decision_gate": "Decision Gate",
            "risk_gate": "Risk Gate", "outcome_observer": "Outcome Observer",
            "calibration_readiness": "Calibration / Readiness",
        }
        evidence_mapping = {
            "wallet_intelligence": "wallet", "dev_reputation": "developer",
            "lineage": "lineage", "cme": "migration",
        }

        def engine_counts(paths: Iterable[Path], query: str) -> tuple[int | None, str | None]:
            paths = tuple(paths)

            def read():
                rows = [self._one(path, query) for path in paths]
                counts = sum(row["count"] for row in rows) if all(row is not None for row in rows) else None
                latest = max((row["last_activity_at"] for row in rows if row and row["last_activity_at"]), default=None)
                return counts, latest

            return self._file_cached(query, paths, read)

        for engine_id, dependencies in ENGINE_DEPENDENCIES:
            state = "UNAVAILABLE"; last_activity = None; count: int | None = None; provider = None
            latency_seconds = None
            if engine_id == "scanner":
                item = component_status.get("market", {})
                state = item.get("display_status", item.get("status", "UNAVAILABLE"))
                last_activity = item.get("last_update")
            elif engine_id == "market_intake":
                item = component_status.get("intake", {})
                state = item.get("display_status", item.get("status", "UNAVAILABLE"))
                last_activity = item.get("last_update")
            elif engine_id == "evidence_acquisition":
                count = (
                    sum(int(row["count"]) for row in evidence_rows)
                    if evidence_rows_or_none is not None else None
                )
                last_activity = max((str(row["last_activity_at"]) for row in evidence_rows if row["last_activity_at"]), default=None)
                state = "AVAILABLE" if count else "UNAVAILABLE"
            elif engine_id in {"gecko", "rpc", "gmgn"}:
                aliases = {"gecko": ("gecko",), "rpc": ("solana_rpc", "rpc"), "gmgn": ("gmgn",)}[engine_id]
                item = next((value for name, value in providers.items()
                             if any(alias in name for alias in aliases)), {})
                state = item.get("status", "DISABLED" if engine_id == "gmgn" else "UNAVAILABLE")
                last_activity = item.get("last_success_at_utc")
                count = (
                    int(item.get("requests", item.get("attempts", 0)) or 0) if item else None
                )
                provider = item.get("provider_name")
                latency_seconds = item.get("latency_p95_seconds")
            elif engine_id in evidence_mapping:
                state, last_activity, count = evidence_engine(evidence_mapping[engine_id])
            elif engine_id == "signal_fusion":
                count, last_activity = engine_counts(
                    (self._market_path,), "SELECT COUNT(*) count,MAX(fused_at_utc) last_activity_at FROM fused_v1_snapshots",
                )
                state = "AVAILABLE" if count else "UNAVAILABLE"
            elif engine_id in {"decision_gate", "risk_gate"}:
                count, last_activity = engine_counts(
                    self._ledger_paths(),
                    "SELECT COUNT(*) count,MAX(created_at_utc) last_activity_at FROM shadow_decision_ledger_v1",
                )
                state = "AVAILABLE" if count else "UNAVAILABLE"
            elif engine_id == "outcome_observer":
                count, last_activity = engine_counts(
                    tuple(self._campaign_outcome_paths().values()) or (self._outcome_path,),
                    "SELECT COUNT(*) count,MAX(recorded_at_utc) last_activity_at FROM outcome_observation_v1",
                )
                state = "AVAILABLE" if count else "UNAVAILABLE"
            elif engine_id == "calibration_readiness":
                readiness = self.readiness(); state = readiness.get("status", "UNAVAILABLE")
                count = readiness.get("blocker_count")
            if run_status in {"CLOSED", "HISTORICAL"} and state in {"RUNNING", "STOPPED"}:
                state = f"STOPPED · RUN {run_status}"
            engine_payloads.append({
                "engine_id": engine_id, "name": display_names[engine_id],
                "state": state, "last_activity_at": last_activity,
                "count": count, "provider": provider,
                "dependencies": list(dependencies), "latency_seconds": latency_seconds,
            })
        migration_state, migration_last, migration_count = evidence_engine("migration")
        return {
            "schema_version": SCHEMA, "run_id": self.run_id,
            "status": "AVAILABLE" if any(
                item["state"] not in {"UNAVAILABLE", "DISABLED", "MISSING"}
                for item in engine_payloads
            ) else "UNAVAILABLE",
            "engines": engine_payloads,
            "dependencies": [{"engine_id": engine_id, "depends_on": list(deps)} for engine_id, deps in ENGINE_DEPENDENCIES],
            "migration_evidence": {"status": migration_state, "count": migration_count,
                                   "last_activity_at": migration_last,
                                   "message": (
                                       "MIGRATION EVIDENCE UNAVAILABLE" if migration_count is None
                                       else "NO MIGRATION EVIDENCE" if migration_count == 0 or migration_state == "MISSING"
                                       else None)},
        }

    def decisions(self) -> dict[str, Any]:
        readiness = self.readiness()
        ledger_rows = self._ledger_sample(500)
        rows = ledger_rows or []
        reasons: Counter[str] = Counter()
        for row in rows:
            try:
                content = json.loads(row["content_json"])
                reasons.update(_nested(content, "meta", "decision_reason_codes", default=[]))
                reasons.update(_nested(content, "meta", "risk_reflex_codes", default=[]))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
        return {"schema_version": SCHEMA, "run_id": self.run_id,
                "decision": readiness.get("decision", {"status": "UNAVAILABLE"}),
                "risk": readiness.get("risk", {"status": "UNAVAILABLE"}),
                "top_reason_codes": [{"code": code, "count": count} for code, count in sorted(reasons.items(), key=lambda item: (-item[1], item[0]))[:12]],
                "reason_sample_size": len(rows) if ledger_rows is not None else None}

    def outcomes(self) -> dict[str, Any]:
        paths = self._campaign_outcome_paths()
        if paths:
            return self._file_cached(
                "capture_outcomes", paths.values(), lambda: self._capture_outcomes(paths),
            )
        readiness = self.readiness()
        coverage = _nested(readiness, "outcome", "coverage", default={})
        return {"schema_version": SCHEMA, "run_id": self.run_id, "status": "AVAILABLE" if coverage else "UNAVAILABLE", "horizons": {str(h): coverage.get(str(h), {"status": "UNAVAILABLE"}) for h in HORIZONS}, "not_pnl": True}

    def _capture_outcomes(self, paths: Mapping[str, Path]) -> dict[str, Any]:
        by_horizon: dict[str, dict[str, Any]] = {str(h): {} for h in HORIZONS}
        for chain, path in paths.items():
            # The task points to the current observation after a late repair.
            rows = self._all_or_none(path, """
                SELECT t.horizon_seconds,COALESCE(o.status,t.state) status,COUNT(*) count
                FROM outcome_observation_task_v1 t LEFT JOIN outcome_observation_v1 o
                  ON o.observation_id=t.last_observation_id
                GROUP BY t.horizon_seconds,COALESCE(o.status,t.state)
            """)
            counts: dict[str, dict[str, int]] = {}
            for row in rows or []:
                counts.setdefault(str(row["horizon_seconds"]), {})[row["status"]] = row["count"]
            for horizon in by_horizon:
                by_horizon[horizon][chain] = counts.get(horizon)

        def summary(counts: Mapping[str, int] | None) -> dict[str, Any]:
            total = sum(counts.values()) if counts else None
            covered = (counts.get("COMPLETE", 0) + counts.get("PARTIAL", 0)) if counts else None
            return {"status": "AVAILABLE" if covered else "MISSING",
                    "counts": counts, "count": total,
                    "coverage_ratio": covered / total if total else None}

        horizons = {}
        for horizon, by_chain in by_horizon.items():
            combined: Counter[str] = Counter()
            for counts in by_chain.values():
                combined.update(counts or {})
            complete = all(counts is not None for counts in by_chain.values())
            aggregate = summary(combined if complete else None)
            if combined and not complete:
                aggregate["status"] = "PARTIAL"
            horizons[horizon] = {**aggregate, "chains": {
                chain: summary(counts) for chain, counts in by_chain.items()
            }}
        states = {value["status"] for value in horizons.values()}
        return {"schema_version": SCHEMA, "run_id": self.run_id, "not_pnl": True,
                "status": next(state for state in ("AVAILABLE", "PARTIAL", "MISSING") if state in states),
                "horizons": horizons}

    def _runtime_counts(self, path: Path | None = None) -> dict[str, int] | None:
        """Per-state counts; ``None`` when the runtime store is unavailable."""
        connection = self._connect(path or self._runtime_path)
        if connection is None:
            return None
        try:
            has_tallies = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                ("shadow_decision_runtime_queue_counts_v1",),
            ).fetchone() is not None
            if has_tallies:
                query = """SELECT state, SUM(item_count) AS count
                           FROM shadow_decision_runtime_queue_counts_v1
                           WHERE item_count>0 GROUP BY state"""
            else:
                query = "SELECT state, COUNT(*) AS count FROM shadow_decision_runtime_item_v1 GROUP BY state"
            return {str(row["state"]): int(row["count"]) for row in connection.execute(query)}
        except sqlite3.Error:
            _note_read_failure()
            return None
        finally:
            connection.close()

    def _status_heavy_metrics(self) -> dict[str, Any]:
        """SQLite metrics shared across requests for one source version."""
        def count(path: Path, query: str) -> dict[str, Any] | None:
            row = self._one(path, query)
            return {"count": row["count"]} if row else None
        frontier = self._one(
            self._runtime_path,
            "SELECT * FROM shadow_decision_publication_frontier_v1 WHERE singleton=1",
        )
        runtimes = [self._runtime_counts(path) for path in self._runtime_paths()]
        runtime_counts: Counter[str] = Counter()
        for runtime in runtimes:
            runtime_counts.update(runtime or {})
        ledgers = [count(path, "SELECT COUNT(*) AS count FROM shadow_decision_ledger_v1")
                   for path in self._ledger_paths()]
        return {
            "runtime_counts": runtime_counts if all(runtime is not None for runtime in runtimes) else None,
            "frontier": dict(frontier) if frontier else None,
            "market_count": count(self._market_path, "SELECT COUNT(*) AS count FROM shadow_v1_observations"),
            "fused_count": count(self._market_path, "SELECT COUNT(*) AS count FROM fused_v1_snapshots"),
            "ledger_count": {"count": sum(row["count"] for row in ledgers if row is not None)}
            if all(row is not None for row in ledgers) else None,
        }

    def _campaign_component_view(self, run_status: str) -> dict[str, Any]:
        """Read component evidence from the market supervisor and campaign manager."""
        root = self.paths.campaign
        lifecycle = _read_json(root / "lifecycle.json") or {}
        state = str(lifecycle.get("state", "")).upper()
        manager = _read_json(root / "process/manager.json") or {}
        heartbeat = _read_json(root / "reports/heartbeat.json") or {}
        market = self.paths.orchestration.with_name(root.name)
        supervisor = _read_json(market / "shadow_supervisor.json") or {}
        supervisor_state = str(supervisor.get("state", "")).upper()
        contract = _read_json(root / "contract.json") or {}
        policy = _mapping(contract.get("policy"))
        interval = _real_number(policy.get("cycle_interval_seconds"))
        last = _read_last_jsonl_record_v1(root / "reports/cycle-profile.jsonl", kind="cycle")
        now = _utc_now()

        def recent(value: Any) -> bool:
            if interval is None or interval <= 0:
                return False
            parsed = _parse_utc(value)
            if parsed is None:
                return False
            age = (now - parsed).total_seconds()
            return -CAMPAIGN_CLOCK_SKEW_SECONDS <= age <= CAMPAIGN_FRESHNESS_FACTOR * interval

        live = (
            state in {"RUNNING", "DEGRADED"}
            and _pid_matches_v1(manager.get("pid"), manager.get("process_create_time"))
            and heartbeat.get("pid", manager.get("pid")) == manager.get("pid")
            and heartbeat.get("process_create_time", manager.get("process_create_time")) == manager.get("process_create_time")
            and recent(heartbeat.get("last_cycle_completed_utc"))
        )
        if (last is None or last.get("pid") != manager.get("pid")
                or last.get("outcome") != "ok" or not recent(last.get("t1"))):
            last = {}
        chains = self._campaign_chains()
        detail = _mapping(last.get("detail"))
        chain_detail = _mapping(detail.get("chains"))
        cursors = _mapping(heartbeat.get("cursors"))

        def chain_view(chain: str, key: str) -> Mapping[str, Any]:
            return _mapping(_mapping(chain_detail.get(chain)).get(key))

        def derive(name: str) -> str:
            if name == "market" and supervisor_state in {"FAILED", "STOPPING", "STOPPED"}:
                return supervisor_state
            if not live or not chains:
                return "UNAVAILABLE"
            if name == "market":
                return "RUNNING" if (
                    supervisor_state == "RUNNING"
                    and recent(supervisor.get("last_heartbeat_utc"))
                    and _pid_matches_v1(supervisor.get("supervisor_pid"), supervisor.get("process_create_time"))
                ) else "UNAVAILABLE"
            statuses = []
            for chain in chains:
                cursor = _mapping(cursors.get(chain))
                if name == "intake":
                    view = chain_view(chain, "intake")
                    statuses.append("DEGRADED" if view.get("intake_paused") is True else
                                    "RUNNING" if view or type(cursor.get("frontier_generation")) is int
                                    else "UNAVAILABLE")
                elif name == "runtime":
                    view = chain_view(chain, "runtime")
                    failures = view.get("failures")
                    statuses.append("DEGRADED" if type(failures) is int and failures > 0 else
                                    "RUNNING" if view or type(cursor.get("evaluations_total")) is int
                                    else "UNAVAILABLE")
                else:  # collector
                    statuses.append("RUNNING" if chain_view(chain, "capture") or
                                    type(cursor.get("capture_cursor_sequence")) is int else "UNAVAILABLE")
            for worst in ("UNAVAILABLE", "DEGRADED"):
                if worst in statuses:
                    return worst
            return "RUNNING"

        components = []
        derived: dict[str, str] = {}
        for name, _registry_name in CAMPAIGN_COMPONENTS:
            if state == "CLOSED":
                component_status = "STOPPED"
            else:
                component_status = derive(name)
            derived[name] = component_status
            display_status = (
                f"STOPPED · RUN {run_status}"
                if component_status == "STOPPED" and run_status in {"CLOSED", "HISTORICAL"}
                else component_status
            )
            failures = None
            if name == "runtime" and live:
                counts = [_mapping(chain_view(chain, "runtime")).get("failures") for chain in chains]
                failures = sum(item for item in counts if isinstance(item, int) and not isinstance(item, bool)) if counts and all(
                    isinstance(item, int) and not isinstance(item, bool) for item in counts) else None
            components.append({
                "name": name, "status": component_status, "display_status": display_status,
                "last_update": (
                    supervisor.get("last_heartbeat_utc") if name == "market" and state != "CLOSED"
                    else heartbeat.get("last_cycle_completed_utc") if live else lifecycle.get("updated_at_utc")
                ),
                "failures": failures, "lag": None,
            })
        if state == "CLOSED":
            system_status = "STOPPED"
        elif "FAILED" in derived.values():
            system_status = "FAILED"
        elif state in {"RUNNING", "DEGRADED"} and (
            (root / REFERENCE_FAILURE_MARKER).exists()
            or ("market_originals_version" in policy and (root / ORIGINALS_REJECTION_MARKER).exists())
        ):
            system_status = "DEGRADED"
        elif live:
            system_status = "RUNNING" if state == "RUNNING" and all(
                value == "RUNNING" for value in derived.values()) else "DEGRADED"
        else:
            system_status = "UNAVAILABLE"
        return {
            "components": components,
            "system_status": system_status,
            "runtime_state": derived.get("runtime", "UNAVAILABLE"),
        }

    def _admitted_token_watch(self) -> dict[str, Any]:
        root = self.paths.campaign
        contract = _read_json(root / "contract.json") or {}
        policy = contract.get("policy")
        if not isinstance(policy, dict):
            return {"status": "UNAVAILABLE"}
        if "admitted_token_watch" not in policy:
            return {"status": "DISABLED"}
        watch_provider = _mapping(policy["admitted_token_watch"]).get("provider")
        if watch_provider not in ("synthetic-fixture", "coingecko-demo"):
            return {"status": "UNAVAILABLE"}

        report = _read_json(root / "reports/admitted-token-watch.json")
        if report is None:
            return {"status": "AWAITING_REPORT", "provider": watch_provider}
        published_at = _parse_utc(report.get("as_of_utc"))
        if report.get("provider") != watch_provider or published_at is None:
            return {"status": "UNAVAILABLE"}
        summary = {
            "status": "REPORTED",
            "provider": watch_provider,
            "as_of_utc": _canonical_utc(published_at),
        }
        for key in ("covered_horizons_60s", "covered_horizons_120s", "outstanding_horizons", "requests_reserved_total"):
            count = report.get(key)
            summary[key] = count if type(count) is int and count >= 0 else None
        return summary

    def _admitted_watch_provider(self) -> dict[str, Any] | None:
        watch = self._admitted_token_watch()
        if watch.get("provider") != "coingecko-demo":
            return None
        report = _read_json(self.paths.campaign / "reports/admitted-token-watch.json") or {}
        last = _mapping(report.get("last_request"))
        observation = _mapping(report.get("last_observation"))
        metrics = self._one(self._feature_evidence_path, """
            SELECT COUNT(CASE WHEN status IN ('RECEIVED','FAILED','RATE_LIMITED','DISCARDED') THEN 1 END) requests,
                   COUNT(CASE WHEN status='RECEIVED' THEN 1 END) successes,
                   COUNT(CASE WHEN status IN ('FAILED','RATE_LIMITED','DISCARDED') THEN 1 END) failures,
                   COUNT(CASE WHEN status='RATE_LIMITED' THEN 1 END) rate_limits,
                   MAX(CASE WHEN status='RECEIVED' THEN finished_at END) last_success_at_utc
            FROM admitted_watch_request_v1
        """)
        status = watch["status"]
        if status == "REPORTED":
            status = {"RECEIVED": "AVAILABLE", "FAILED": "DEGRADED", "RATE_LIMITED": "DEGRADED"}.get(
                last.get("status"), "IDLE",
            )
        return {"provider_name": watch["provider"], "status": status,
                "requests": None,
                "rate_limits": None, "successes": None, "failures": None,
                **(dict(metrics) if metrics is not None else {}),
                "covered_horizons_60s": watch.get("covered_horizons_60s"),
                "covered_horizons_120s": watch.get("covered_horizons_120s"),
                "requests_reserved_total": watch.get("requests_reserved_total"),
                "last_observation_at_utc": observation.get("source_observed_at_utc"),
                "last_429_at_utc": report.get("last_429_at_utc"),
                "updated_at_utc": watch.get("as_of_utc")}

    def admissions(
        self, limit: int = 50, *, offset: int = 0, chain: str | None = None, state: str | None = None,
    ) -> dict[str, Any]:
        chains = {}
        rows = []
        for name in self._campaign_chains() if self.is_provenance_v1 else ():
            if chain is not None and name != chain:
                continue
            batch = self._all_or_none(self._bridge_path(name), f"""
                WITH admitted AS (
                    SELECT sequence,token_address,available_at_utc,payload_json,
                           {_ADMISSION_STATE_SQL} AS market_state,
                           ROW_NUMBER() OVER (
                               PARTITION BY token_address, json_extract(payload_json,'$.network')
                               ORDER BY event_at_utc DESC, sequence DESC
                           ) AS ordinal
                    FROM decision_intake_admission_v1
                    WHERE source_name='FUSED_SNAPSHOTS'
                      AND json_extract(payload_json,'$.verdict.state')='ADMITTED'
                )
                SELECT sequence,token_address,available_at_utc,payload_json,market_state FROM admitted
                WHERE ordinal=1 AND (? IS NULL OR market_state=?)
                ORDER BY available_at_utc DESC,sequence DESC LIMIT ?
            """, (state, state, offset + limit + 1))
            chains[name] = "AVAILABLE" if batch is not None else "UNAVAILABLE"
            rows.extend((name, row) for row in batch or [])
        rows.sort(key=lambda item: (item[1]["available_at_utc"], item[0], item[1]["sequence"]), reverse=True)
        page = rows[offset:offset + limit]
        identities = self._token_identity_index(recent_only=True) if page else {}
        admissions = []
        for name, row in page:
            data = _json_object(row["payload_json"])
            verdict = _mapping(data.get("verdict"))
            facts = _mapping(verdict.get("market_facts"))
            supply = _mapping(_mapping(facts.get("fdv_usd")).get("supply"))
            address = row["token_address"]
            admissions.append({
                "chain": name, "network": data.get("network"), "address": address,
                "token": abbreviate_address(name, address),
                "symbol": identities.get(_identity_key(address), {}).get("symbol"),
                "admitted_at_utc": row["available_at_utc"],
                "market_snapshot_id": data.get("market_snapshot_id"),
                "reason_code": verdict.get("reason"),
                **{field: verdict[field] for field in ("launch_curve_policy", "venue_class", "venue",
                                                       "venue_observation_id", "market_state_evidence")
                   if field in verdict},
                "market_state": row["market_state"],
                "venue": verdict.get("venue") or _mapping(facts.get("liquidity_usd")).get("venue"),
                "fdv_supply_observed_at_utc": supply.get("observed_at_utc"),
                **_admission_market(facts),
            })
        states = set(chains.values())
        status = "PARTIAL" if len(states) > 1 else next(iter(states), "UNAVAILABLE")
        return {"schema_version": SCHEMA, "run_id": self.run_id, "status": status,
                "admissions": admissions, "chains": chains, "has_more": len(rows) > offset + limit}

    def _candidate_count_rows(self, path: Path) -> list[dict[str, Any]] | None:
        market_state = _admission_state_sql(
            "json_extract(a.payload_json,'$.market_state')",
            "NULL",
            "json_extract(a.payload_json,'$.fields.liquidity_usd.venue')",
        )
        # Count events and unique identities from one snapshot. The first
        # recorded admission and discard per bucket assign the state and
        # primary reason even when a token has several different receipts.
        rows = self._all_or_none(path, f"""
            WITH events AS MATERIALIZED (
                SELECT sequence,
                       CASE WHEN lower(chain) IN ('sol','solana:mainnet') THEN 'solana' ELSE lower(chain) END AS chain,
                       substr(recorded_at,1,13) || ':00:00Z' AS utc_hour,
                       CASE WHEN lower(substr(trim(token),1,2))='0x' THEN lower(trim(token))
                            ELSE NULLIF(trim(token),'') END AS token,
                       stage,decision,reason
                FROM candidate_events
            ), bucketed AS (
                SELECT NULL AS hour,chain,token,stage,decision,sequence FROM events WHERE token IS NOT NULL
                UNION ALL
                SELECT utc_hour,chain,token,stage,decision,sequence FROM events WHERE token IS NOT NULL
            ), per_token AS (
                SELECT hour,chain,token,MAX(stage='discovery') AS discovered,
                       MAX(stage='acquisition' AND decision='SELECTED') AS candidate,
                       MIN(CASE WHEN stage='admission' AND decision='ADMITTED' THEN sequence END) AS admission,
                       MIN(CASE WHEN decision IN ('DISCARDED','FILTERED') THEN sequence END) AS discard
                FROM bucketed GROUP BY hour,chain,token
            )
            SELECT 0 AS is_unique,utc_hour AS hour,chain,stage,decision,reason,COUNT(*) AS events,
                   NULL AS discovered,NULL AS candidates,NULL AS admitted,NULL AS discarded,NULL AS market_state
            FROM events GROUP BY utc_hour,chain,stage,decision,reason
            UNION ALL
            SELECT 1,t.hour,t.chain,NULL,NULL,
                   CASE WHEN t.discard IS NOT NULL THEN COALESCE(NULLIF(d.reason,''),'UNSPECIFIED') END,
                   NULL,SUM(discovered),SUM(candidate),COUNT(t.admission),COUNT(t.discard),
                   CASE WHEN t.admission IS NOT NULL AND json_valid(a.payload_json) THEN {market_state}
                        WHEN t.admission IS NOT NULL THEN 'unknown' END
            FROM per_token t
            LEFT JOIN candidate_events a ON a.sequence=t.admission
            LEFT JOIN candidate_events d ON d.sequence=t.discard
            GROUP BY 2,3,6,12
            ORDER BY is_unique,hour,chain,stage,decision,reason,market_state
        """)
        return None if rows is None else [dict(row) for row in rows]

    def candidate_register(self) -> dict[str, Any]:
        root = self.paths.campaign
        path = root / REGISTER_FILENAME
        rows = (self._file_cached("candidate_counts", (path,), lambda: self._candidate_count_rows(path))
                if self.is_provenance_v1 else None)
        report = _mapping((_read_json(root / "reports/final-report.json") or {}).get("candidate_register"))
        dropped = 0
        receipt_error = False
        try:
            for receipt in path.with_suffix(".drops").glob("*.json"):
                count = (_read_json(receipt) or {}).get("dropped_writes")
                if type(count) is int and count > 0:
                    dropped += count
                else:
                    receipt_error = True
        except OSError:
            receipt_error = True
        reported_drops = report.get("dropped_writes")
        if type(reported_drops) is int and reported_drops >= 0:
            dropped = max(dropped, reported_drops)
        complete = (
            rows is not None and report.get("status") == "COMPLETE" and report.get("sync_complete") is True
            and type(reported_drops) is int and reported_drops == 0 and not dropped
            and not receipt_error and report.get("receipt_errors") == []
            and self._lifecycle_state(_read_json(root / "lifecycle.json") or {}) == "CLOSED"
        )

        def empty() -> dict[str, Any]:
            return {"discovered": 0, "candidates": 0, "admitted": 0, "discarded_by_reason": {},
                    "unique_tokens": {"discovered": 0, "candidates": 0, "admitted": 0,
                                      "admitted_by_state": {}, "discarded_by_primary_reason": {}}}

        chains = {chain: empty() for chain in self._campaign_chains()} if rows is not None else {}
        hours: dict[str, dict[str, Any]] = {}
        for row in rows or []:
            chain = row["chain"]
            totals = chains.setdefault(chain, empty())
            if row["is_unique"]:
                scope = chains if row["hour"] is None else hours[row["hour"]]
                counts = scope[chain]["unique_tokens"]
                for field in ("discovered", "candidates", "admitted"):
                    counts[field] += row[field]
                for field, key, count in (("admitted_by_state", row["market_state"], row["admitted"]),
                                          ("discarded_by_primary_reason", row["reason"], row["discarded"])):
                    if key is not None:
                        counts[field][key] = counts[field].get(key, 0) + count
                continue
            stage, decision, count = row["stage"], row["decision"], row["events"]
            hourly = hours.setdefault(row["hour"], {}).setdefault(chain, empty())
            for bucket in (totals, hourly):
                if stage == "discovery":
                    bucket["discovered"] += count
                if stage == "acquisition" and decision == "SELECTED":
                    bucket["candidates"] += count
                if stage == "admission" and decision == "ADMITTED":
                    bucket["admitted"] += count
                if decision in {"DISCARDED", "FILTERED"}:
                    reason = row["reason"] or "UNSPECIFIED"
                    reasons = bucket["discarded_by_reason"]
                    reasons[reason] = reasons.get(reason, 0) + count
        return {"schema_version": SCHEMA, "run_id": self.run_id,
                "status": "COMPLETE" if complete else "INCOMPLETE",
                "data_status": "AVAILABLE" if rows is not None else "UNAVAILABLE",
                "dropped_writes": dropped if rows is not None or dropped or reported_drops == 0 else None,
                "chains": chains, "hours": hours}

    def _campaign_observation_cutoff(self, lifecycle: Mapping[str, Any], terminal: bool) -> datetime | None:
        if not terminal:
            return _utc_now()
        root = self.paths.campaign
        seal = _read_json(root / "reports/stop-seal.json") or {}
        classification = _read_json(root / "classification.json") or {}
        return (_parse_utc(seal.get("cutoff_utc"))
                or _parse_utc(classification.get("classified_at_utc"))
                or _parse_utc(lifecycle.get("updated_at_utc")))

    def _discard_sample_strata(self, excluded: set[str], at: str) -> dict[str, Any]:
        draws = self._all_or_none(self.paths.campaign / REGISTER_FILENAME, """
            SELECT token,market_state,age_band,fdv_band,reason_class,probability_ppm,selected
            FROM discard_sample_draws WHERE decision_at<=?
        """, (at,))
        if draws is None:
            return {"status": "UNAVAILABLE", "strata": []}
        strata = {}
        for row in draws:
            key = tuple(row[field] for field in ("market_state", "age_band", "fdv_band", "reason_class", "probability_ppm"))
            market, age, fdv, reason, ppm = key
            group = strata.setdefault(key, {
                "market_state": market, "age_band": age, "fdv_band": fdv, "reason_class": reason,
                "inclusion_probability": ppm / discard_sample.SCALE,
                "inverse_probability_weight": discard_sample.SCALE / ppm if ppm else None,
                "seen": 0, "drawn": 0, "sampled": 0, "excluded": 0,
            })
            removed = row["token"] in excluded
            group["seen"] += 1
            group["drawn"] += row["selected"]
            group["sampled"] += row["selected"] and not removed
            group["excluded"] += removed
        return {"status": "AVAILABLE", "strata": [strata[key] for key in sorted(strata)]}

    def _closed_liquidity(self, at: str | None) -> dict[str, Any]:
        root = self.paths.campaign
        policy = (_read_json(root / "contract.json") or {}).get("policy")
        if not isinstance(policy, dict) or policy.get("liquidity_adjudication") is not True:
            return {}
        coverage = _read_json(root / "reports/reference-coverage.json") or {}
        final = _read_json(root / "reports/final-report.json") or {}
        if (not at or coverage.get("status") != "COMPLETE" or coverage.get("cutoff_utc") != at
                or not coverage.get("rows") or not diagnostics.complete(coverage, policy)
                or (policy.get("close_certification") and
                    final.get("reference_coverage_digest") != canonical_digest(coverage))):
            return {"liquidity_diagnostics": {"status": "UNAVAILABLE"}}
        # Send only summary cells. Keep mint-level observations in the close artifact.
        return {"liquidity_diagnostics": {
            "status": "COMPLETE", "follow_up_seconds": coverage[diagnostics.FROZEN_KEY],
            "rows": [{key: row[key] for key in ("chain", "cohort", "horizon_minutes",
                      "liquidity_by_universe", diagnostics.SCENARIO, diagnostics.OTHER_SCENARIO)}
                     for row in coverage["rows"]],
        }}

    def outcome_reference(self) -> dict[str, Any]:
        root = self.paths.campaign
        lifecycle = _read_json(root / "lifecycle.json") or {}
        state = self._lifecycle_state(lifecycle)
        terminal = state in (TERMINAL_CAMPAIGN_STATES | NON_RESUMABLE_CLASSIFICATIONS)
        at = _canonical_utc(self._campaign_observation_cutoff(lifecycle, terminal))
        reference = root / "outcome-reference.sqlite3"
        readable = self.is_provenance_v1 and at is not None
        has_sample = readable and self._one(reference, """
            SELECT 1 FROM sqlite_master WHERE type='table' AND name='discard_sample_published'
        """) is not None
        # The published sample view requires both marks. Start from points to
        # include eligible pairs with pending or missing marks, applying the
        # same cohort and publication exclusions.
        exclusions = """
            WITH exclusions(token) AS (
                SELECT token FROM cohorts WHERE kind IN ('admitted','decided')
                UNION SELECT token FROM discard_sample_published
            )
        """ if has_sample else ""
        sample_clause = """
            OR (p.kind=? AND NOT EXISTS (SELECT 1 FROM exclusions x WHERE x.token=p.token))
        """ if has_sample else ""
        exclusion_rows = "UNION ALL SELECT NULL,NULL,NULL,NULL,token FROM exclusions" if has_sample else ""
        parameters = (terminal, at, terminal, at, at)
        if has_sample:
            parameters += (discard_sample.PROVISIONAL,)
        rows = self._all_or_none(reference, f"""
            {exclusions}
            SELECT p.point,p.kind,CASE
                WHEN e.reason='AVAILABLE' AND m.reason='AVAILABLE' THEN NULL
                WHEN e.reason IS NULL THEN 'ENTRY_' || CASE
                    WHEN NOT ? AND ep.expires>=? THEN 'PENDING' ELSE 'UNRECORDED' END
                WHEN e.reason!='AVAILABLE' THEN 'ENTRY_' || e.reason
                WHEN m.reason IS NULL THEN 'EXIT_' || CASE
                    WHEN NOT ? AND p.expires>=? THEN 'PENDING' ELSE 'UNRECORDED' END
                ELSE 'EXIT_' || m.reason END AS cause,COUNT(*) AS count,NULL AS excluded_token
            FROM points p
            LEFT JOIN points ep ON ep.kind=p.kind AND ep.token=p.token AND ep.point='entry'
            LEFT JOIN marks e ON e.kind=p.kind AND e.token=p.token AND e.point='entry'
            LEFT JOIN marks m ON m.kind=p.kind AND m.token=p.token AND m.point=p.point
            WHERE p.point IN ('exit_300','exit_600','exit_1800','exit_3600') AND p.due<=?
              AND (p.kind IN ('admitted','decided') {sample_clause})
            GROUP BY p.point,p.kind,cause
            {exclusion_rows}
            ORDER BY 1,2,3
        """, parameters) if readable else None
        kinds = ("admitted", "decided", discard_sample.COHORT) if has_sample else ("admitted", "decided")
        horizons = {
            str(horizon): {
                kind: {"eligible": 0, "evaluable": 0, "missing_by_cause": {}}
                for kind in kinds
            } for horizon in HORIZONS
        } if rows is not None else {}
        excluded = set()
        for row in rows or []:
            if row["point"] is None:
                excluded.add(row["excluded_token"])
                continue
            kind = discard_sample.COHORT if row["kind"] == discard_sample.PROVISIONAL else row["kind"]
            counts = horizons[row["point"].removeprefix("exit_")][kind]
            counts["eligible"] += row["count"]
            if row["cause"] is None:
                counts["evaluable"] += row["count"]
            else:
                counts["missing_by_cause"][row["cause"]] = row["count"]
        return {"schema_version": SCHEMA, "run_id": self.run_id,
                "status": "AVAILABLE" if rows is not None else "UNAVAILABLE",
                "as_of_utc": at, "chains": ["solana"], "horizons": horizons,
                **(self._closed_liquidity(at) if state == "CLOSED" and self.is_provenance_v1 else {}),
                **({"discard_sample": self._discard_sample_strata(excluded, at)}
                   if has_sample and rows is not None else {})}

    def cycle_profile(self) -> dict[str, Any]:
        path = self.paths.campaign / "reports/cycle-profile.jsonl"
        records = {kind: _read_last_jsonl_record_v1(path, kind=kind) if self.is_provenance_v1 else None
                   for kind in ("cycle", "checkpoint")}
        return {"schema_version": SCHEMA, "run_id": self.run_id,
                "status": "AVAILABLE" if any(records.values()) else "UNAVAILABLE", **records}

    def _solana_admission_summary(self, lifecycle: Mapping[str, Any]) -> dict[str, Any]:
        contract = _read_json(self.paths.campaign / "contract.json") or {}
        start = _parse_utc(contract.get("created_at_utc"))
        duration = _real_number(contract.get("planned_duration_seconds"))
        terminal = self._lifecycle_state(lifecycle) in (TERMINAL_CAMPAIGN_STATES | NON_RESUMABLE_CLASSIFICATIONS)
        cutoff = self._campaign_observation_cutoff(lifecycle, terminal)
        if "solana" not in self._campaign_chains() or start is None or cutoff is None or not duration or duration < 0:
            return {"status": "UNAVAILABLE"}

        bridge = self._bridge_path("solana")

        def first_admissions() -> list[tuple[str, str]] | None:
            rows = self._all_or_none(bridge, f"""
                WITH admitted AS (
                    SELECT sequence,
                           ROW_NUMBER() OVER (PARTITION BY token_address ORDER BY available_at_utc,sequence) AS ordinal
                    FROM decision_intake_admission_v1
                    WHERE source_name='FUSED_SNAPSHOTS'
                      AND json_extract(payload_json,'$.verdict.state')='ADMITTED'
                )
                SELECT a.available_at_utc,{_ADMISSION_STATE_SQL} AS market_state
                FROM admitted JOIN decision_intake_admission_v1 a USING (sequence) WHERE ordinal=1
            """)
            return [(row["available_at_utc"], row["market_state"]) for row in rows] if rows is not None else None

        first = self._file_cached("solana_first_admissions", (bridge,), first_admissions)
        if first is None:
            return {"status": "UNAVAILABLE"}

        # Half-open hours measured from the campaign start. The current
        # partial hour is visible and the average uses only complete hours.
        elapsed = max(0, min((cutoff - start).total_seconds(), duration))
        end = start + timedelta(seconds=elapsed)
        hours = []
        for index in range(math.ceil(elapsed / 3600)):
            from_utc = start + timedelta(hours=index)
            to_utc = from_utc + timedelta(hours=1)
            hours.append({
                "hour": index + 1, "start_utc": _canonical_utc(from_utc),
                "end_utc": _canonical_utc(min(to_utc, end)), "complete": to_utc <= end,
                "unique_tokens": 0, "by_state": dict.fromkeys(ADMISSION_MARKET_STATES, 0),
            })
        for at, market_state in first:
            admitted_at = _parse_utc(at)
            if admitted_at is not None and start <= admitted_at < end:
                index = (admitted_at - start) // timedelta(hours=1)
                hours[index]["unique_tokens"] += 1
                hours[index]["by_state"][market_state] += 1
        complete = [hour["unique_tokens"] for hour in hours if hour["complete"]]
        return {"status": "AVAILABLE", "as_of_utc": _canonical_utc(end), "hours": hours,
                "average_unique_tokens_per_full_hour": sum(complete) / len(complete) if complete else None}

    def status(self) -> dict[str, Any]:
        registry = _read_json(self.paths.orchestration / "process/process-registry.json") or {}
        finalization = _read_json(self.paths.orchestration / "reports/finalization.json") or {}
        convergence = _mapping(finalization.get("decision_convergence"))
        scope = self._campaign_chains()
        replay_status = convergence.get("replay_status")
        run_record = self._current_run_record()
        run_status = str(run_record.get("status", "UNKNOWN"))
        if scope == ("solana",):
            replay = _read_json(self.paths.campaign / "reports/replay.json") or {}
            chains = _mapping(replay.get("chains"))
            if run_status == "CLOSED":
                replay_status = "INCOMPLETE"
            if replay.get("campaign_id") == self.run_id and set(chains) == set(scope):
                chain_status = _mapping(chains["solana"]).get("status")
                if isinstance(chain_status, str) and chain_status == replay.get("status"):
                    replay_status = chain_status
        heavy = self._file_cached(
            "status_counts",
            (self._market_path, *self._ledger_paths(), *self._runtime_paths()),
            self._status_heavy_metrics,
        )
        runtime_counts = heavy["runtime_counts"]  # None: runtime store unavailable
        frontier = heavy["frontier"]
        readiness = self.readiness(); providers = self.providers()
        # The campaign manager writes no process registry: without one, a
        # calibration campaign's components are derived from its own JSON files.
        campaign_view = None
        if not (self.paths.orchestration / "process/process-registry.json").is_file() and (
            self.paths.campaign / "lifecycle.json"
        ).is_file():
            campaign_view = self._campaign_component_view(run_status)
        components = []
        if campaign_view is not None:
            components = list(campaign_view["components"])
        else:
            for name in ("market_producer", "intake", "decision_runtime", "collector"):
                latest = _last_mapping(_nested(registry, "components", name))
                component_status = _status(latest.get("status"))
                display_status = (
                    f"STOPPED · RUN {run_status}"
                    if component_status == "STOPPED" and run_status in {"CLOSED", "HISTORICAL"}
                    else component_status
                )
                components.append({"name": name.replace("_producer", "").replace("decision_", ""), "status": component_status, "display_status": display_status, "last_update": latest.get("actual_stop_utc") or latest.get("start_utc"), "failures": (1 if latest.get("exit_code") not in (None, 0) else 0) if latest else None, "lag": None})
        durable_triggers = _real_number(convergence.get("durable_trigger_count"))
        ledger_entries = _real_number(convergence.get("ledger_entry_count"))
        ledger_lag = (
            int(durable_triggers) - int(ledger_entries)
            if durable_triggers is not None and ledger_entries is not None else None
        )
        broken_links = _real_number(convergence.get("broken_links"))
        components.extend([
            {"name": "ledger", "status": _status(convergence.get("ledger_verification")), "last_update": finalization.get("finished_at_utc"), "failures": int(broken_links) if broken_links is not None else None, "lag": ledger_lag},
            {"name": "replay", "status": _status(replay_status), "last_update": finalization.get("finished_at_utc"), "failures": 0 if replay_status == "MATCH" else None, "lag": None},
        ])
        market_count = heavy["market_count"]
        fused_count = heavy["fused_count"]
        ledger_count = heavy["ledger_count"]
        counts: dict[str, int | None] = {
            "market_observations": int(market_count["count"]) if market_count else None,
            "fused_snapshots": int(fused_count["count"]) if fused_count else None,
            "decisions": int(ledger_count["count"]) if ledger_count else None,
            "failed": runtime_counts.get("FAILED", 0) if runtime_counts is not None else None,
            "pending": (
                sum(value for key, value in runtime_counts.items()
                    if key not in {"LEDGER_COMMITTED", "COMPLETE", "EXPIRED", "NOT_ADMITTED_LOAD"})
                if runtime_counts is not None else None
            ),
        }
        # null + UNAVAILABLE = source absent / unreadable / not opened by policy;
        # 0 + AVAILABLE = the store was read and counted zero.
        counts_availability = {
            name: "UNAVAILABLE" if value is None else "AVAILABLE" for name, value in counts.items()
        }
        runtime_state = _last_mapping(
            _nested(registry, "components", "decision_runtime"),
        ).get("status")
        provenance = {}
        if self.is_provenance_v1:
            root = self.paths.campaign
            lifecycle = _read_json(root / "lifecycle.json") or {}
            close = _read_json(root / "reports/finalization.json") or {}
            proof = _read_json(root / "reports/evidence-prefix.json") or {}
            from m3m3.campaign.close_certification_v1 import status_fields

            certification = status_fields(root, _read_json(root / "contract.json") or {}, lifecycle, scope)
            provenance = {
                **certification,
                EVIDENCE_PROVENANCE_KEY: EVIDENCE_PROVENANCE_VERSION_V1,
                "campaign_lifecycle": {
                    "state": lifecycle.get("state"),
                    "classification": (_read_json(root / "classification.json") or {}).get("classification"),
                    "updated_at_utc": lifecycle.get("updated_at_utc"),
                    "reason_codes": lifecycle.get("reason_codes", []),
                    "finalization_status": close.get("finalization_status"),
                    "admission_closed": close.get("admission_closed"),
                    **certification,
                },
                "evidence_provenance": {"journal_heads": self._provenance_heads(),
                                        "last_prefix_status": proof.get("status")},
                "solana_admissions": self._solana_admission_summary(lifecycle),
            }
        system_status = _status(finalization.get("finalization_barrier"), (
            campaign_view["system_status"] if campaign_view is not None
            else _status(registry.get("status"))
        ))
        if self.is_provenance_v1:
            effective_state = self._lifecycle_state(lifecycle)
            if effective_state in {"STOPPING", "FAILED", *NON_RESUMABLE_CLASSIFICATIONS}:
                system_status = effective_state
        return {"schema_version": SCHEMA, "run_id": self.run_id, **provenance,
                **({"chain_scope": list(scope)} if scope == ("solana",) else {}),
                "run_status": run_status,
                "run_classification_reasons": run_record.get("classification_reasons", []),
                "run_created_at": run_record.get("created_at"),
                "run_last_activity_at": run_record.get("last_activity_at"),
                "classification_policy": RUN_CLASSIFICATION_POLICY["version"],
                "classification_policy_digest": RUN_CLASSIFICATION_POLICY_DIGEST,
                "system_status": system_status,
                "runtime_state": _status(campaign_view["runtime_state"] if campaign_view is not None else runtime_state), "execution_enabled": registry.get("execution_enabled", finalization.get("execution_enabled", False)), "shadow_only": True,
                "counts": counts, "counts_availability": counts_availability,
                "admitted_token_watch": self._admitted_token_watch(),
                "frontier": dict(frontier) if frontier else {"lifecycle_state": "UNAVAILABLE", "final_frozen": None},
                "ledger_status": _status(convergence.get("ledger_verification")), "replay_status": _status(replay_status),
                "readiness_verdict": readiness.get("verdict"), "blocker_count": readiness.get("blocker_count"), "provider_status": providers.get("status"), "components": components}

    def _token_decorations(
        self, keys: list[tuple[str, str, str]], *, detail: bool = False,
        components: tuple[str, ...] = FEATURE_COMPONENTS, include_market: bool = True,
        include_gecko: bool = True, raw_identities: Mapping[str, Any] | None = None,
    ) -> list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]]:
        if not keys:
            return []
        # Each scalar subquery seeks into an existing identity/time index and
        # returns just one row, even for tokens with long histories.
        lookup = [
            (ordinal, alias, network, spelling)
            for ordinal, (chain, network, address) in enumerate(keys)
            for alias in chain_aliases_v1(chain)
            for spelling in _lookup_keys(address)
        ]
        values = ",".join(["(?,?,?,?)"] * len(lookup))
        params = tuple(value for key in lookup for value in key)
        cte = f"WITH keys(ordinal,chain,network,address) AS (VALUES {values})"
        market = self._all(
            self._market_path,
            cte + """ SELECT k.ordinal,s.snapshot_json FROM keys k
                JOIN fused_v1_snapshots s ON s.rowid=(
                    SELECT rowid FROM fused_v1_snapshots
                    WHERE chain=k.chain AND address=k.address
                    ORDER BY fused_at_utc DESC LIMIT 1)
                ORDER BY s.fused_at_utc,s.rowid""",
            params,
        ) if include_market else []
        gecko = self._all(
            self._market_path,
            cte + """ SELECT k.ordinal,s.base_token_symbol,s.base_token_name,s.pool_created_at,s.dex_id,
                        s.fdv_usd,s.market_cap_usd,s.pool_address,s.observed_at_utc
                FROM keys k JOIN gecko_shadow_v1_observations s ON s.rowid=(
                    SELECT rowid FROM gecko_shadow_v1_observations
                    WHERE chain=k.chain AND base_token_address=k.address
                    ORDER BY observed_at_utc DESC LIMIT 1)
                ORDER BY s.observed_at_utc,s.rowid""",
            params,
        ) if include_gecko else []
        component_params = ",".join(["(?)"] * len(components))
        evidence_rows = self._all(
            self._feature_evidence_path,
            cte + f""", components(name) AS (VALUES {component_params})
                SELECT k.ordinal,s.component_name,s.payload_json
                FROM keys k CROSS JOIN components c
                JOIN feature_evidence_snapshot_v1 s ON s.rowid=(
                    SELECT rowid FROM feature_evidence_snapshot_v1
                    WHERE component_name=c.name AND chain=k.chain
                      AND network=k.network AND token_address=k.address
                    ORDER BY evaluated_at_utc DESC,(availability!='PENDING') DESC,
                             snapshot_id DESC LIMIT 1)
                ORDER BY s.evaluated_at_utc,(s.availability!='PENDING'),s.snapshot_id""",
            (*params, *components),
        ) if components else []
        markets = {row["ordinal"]: _json_object(row["snapshot_json"]) for row in market}
        identities = {row["ordinal"]: dict(row) for row in gecko}
        evidence: dict[int, dict[str, Any]] = {}
        for row in evidence_rows:
            value = _json_object(row["payload_json"])
            if value:
                evidence.setdefault(row["ordinal"], {})[row["component_name"]] = value
        if raw_identities is None:
            raw_identities = self._token_identity_index(recent_only=not detail)
        result = []
        for ordinal, (_, _, address) in enumerate(keys):
            identity = identities.get(ordinal, {})
            raw = raw_identities.get(_identity_key(address), {})
            identity["base_token_symbol"] = identity.get("base_token_symbol") or raw.get("symbol")
            identity["base_token_name"] = identity.get("base_token_name") or raw.get("name")
            for name in ("logo_url", "website_url", "telegram_url", "twitter_username"):
                identity[name] = raw.get(name)
            result.append((markets.get(ordinal, {}), identity, evidence.get(ordinal, {})))
        return result

    def _outcomes_for(self, chain: str, network: str, address: str) -> list[dict[str, Any]]:
        path = self._campaign_outcome_paths().get(chain, self._outcome_path)
        aliases, addresses = chain_aliases_v1(chain), _lookup_keys(address)
        rows = self._all(
            path,
            f"""SELECT horizon_seconds,status,content_json FROM outcome_observation_v1
                WHERE chain IN ({",".join("?" * len(aliases))}) AND network=?
                  AND token_address IN ({",".join("?" * len(addresses))})
                ORDER BY horizon_seconds, sequence DESC""",
            (*aliases, network, *addresses),
        )
        seen: set[int] = set(); result = []
        for row in rows:
            horizon = int(row["horizon_seconds"])
            if horizon in seen: continue
            seen.add(horizon)
            try: content = json.loads(row["content_json"])
            except (TypeError, ValueError, json.JSONDecodeError): content = {}
            result.append({"horizon_seconds": horizon, "status": row["status"], "reason_codes": content.get("reason_codes", []), "derived": content.get("derived", {}), "target_lag_seconds": _nested(content, "target_evidence", "observation_delay_seconds")})
        return result

    def _legacy_token_bridge(self) -> Path | None:
        if self.is_provenance_v1:
            return None
        contract = _read_json(self.paths.campaign / "contract.json") or {}
        frozen = _mapping(_mapping(contract.get("admission_profiles")).get("solana"))
        if frozen.get("market_fields") == SEMANTICS:
            return (self.repository_root / "data/shadow/decision_inputs/v6_8_1a" /
                    self.paths.campaign.name / "bridge-state.sqlite3")
        return None

    def _token_admission_facts(
        self, rows: list[sqlite3.Row], campaign_chains: tuple[str, ...],
    ) -> dict[int, dict[str, Any]]:
        # Use indexed identity/time seeks in one read per bridge and batch.
        legacy = self._legacy_token_bridge()
        groups: dict[Path, list[tuple[int, str, str, str]]] = {}
        facts: dict[int, dict[str, Any]] = {}
        for ordinal, row in enumerate(rows):
            chain = chain_aliases_v1(row["chain"])[0]
            if self.is_provenance_v1 and chain in campaign_chains:
                path = self._bridge_path(chain)
            elif legacy is not None and row["chain"] in {"sol", "solana"}:
                path = legacy
                facts[ordinal] = {}
            else:
                continue
            groups.setdefault(path, []).append((ordinal, row["token_address"], row["network"], row["evaluated_at_utc"]))
        for path, keys in groups.items():
            values = ",".join(["(?,?,?,?)"] * len(keys))
            network = "" if legacy else "AND json_extract(payload_json,'$.network')=k.network"
            tie_breaker = "source_row_id" if legacy else "sequence"
            matches = self._all(path, f"""
                WITH keys(ordinal,address,network,evaluated_at) AS (VALUES {values})
                SELECT k.ordinal,json_extract(a.payload_json,'$.verdict.market_facts') AS facts
                FROM keys k JOIN decision_intake_admission_v1 a ON a.rowid=(
                    SELECT rowid FROM decision_intake_admission_v1 WHERE source_name='FUSED_SNAPSHOTS'
                      AND token_address=k.address AND event_at_utc<=k.evaluated_at AND available_at_utc<=k.evaluated_at
                      {network} AND json_extract(payload_json,'$.verdict.state')='ADMITTED'
                    ORDER BY event_at_utc DESC,{tie_breaker} DESC LIMIT 1)
            """, (value for key in keys for value in key))
            facts.update((row["ordinal"], _json_object(row["facts"])) for row in matches)
        return facts

    def _token_market(
        self, market: Mapping[str, Any], identity: Mapping[str, Any], facts: dict[str, Any] | None,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        features = _mapping(market.get("features"))

        def feature(name: str) -> Any:
            item = _mapping(features.get(name)); return item.get("value") if item.get("availability") == "VALUE" else None

        fdv = _real_number(identity.get("fdv_usd"))
        cap_basis = "provider valuation, supply basis unspecified"
        if _mapping(features.get("market_cap_usd")).get("source_identifier") == "GECKO:pool":
            cap_basis = BASES["market_cap_usd"]
        values = {name: feature(name) for name in (
            "price_usd", "liquidity_usd", "market_cap_usd", "volume_1h_usd", "volume_24h_usd",
            "buy_count_24h", "sell_count_24h", "swap_count_24h", "holder_count",
        )}
        values.update(
            liquidity_basis="legacy market snapshot", market_cap_basis=cap_basis, fdv_usd=fdv,
            fdv_basis=BASES["fdv_usd"] if fdv is not None else None, pool_age_seconds=None,
            pool_address=identity.get("pool_address"), pool_created_at=identity.get("pool_created_at"),
            observed_at_utc=identity.get("observed_at_utc"),
        )
        admission = _admission_market(facts) if facts is not None else None
        if admission is not None and (facts or not self.is_provenance_v1):
            values.update(
                liquidity_usd=admission["main_pool_liquidity_usd"],
                liquidity_basis=admission["liquidity_basis"],
                market_cap_usd=admission["market_cap_usd"], market_cap_basis=admission["market_cap_basis"],
                fdv_usd=admission["fdv_usd"], fdv_basis=admission["fdv_basis"],
                pool_age_seconds=admission["pool_age_seconds"], pool_created_at=admission["pool_created_at"],
                pool_address=admission["pool_address"], observed_at_utc=admission["source_observed_at"],
            )
            if not self.is_provenance_v1:
                values["liquidity_basis"] = admission["liquidity_basis"] or "highest observed pool reserve"
                values["market_cap_basis"] = admission["market_cap_basis"] or BASES["market_cap_usd"]
                if admission["fdv_usd"] is not None:
                    values["fdv_basis"] = admission["fdv_basis"] or BASES["fdv_usd"]
            volume = _real_number(_mapping(facts.get("volume_1h_usd")).get("value"))
            if volume is not None:
                values["volume_1h_usd"] = volume
        return values, admission if self.is_provenance_v1 else None

    def _token_payload(
        self, row: sqlite3.Row, decorations: tuple[dict[str, Any], dict[str, Any], dict[str, Any]] | None = None,
        facts: dict[str, Any] | None = None, *, detail: bool = False, qualified: bool = False,
    ) -> dict[str, Any]:
        content = _json_object(row["content_json"])
        chain, network, address = _token_key(row)
        if decorations is None:
            decorations = self._token_decorations([(chain, network, address)], detail=detail)[0]
            facts = self._token_admission_facts([row], self._campaign_chains()).get(0)
        market, identity, raw_evidence = decorations
        values, admission_market = self._token_market(market, identity, facts)
        meta = _mapping(content.get("meta")); source_versions = _nested(content, "provenance", "source_versions", default={})
        evidence_panels = self._evidence_panels(raw_evidence)
        insights = self._evidence_insights(raw_evidence)
        evidence_providers = sorted({
            str(value.get("provider")) for value in raw_evidence.values()
            if value.get("provider")
        })
        payload = {"run_id": self.run_id, "id": f"{chain}:{network}:{address}" if qualified else address, "token": abbreviate_address(chain, address), "address": address, "chain": chain, "network": network, "timestamp": row["evaluated_at_utc"],
                   "evaluation_count": row["evaluation_count"] if "evaluation_count" in row.keys() else None,
                   "symbol": identity.get("base_token_symbol"), "name": identity.get("base_token_name"),
                   "logo_url": identity.get("logo_url"), "website_url": identity.get("website_url"),
                   "telegram_url": identity.get("telegram_url"), "twitter_username": identity.get("twitter_username"),
                   "pool_created_at": values.pop("pool_created_at"), "dex": identity.get("dex_id"),
                   "market": values,
                   "aggregate_score": meta.get("aggregate_score"), "confidence": meta.get("decision_confidence"), "probability": meta.get("decision_probability"), "probability_kind": meta.get("probability_kind", "UNCALIBRATED_PROXY"), "coverage": meta.get("coverage_ratio"),
                   "component_scores": meta.get("component_scores", {}), "component_contributions": meta.get("component_contributions", {}),
                   "analytical_decision": row["analytical_decision"], "risk_verdict": row["risk_decision"], "reason_codes": sorted(set(meta.get("decision_reason_codes", []) + meta.get("risk_reflex_codes", []))),
                   "provider": sorted(set((list(source_versions) if isinstance(source_versions, Mapping) else []) + evidence_providers)),
                   "freshness": _nested(market, "time", "fused_at_utc") if market else None, "availability": "AVAILABLE" if market else "DEGRADED",
                   "component_statuses": {name: panel.get("status", "MISSING") for name, panel in evidence_panels.items()},
                   "evidence": evidence_panels,
                   "insights": insights,
                   "gmgn_enriched": any("gmgn" in provider.lower() for provider in evidence_providers)}
        if admission_market is not None:
            payload["admission_market"] = admission_market
        if detail:
            features = _mapping(market.get("features"))
            signal_components = meta.get("component_details", {
                name: {"status": item.get("availability", "MISSING"),
                       "value": item.get("value"), "unit": item.get("unit")}
                for name, item in sorted(features.items())
            })
            component_panels = component_panels_v1(signal_components)
            for name, value in raw_evidence.items():
                panel = component_panels.setdefault(name, {})
                panel.update({
                    "evidence_status": value.get("availability"),
                    "status": value.get("availability", panel.get("status", "MISSING")),
                    "freshness": value.get("observed_at_utc"),
                    "observed_at": value.get("observed_at_utc"),
                    "source_cutoff": value.get("source_cutoff_utc"),
                    "last_update": value.get("materialized_at_utc"),
                    "provider": value.get("provider"),
                    "why": value.get("reason_codes", []),
                    "acquisition_health": value.get("quality"),
                    "quality": value.get("quality"),
                    "feature_values": value.get("normalized_feature_values", {}),
                })
            component_panels["market"] = {
                "status": "AVAILABLE" if market else "MISSING",
                "score": meta.get("component_scores", {}).get("market") if isinstance(meta.get("component_scores"), Mapping) else None,
                "provider": sorted(source_versions) if isinstance(source_versions, Mapping) else [],
                "observed_at": _nested(market, "time", "fused_at_utc") if market else None,
                "source_cutoff": row["evaluated_at_utc"],
                "why": [], "feature_values": payload["market"],
            }
            payload.update({"evaluation_id": row["evaluation_id"], "ledger_entry_id": row["ledger_entry_id"],
                            "signal_components": signal_components,
                            "component_panels": component_panels,
                            "fusion": market.get("provenance", {}) if market else {"status": "UNAVAILABLE"}, "provenance": content.get("provenance", {}), "outcomes": self._outcomes_for(chain, network, address),
                            "readiness": {"missing_required": meta.get("missing_required", []), "optional_missing": meta.get("optional_missing", [])},
                            "future_panels": {"post_buy_monitoring": "NOT_IMPLEMENTED"}})
        return payload

    def _evidence_token_payload(
        self, chain: str, network: str, address: str,
        decorations: tuple[dict[str, Any], dict[str, Any], dict[str, Any]],
        *, detail: bool = False, qualified: bool = False,
    ) -> dict[str, Any]:
        _, identity, raw = decorations
        panels = self._evidence_panels(raw)
        insights = self._evidence_insights(raw)
        complete_panels = {
            name: panels.get(name, {
                "status": "MISSING", "score": None, "confidence": None,
                "quality": None, "coverage": None, "provider": None,
                "source": None, "observed_at": None, "source_cutoff": None,
                "materialized_at": None, "reason_codes": ["EVIDENCE_NOT_AVAILABLE"],
                "feature_values": {}, "snapshot_id": None,
            })
            for name in FEATURE_COMPONENTS
        }
        timestamps = [
            value.get("evaluated_at_utc") for value in raw.values()
            if value.get("evaluated_at_utc")
        ]
        freshness = [
            value.get("observed_at_utc") for value in raw.values()
            if value.get("observed_at_utc")
        ]
        useful = sum(
            panel["status"] in {"AVAILABLE", "PARTIAL"}
            for panel in complete_panels.values()
        )
        providers = sorted({
            str(value.get("provider")) for value in raw.values() if value.get("provider")
        })
        reasons = sorted({
            str(code) for value in raw.values()
            for code in value.get("reason_codes", []) if code
        })
        activity_values = complete_panels["activity"].get("feature_values", {})
        holder_values = complete_panels["holder"].get("feature_values", {})
        fdv = _real_number(identity.get("fdv_usd"))
        payload: dict[str, Any] = {
            "run_id": self.run_id, "id": f"{chain}:{network}:{address}" if qualified else address,
            "token": abbreviate_address(chain, address), "address": address,
            "chain": chain, "network": network,
            "timestamp": max(timestamps) if timestamps else None,
            "symbol": identity.get("base_token_symbol"), "name": identity.get("base_token_name"),
            "logo_url": identity.get("logo_url"), "website_url": identity.get("website_url"),
            "telegram_url": identity.get("telegram_url"), "twitter_username": identity.get("twitter_username"),
            "pool_created_at": identity.get("pool_created_at"), "dex": identity.get("dex_id"),
            "market": {
                "price_usd": None, "liquidity_usd": None, "market_cap_usd": None,
                "fdv_usd": fdv, "fdv_basis": BASES["fdv_usd"] if fdv is not None else None,
                "volume_1h_usd": activity_values.get("volume_1h_usd"),
                "volume_24h_usd": activity_values.get("volume_24h_usd"),
                "buy_count_24h": activity_values.get("buy_count_24h"),
                "sell_count_24h": activity_values.get("sell_count_24h"),
                "swap_count_24h": activity_values.get("swap_count_24h"),
                "holder_count": holder_values.get("holder_count"),
            },
            "aggregate_score": None, "confidence": None, "probability": None,
            "probability_kind": "UNAVAILABLE", "coverage": useful / len(FEATURE_COMPONENTS),
            "component_scores": {}, "component_contributions": {},
            "analytical_decision": "UNAVAILABLE", "risk_verdict": "UNAVAILABLE",
            "reason_codes": reasons, "provider": providers,
            "freshness": max(freshness) if freshness else None,
            "availability": "AVAILABLE" if raw else "UNAVAILABLE",
            "component_statuses": {name: panel["status"] for name, panel in complete_panels.items()},
            "evidence": complete_panels,
            "insights": insights,
            "gmgn_enriched": any("gmgn" in provider.lower() for provider in providers),
        }
        if detail:
            payload.update({
                "evaluation_id": None, "ledger_entry_id": None,
                "signal_components": {}, "component_panels": complete_panels,
                "fusion": {"status": "UNAVAILABLE"},
                "provenance": {"providers": providers, "evidence_only": True},
                "outcomes": self._outcomes_for(chain, network, address),
                "readiness": {"missing_required": [], "optional_missing": []},
                "future_panels": {"post_buy_monitoring": "NOT_IMPLEMENTED"},
            })
        return payload

    def tokens(
        self, limit: int = 50, *, chain: str | None = None, decision: str | None = None,
        sort: str | None = None, direction: str = "desc", search: str = "",
    ) -> dict[str, Any]:
        limit = max(1, min(int(limit), 200))
        chain = chain.lower() if chain else None
        decision = decision.upper() if decision else None
        search = search.strip().casefold()
        key = (self.repository_root, self.run_id, limit, chain, decision, sort, direction, search)

        def version() -> tuple[Any, ...]:
            root = self.paths.campaign
            lifecycle = _read_json(root / "lifecycle.json") or {}
            access = self._sqlite_access(lifecycle)
            paths = (*self._ledger_paths(), self._market_path, self._feature_evidence_path,
                     root / "contract.json", root / "reports/heartbeat.json")
            if self.is_provenance_v1:
                paths += tuple(self._bridge_path(chain) for chain in self._campaign_chains())
            elif (legacy_bridge := self._legacy_token_bridge()) is not None:
                paths += (legacy_bridge,)
            return access, tuple((path, _file_signature(path, immutable=access == "immutable")) for path in paths)

        def load() -> dict[str, Any]:
            before = version()
            with _TOKEN_FEED_CACHE_LOCK:
                hit = _TOKEN_FEED_CACHE.get(key)
            if hit and hit[0] == before:
                return hit[1]
            failures = getattr(_READ_FAILURES, "count", 0)
            payload = self._tokens_uncached(limit, chain, decision, sort, direction, search)
            if before == version() and failures == getattr(_READ_FAILURES, "count", 0):
                with _TOKEN_FEED_CACHE_LOCK:
                    if len(_TOKEN_FEED_CACHE) >= 64:
                        _TOKEN_FEED_CACHE.pop(next(iter(_TOKEN_FEED_CACHE)))
                    _TOKEN_FEED_CACHE[key] = before, payload
            return payload

        return deepcopy(_TOKEN_FEED_FLIGHTS.do(key, load))

    def _token_ledger_batches(self, path: Path, chain: str | None) -> Iterable[list[sqlite3.Row]]:
        # Keyset pagination follows the ledger's identity index. Close each
        # read before looking up values in the other stores.
        head = self._one(path, "SELECT MAX(sequence) FROM shadow_decision_ledger_v1")
        if head is None or head[0] is None:
            return
        after = (chain or "", "", "")
        while True:
            batch = self._all(path, """
                WITH tokens AS (
                    SELECT chain,network,token_address,COUNT(*) evaluation_count,
                           MAX(evaluated_at_utc) last_evaluation
                    FROM shadow_decision_ledger_v1
                    WHERE (chain,network,token_address) > (?,?,?) AND (? IS NULL OR chain<=?) AND sequence<=?
                    GROUP BY chain,network,token_address
                    ORDER BY chain,network,token_address LIMIT ?
                )
                SELECT l.*,t.evaluation_count FROM tokens t
                JOIN shadow_decision_ledger_v1 l ON l.sequence=(
                    SELECT sequence FROM shadow_decision_ledger_v1
                    WHERE chain=t.chain AND network=t.network AND token_address=t.token_address
                      AND evaluated_at_utc=t.last_evaluation AND sequence<=?
                    ORDER BY sequence DESC LIMIT 1)
                ORDER BY t.chain,t.network,t.token_address
            """, (*after, chain, chain, head[0], _TOKEN_FEED_BATCH_SIZE, head[0]))
            if not batch:
                return
            yield batch
            if len(batch) < _TOKEN_FEED_BATCH_SIZE:
                return
            after = _token_key(batch[-1])

    def _rank_token_batch(
        self, rows: list[sqlite3.Row], campaign_chains: tuple[str, ...], sort: str | None,
        direction: str, search: str, raw_identities: Mapping[str, Any],
    ) -> Iterable[tuple[sqlite3.Row, tuple[bool, float | None]]]:
        needs_market = sort in {"liquidity", "market_cap", "volume_1h", "volume_24h", "holders"}
        needs_gecko = bool(search) or sort in {"fdv", "age"}
        decorations = self._token_decorations(
            list(map(_token_key, rows)), components=("holder",) if sort == "holders" else (),
            include_market=needs_market, include_gecko=needs_gecko, raw_identities=raw_identities,
        )
        facts = (self._token_admission_facts(rows, campaign_chains)
                 if sort in {"liquidity", "market_cap", "fdv", "volume_1h", "age"} else {})
        for ordinal, (row, (market, identity, evidence)) in enumerate(zip(rows, decorations)):
            chain, _, address = _token_key(row)
            token = {
                "chain": chain, "address": address, "token": abbreviate_address(chain, address),
                "name": identity.get("base_token_name"), "symbol": identity.get("base_token_symbol"),
                "timestamp": row["evaluated_at_utc"],
            }
            if search and not token_feed_matches(token, search):
                continue
            if sort in {"score", "confidence"}:
                meta = _mapping(_json_object(row["content_json"]).get("meta"))
                token.update(aggregate_score=meta.get("aggregate_score"), confidence=meta.get("decision_confidence"))
            elif sort:
                values, _ = self._token_market(market, identity, facts.get(ordinal))
                token.update(market=values, pool_created_at=values["pool_created_at"],
                             insights=self._evidence_insights(evidence))
            yield row, token_feed_sort_key(token, sort, direction) if sort else (False, None)

    def _token_plan_batches(self, limit: int | None) -> Iterable[list[sqlite3.Row]]:
        path = self._feature_evidence_path
        query = "SELECT acquisition_id,created_at_utc,plan_json FROM feature_evidence_acquisition_plan_v1"
        order = "ORDER BY created_at_utc DESC,acquisition_id DESC LIMIT ?"
        if limit is not None:
            yield self._all(path, f"{query} {order}", (limit * 3,))
            return
        head = self._one(path, "SELECT MAX(rowid) FROM feature_evidence_acquisition_plan_v1")
        if head is None or head[0] is None:
            return
        before: tuple[str, ...] = ()
        while True:
            seek = "AND (created_at_utc,acquisition_id) < (?,?)" if before else ""
            batch = self._all(path, f"{query} WHERE rowid<=? {seek} {order}",
                              (head[0], *before, _TOKEN_FEED_BATCH_SIZE))
            yield batch
            if len(batch) < _TOKEN_FEED_BATCH_SIZE:
                return
            before = batch[-1]["created_at_utc"], batch[-1]["acquisition_id"]

    def _evidence_feed_tokens(
        self, limit: int, chain: str | None, decision: str | None, sort: str | None,
        direction: str, search: str, chains: set[str], decisions: set[str], *, qualified: bool,
    ) -> list[dict[str, Any]]:
        # These fields are always missing in the pre-ledger projection.
        has_sort_values = sort is not None and sort not in {"liquidity", "market_cap", "score", "confidence"}
        recent_only = not (has_sort_values or search)
        seen: set[tuple[str, str, str]] = set()
        tokens: list[dict[str, Any]] = []
        for plan_rows in self._token_plan_batches(limit if recent_only else None):
            identities: list[tuple[str, str, str]] = []
            for plan_row in plan_rows:
                plan = _json_object(plan_row["plan_json"])
                candidate = _mapping(plan.get("candidate"))
                identity = (
                    str(candidate.get("chain", "")), str(candidate.get("network", "")),
                    str(candidate.get("token_address", "")),
                )
                if not all(identity):
                    continue
                chains.add(identity[0])
                decisions.add("UNAVAILABLE")
                if identity in seen or (chain and identity[0] != chain) or (decision and decision != "UNAVAILABLE"):
                    continue
                seen.add(identity)
                identities.append(identity)
                if recent_only and len(identities) == limit:
                    break
            for identity, decoration in zip(identities, self._token_decorations(identities)):
                token = self._evidence_token_payload(*identity, decoration, qualified=qualified)
                if not search or token_feed_matches(token, search):
                    tokens.append(token)
            if has_sort_values:
                tokens.sort(key=lambda token: token_feed_sort_key(token, sort, direction))
            del tokens[limit:]
            if not has_sort_values and len(tokens) == limit:
                break
        return tokens

    def _tokens_uncached(
        self, limit: int, chain: str | None, decision: str | None,
        sort: str | None, direction: str, search: str,
    ) -> dict[str, Any]:
        campaign_chains = self._campaign_chains()
        chains = set(campaign_chains)
        decisions: set[str] = set()
        rows: list[sqlite3.Row] = []
        ranked: list[tuple[sqlite3.Row, tuple[bool, float | None]]] = []
        raw_identities = self._token_identity_index(recent_only=True) if search else {}

        def recency(row: sqlite3.Row) -> tuple[str, str, int]:
            return row["evaluated_at_utc"], row["chain"], row["sequence"]

        for path in self._ledger_paths():
            path_decisions = {row[0] for row in self._all(path, """
                SELECT DISTINCT analytical_decision FROM shadow_decision_ledger_v1
            """)}
            decisions.update(path_decisions)
            if not campaign_chains:
                chains.update(row[0] for row in self._all(path, """
                    SELECT DISTINCT chain FROM shadow_decision_ledger_v1
                """))
            if sort or search:
                if not path_decisions or (decision and decision not in path_decisions):
                    continue
                for batch in self._token_ledger_batches(path, chain):
                    matching = [row for row in batch if not decision or row["analytical_decision"] == decision]
                    ranked.extend(self._rank_token_batch(
                        matching, campaign_chains, sort, direction, search, raw_identities,
                    ))
                    ranked.sort(key=lambda entry: recency(entry[0]), reverse=True)
                    ranked.sort(key=lambda entry: entry[1])
                    del ranked[limit:]
                continue
            rows.extend(self._all(
                path,
                """WITH tokens AS (
                       SELECT chain,network,token_address,COUNT(*) evaluation_count,
                              MAX(evaluated_at_utc) last_evaluation
                       FROM shadow_decision_ledger_v1
                       WHERE (? IS NULL OR chain=?)
                       GROUP BY chain,network,token_address
                   )
                   SELECT l.*,t.evaluation_count FROM tokens t
                   JOIN shadow_decision_ledger_v1 l ON l.sequence=(
                       SELECT sequence FROM shadow_decision_ledger_v1
                       WHERE chain=t.chain AND network=t.network AND token_address=t.token_address
                         AND evaluated_at_utc=t.last_evaluation
                       ORDER BY sequence DESC LIMIT 1)
                   WHERE (? IS NULL OR l.analytical_decision=?)
                   ORDER BY t.last_evaluation DESC,l.sequence DESC LIMIT ?""",
                (chain, chain, decision, decision, limit),
            ))
        rows = ([entry[0] for entry in ranked] if sort or search
                else sorted(rows, key=recency, reverse=True)[:limit])
        if rows:
            facts = self._token_admission_facts(rows, campaign_chains)
            tokens = [
                self._token_payload(row, decoration, facts.get(ordinal), qualified=bool(campaign_chains))
                for ordinal, (row, decoration) in enumerate(
                    zip(rows, self._token_decorations(list(map(_token_key, rows)))))
            ]
            # Live sources can advance between ranking and decoration.
            if sort:
                tokens.sort(key=lambda token: token_feed_sort_key(token, sort, direction))
        elif decisions:
            tokens = []
        else:
            tokens = self._evidence_feed_tokens(
                limit, chain, decision, sort, direction, search, chains, decisions,
                qualified=bool(campaign_chains),
            )
        return {"schema_version": SCHEMA, "run_id": self.run_id,
                "status": "AVAILABLE" if tokens or decisions else "UNAVAILABLE",
                "count": len(tokens), "tokens": tokens,
                "filters": {"chains": sorted(chains), "decisions": sorted(decisions)}}

    def token(self, token_id: str) -> dict[str, Any] | None:
        chains = self._campaign_chains()
        chain = network = None
        if chains and token_id.count(":") == 2:
            chain, network, token_id = token_id.split(":")
            if chain not in chains:
                return None
        addresses = _lookup_keys(token_id)
        address_match = f"token_address IN ({','.join('?' * len(addresses))})"
        identity_match = "chain=? AND network=? AND " + address_match if chain else address_match
        params = (chain, network, *addresses) if chain else addresses
        paths = (self._chain_paths(chain).runtime / "ledger/shadow-decisions.sqlite3",) if chain else self._ledger_paths()
        rows = [
            row for path in paths if (row := self._one(
                path,
                f"""SELECT *, (SELECT COUNT(*) FROM shadow_decision_ledger_v1
                          WHERE chain=l.chain AND network=l.network AND token_address=l.token_address)
                          evaluation_count
                    FROM shadow_decision_ledger_v1 l WHERE {identity_match}
                    ORDER BY evaluated_at_utc DESC, sequence DESC LIMIT 1""",
                params,
            )) is not None
        ]
        if rows:
            row = max(rows, key=lambda item: (item["evaluated_at_utc"], item["chain"], item["sequence"]))
            return self._token_payload(row, detail=True, qualified=bool(chains))
        evidence_row = self._one(
            self._feature_evidence_path,
            f"""SELECT chain,network,token_address
                 FROM feature_evidence_snapshot_v1
                WHERE {identity_match}
                ORDER BY evaluated_at_utc DESC,snapshot_id DESC LIMIT 1""",
            params,
        )
        if evidence_row is None:
            return None
        key = _token_key(evidence_row)
        return self._evidence_token_payload(
            *key, self._token_decorations([key], detail=True)[0], detail=True, qualified=bool(chains),
        )


__all__ = [
    "ACTIVITY_FILTERS", "DashboardPathsV1", "DashboardReadModelV1", "DashboardRunIndexV1",
    "ENGINE_DEPENDENCIES",
    "FEATURE_COMPONENTS", "HORIZONS", "InvalidRunIdError",
    "REQUIRED_ENDPOINT_KEYS", "RUN_CLASSIFICATION_POLICY",
    "RUN_CLASSIFICATION_POLICY_DIGEST", "RUN_INDEX_SCHEMA", "SCHEMA",
    "UnknownRunIdError", "abbreviate_address", "component_panels_v1",
    "validate_dashboard_payload_v1", "validate_run_id_v1",
]
