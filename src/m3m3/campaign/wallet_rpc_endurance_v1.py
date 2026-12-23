"""Autonomous, bounded endurance runner for the Wallet RPC shadow runtime.

This module is deliberately orchestration-only.  It reuses the V6.6.2 shadow
runtime and the V6.6.1 offline replay rather than introducing another wallet
pipeline.  Every durable artifact is confined to one validated V6.6.3 shadow
root and execution remains permanently disabled.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import statistics
import subprocess
import tempfile
import time
import uuid

import psutil

from m3m3.campaign.wallet_rpc_replay_v1 import (
    _ReplayStores, _semantic_categories, _terminal, run_replay,
)
from m3m3.campaign.wallet_rpc_shadow_v1 import (
    ShadowExecutionProhibitedError, WalletRpcShadowRuntimeV1,
    assert_read_only_provider,
    default_pipeline_config, validate_shadow_root,
)
from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import CHAIN, solana_address
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaWalletActivityRpcV1
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcAdmissionInvariantError,
)
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import ReplayQuotePolicyV1
from m3m3.storage.wallet_rpc_shadow_evidence_v1 import (
    ShadowEvidenceContradictionError,
)


ENDURANCE_SCHEMA = "m3m3-wallet-rpc-shadow-endurance/v1"
TELEMETRY_SCHEMA = "m3m3-wallet-rpc-shadow-endurance-telemetry/v1"
WARNING_SCHEMA = "m3m3-wallet-rpc-shadow-endurance-warning/v1"
DIVERGENCE_SCHEMA = "m3m3-wallet-rpc-shadow-divergence/v1"
FINAL_REPORT_SCHEMA = "m3m3-wallet-rpc-shadow-endurance-report/v1"
PROCESS_SCHEMA = "m3m3-wallet-rpc-shadow-endurance-process/v1"
MAX_WALLETS = 5
MAX_DURATION_SECONDS = 7 * 24 * 60 * 60
EXPECTED_CATEGORIES = (
    "activity", "trades", "transfers", "lineage", "market_watches",
    "obligations", "receipts", "generations", "cursors_watermarks",
)


class EnduranceConfigurationError(ValueError):
    """The requested endurance run is unsafe or incomplete."""


def utc_now_datetime():
    return datetime.now(timezone.utc)


def _utc(value):
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("timezone-aware datetime required")
    return value.astimezone(timezone.utc).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _parse_utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _json(value):
    return canonical_json(value) + b"\n"


def _write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(_json(value))
    replace_with_retry(temporary, path)


def _append_jsonl(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as output:
        output.write(_json(value))
        output.flush()
        os.fsync(output.fileno())


def _read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _read_jsonl(path):
    source = Path(path)
    if not source.exists():
        return []
    return [json.loads(line) for line in source.read_text(
        encoding="utf-8").splitlines() if line.strip()]


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def _is_within(path, parent):
    try:
        Path(path).resolve().relative_to(Path(parent).resolve())
        return True
    except ValueError:
        return False


def _code_head():
    try:
        root = Path(__file__).resolve().parents[3]
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
            text=True, timeout=5, check=True)
        value = result.stdout.strip()
        return value if len(value) == 40 else "UNKNOWN"
    except (OSError, subprocess.SubprocessError):
        return "UNKNOWN"


def parse_duration(value):
    """Parse seconds or a compact ``s``/``m``/``h`` duration."""
    text = str(value).strip().lower()
    multiplier = 1.0
    if text.endswith(("s", "m", "h")):
        unit, text = text[-1], text[:-1]
        multiplier = {"s": 1.0, "m": 60.0, "h": 3600.0}[unit]
    try:
        seconds = float(text) * multiplier
    except ValueError as exc:
        raise argparse.ArgumentTypeError("duration must be seconds or use s/m/h") from exc
    if not math.isfinite(seconds) or not 0 < seconds <= MAX_DURATION_SECONDS:
        raise argparse.ArgumentTypeError("duration must be positive and at most 7 days")
    return seconds


def parse_drain_duration(value):
    text = str(value).strip().lower()
    if text in {"0", "0s", "0m", "0h"}:
        return 0.0
    seconds = parse_duration(value)
    if seconds > 3600:
        raise argparse.ArgumentTypeError("drain duration must be at most 1 hour")
    return seconds


def _registry_wallets(path, limit):
    source = Path(path).resolve()
    if not source.is_file():
        raise EnduranceConfigurationError("wallet registry is unavailable")
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    connection = sqlite3.connect(
        source.as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        exists = connection.execute("""
            SELECT 1 FROM sqlite_master
             WHERE type='table' AND name='wallet_candidate'
        """).fetchone()
        if exists is None:
            raise EnduranceConfigurationError("wallet registry schema is unavailable")
        columns = {row[1] for row in connection.execute(
            "PRAGMA table_info(wallet_candidate)")}
        ordering = ("last_seen_at_utc DESC,wallet_address"
                    if "last_seen_at_utc" in columns else "wallet_address")
        rows = connection.execute(f"""
            SELECT wallet_address FROM wallet_candidate
             WHERE chain=? AND enabled=1 ORDER BY {ordering} LIMIT ?
        """, (CHAIN, limit)).fetchall()
    finally:
        connection.close()
    if hashlib.sha256(source.read_bytes()).hexdigest() != before:
        raise RuntimeError("wallet registry changed during immutable read")
    return tuple(solana_address(row[0]) for row in rows)


def _cohort_wallets(path, limit):
    source = Path(path).resolve()
    if not source.is_file():
        raise EnduranceConfigurationError("wallet cohort is unavailable")
    text = source.read_text(encoding="utf-8")
    if source.suffix.lower() == ".json":
        values = json.loads(text)
        if not isinstance(values, list):
            raise EnduranceConfigurationError("wallet cohort JSON must be an array")
    else:
        values = [line.strip() for line in text.splitlines() if line.strip()]
    return tuple(sorted({solana_address(value) for value in values}))[:limit]


def select_wallets(*, wallet_registry=None, wallet_file=None,
                   max_wallets=MAX_WALLETS):
    if type(max_wallets) is not int or not 1 <= max_wallets <= MAX_WALLETS:
        raise EnduranceConfigurationError("max wallets must be between 1 and 5")
    if (wallet_registry is None) == (wallet_file is None):
        raise EnduranceConfigurationError(
            "exactly one wallet registry or cohort file is required")
    wallets = (_registry_wallets(wallet_registry, max_wallets)
               if wallet_registry is not None
               else _cohort_wallets(wallet_file, max_wallets))
    if not wallets:
        raise EnduranceConfigurationError("no eligible wallets are available")
    return wallets


def assert_endurance_safe(provider):
    """Fail closed before any endurance loop or RPC operation begins."""
    if WalletRpcShadowRuntimeV1.execution_enabled is not False:
        raise EnduranceConfigurationError("shadow execution must remain disabled")
    return assert_read_only_provider(provider)


@dataclass(frozen=True)
class EndurancePathsV1:
    root: Path
    pid: Path
    start: Path
    expected_stop: Path
    sessions: Path
    stop_request: Path
    stdout: Path
    stderr: Path
    telemetry: Path
    warnings: Path
    final_report: Path
    final_bundle: Path
    final_divergence: Path

    @classmethod
    def create(cls, root, *, report_path=None):
        root = validate_shadow_root(root)
        report = (root / "reports" / "final-report.json"
                  if report_path is None else Path(report_path).resolve())
        if not _is_within(report, root):
            raise EnduranceConfigurationError(
                "endurance report must remain inside the shadow root")
        return cls(
            root=root,
            pid=root / "process" / "pid.json",
            start=root / "process" / "start.json",
            expected_stop=root / "process" / "expected-stop.json",
            sessions=root / "process" / "sessions.jsonl",
            stop_request=root / "process" / "stop.request",
            stdout=root / "stdout.log",
            stderr=root / "stderr.log",
            telemetry=root / "telemetry" / "snapshots.jsonl",
            warnings=root / "telemetry" / "health-warnings.jsonl",
            final_report=report,
            final_bundle=root / "replay" / "final-bundle.json",
            final_divergence=root / "divergence" / "final.json",
        )

    def checkpoint_bundle(self, name):
        return self.root / "replay" / "checkpoints" / f"{name}-bundle.json"

    def checkpoint_replay_report(self, name):
        return self.root / "replay" / "checkpoints" / f"{name}-replay-report.json"

    def checkpoint_divergence(self, name):
        return self.root / "divergence" / "checkpoints" / f"{name}.json"


def _candidate_identity(item):
    if not isinstance(item, dict):
        return f"digest:{_digest(item)}"
    if {"obligation_id", "functional_role", "effect_kind"} <= set(item):
        return "receipt:" + ":".join(str(item[key]) for key in (
            "obligation_id", "functional_role", "effect_kind"))
    if {"lineage_id", "wallet_address"} <= set(item):
        return f"lineage-wallet:{item['lineage_id']}:{item['wallet_address']}"
    for key in (
            "observation_id", "event_id", "transfer_id", "obligation_id",
            "generation_id", "stream_id", "lineage_id", "watch_trigger_id",
            "attempt_id", "watch_id", "effect_identity"):
        if item.get(key) not in {None, ""}:
            return f"{key}:{item[key]}"
    if {"wallet_address", "source_evidence_id"} <= set(item):
        return "balance:" + ":".join(str(item[key]) for key in (
            "wallet_address", "source_evidence_id"))
    if {"chain", "wallet_address", "commitment", "purpose", "scope_key"} <= set(item):
        return "watermark:" + ":".join(str(item[key]) for key in (
            "chain", "wallet_address", "commitment", "purpose", "scope_key"))
    if {"chain", "wallet_address", "commitment", "newest_seen_signature"} <= set(item):
        return "cursor:" + ":".join(str(item[key]) for key in (
            "chain", "wallet_address", "commitment"))
    return f"digest:{_digest(item)}"


def _category_map(category, value):
    result = {}
    if isinstance(value, list):
        groups = ((category, value),)
    elif isinstance(value, dict):
        groups = tuple((name, rows) for name, rows in sorted(value.items())
                       if isinstance(rows, list))
    else:
        groups = ((category, [value]),)
    for group, rows in groups:
        for ordinal, item in enumerate(rows):
            base = f"{group}:{_candidate_identity(item)}"
            identity = base
            collision = 1
            while identity in result:
                collision += 1
                identity = f"{base}#{collision}"
            result[identity] = item
    return result


def _category_digest(mapped):
    return _digest([[identity, mapped[identity]] for identity in sorted(mapped)])


_CAUSAL_IDENTITY_FIELDS = frozenset({
    "signature", "source_signature", "tx_hash", "source_evidence_id",
    "evidence_id", "obligation_id", "effect_identity", "event_id",
    "observation_id", "transfer_id", "lineage_id", "watch_id",
    "watch_trigger_id", "generation_id", "stream_id", "scope_key",
    "root_buy_event_id", "trigger_id", "receipt_hash",
})


def _contains_causal_token(value, tokens):
    if isinstance(value, str):
        return any(token == value or token in value for token in tokens)
    if isinstance(value, dict):
        return any(_contains_causal_token(item, tokens)
                   for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_causal_token(item, tokens) for item in value)
    return False


def _source_signatures(value):
    result = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if key in {"signature", "source_signature", "tx_hash"} and \
                    isinstance(item, str):
                result.add(item)
            else:
                result.update(_source_signatures(item))
    elif isinstance(value, (list, tuple)):
        for item in value:
            result.update(_source_signatures(item))
    return result


def _difference_is_causally_missing(
        value, *, causal_tokens, missing_signatures):
    direct_sources = _source_signatures(value)
    if direct_sources:
        # A durable row that names only fully evidenced transactions cannot be
        # masked merely because it shares a stream/scope with missing input.
        return bool(direct_sources & set(missing_signatures))
    return _contains_causal_token(value, causal_tokens)


def _causal_tokens(shadow, replay, missing_signatures):
    """Propagate missing-input causality through stable durable identities."""
    tokens = {item for item in missing_signatures if isinstance(item, str)}
    rows = []
    for categories in (shadow, replay):
        for name in EXPECTED_CATEGORIES:
            rows.extend(_category_map(name, categories.get(name)).values())
    changed = True
    while changed:
        changed = False
        for row in rows:
            if not isinstance(row, dict) or not _contains_causal_token(row, tokens):
                continue
            for key, value in row.items():
                if (key in _CAUSAL_IDENTITY_FIELDS and
                        isinstance(value, str) and value and value not in tokens):
                    tokens.add(value)
                    changed = True
    return frozenset(tokens)


def compare_semantic_categories(shadow, replay, *, missing_input=False,
                                missing_signatures=(), comparable=True,
                                example_limit=5):
    """Produce bounded human detail plus complete machine-readable identities."""
    if type(example_limit) is not int or example_limit < 1:
        raise ValueError("positive example limit required")
    missing_signatures = tuple(sorted(set(missing_signatures)))
    causal_tokens = _causal_tokens(shadow, replay, missing_signatures)
    categories = {}
    for name in EXPECTED_CATEGORIES:
        left, right = shadow.get(name), replay.get(name)
        if left is None or right is None:
            status = "MISSING_INPUT" if missing_input else "NOT_COMPARABLE"
            left_map = {} if left is None else _category_map(name, left)
            right_map = {} if right is None else _category_map(name, right)
        else:
            left_map = _category_map(name, left)
            right_map = _category_map(name, right)
            status = None
        left_digest = None if left is None else _category_digest(left_map)
        right_digest = None if right is None else _category_digest(right_map)
        missing_shadow = sorted(set(right_map) - set(left_map))
        missing_replay = sorted(set(left_map) - set(right_map))
        changed = sorted(identity for identity in set(left_map) & set(right_map)
                         if _digest(left_map[identity]) != _digest(right_map[identity]))
        if (left is not None and right is not None and
                not missing_shadow and not missing_replay and not changed):
            status = "MATCH"
        elif left is not None and right is not None:
            differences = [
                right_map[identity] for identity in missing_shadow
            ] + [
                left_map[identity] for identity in missing_replay
            ] + [
                {"shadow": left_map[identity], "replay": right_map[identity]}
                for identity in changed
            ]
            causally_missing = bool(
                missing_input and missing_signatures and differences and
                all(_difference_is_causally_missing(
                    item, causal_tokens=causal_tokens,
                    missing_signatures=missing_signatures)
                    for item in differences))
            if causally_missing:
                status = "MISSING_INPUT"
            elif missing_input and not missing_signatures:
                # Backwards-compatible conservative behavior for callers that
                # cannot identify which exact source inputs are absent.
                status = "MISSING_INPUT"
            elif missing_input and not causally_missing:
                status = "DIVERGED"
            elif not comparable:
                status = "NOT_COMPARABLE"
            else:
                status = "DIVERGED"
        first = None
        if changed:
            identity = changed[0]
            first = {"identity": identity, "shadow": left_map[identity],
                     "replay": right_map[identity]}
        elif missing_shadow:
            first = {"identity": missing_shadow[0], "shadow": None,
                     "replay": right_map[missing_shadow[0]]}
        elif missing_replay:
            first = {"identity": missing_replay[0],
                     "shadow": left_map[missing_replay[0]], "replay": None}
        categories[name] = {
            "category": name,
            "status": status,
            "shadow_digest": left_digest,
            "replay_digest": right_digest,
            "shadow_count": len(left_map),
            "replay_count": len(right_map),
            "identities_missing_in_shadow": missing_shadow,
            "identities_missing_in_replay": missing_replay,
            "identities_changed": changed,
            "first_useful_difference": first,
            "examples": {
                "missing_in_shadow": missing_shadow[:example_limit],
                "missing_in_replay": missing_replay[:example_limit],
                "changed": changed[:example_limit],
            },
            "missing_input_causal": status == "MISSING_INPUT",
        }
    statuses = {item["status"] for item in categories.values()}
    global_result = (("DIVERGED_WITH_MISSING_INPUT" if missing_input else
                      "DIVERGED") if "DIVERGED" in statuses else
                     "INCOMPLETE" if (
                         missing_input or not comparable or statuses & {
                             "NOT_COMPARABLE", "MISSING_INPUT"}) else "MATCH")
    return {
        "schema_version": DIVERGENCE_SCHEMA,
        "global_result": global_result,
        "missing_signatures": list(missing_signatures),
        "categories": categories,
    }


class HealthMonitorV1:
    """Small stateful detector for operational warnings, never trade signals."""

    def __init__(self, history=(), *, repeat_cycles=3,
                 oldest_pending_seconds=900,
                 growth_warning_bytes=128 * 1024 * 1024,
                 warning_cooldown_cycles=30,
                 snapshot_amplification_warning_ratio=20.0,
                 snapshot_chain_warning_length=64,
                 snapshot_verify_slow_ms=500.0):
        self.history = list(history)[-max(3, repeat_cycles):]
        self.repeat_cycles = repeat_cycles
        self.oldest_pending_seconds = oldest_pending_seconds
        self.growth_warning_bytes = growth_warning_bytes
        self.warning_cooldown_cycles = warning_cooldown_cycles
        self.snapshot_amplification_warning_ratio = \
            snapshot_amplification_warning_ratio
        self.snapshot_chain_warning_length = snapshot_chain_warning_length
        self.snapshot_verify_slow_ms = snapshot_verify_slow_ms
        self._evaluation_number = 0
        self._active_codes = set()
        self._last_emitted = {}

    @staticmethod
    def _progress(snapshot):
        return (
            snapshot.get("signatures_hydrated", 0),
            snapshot.get("obligations", {}).get("done", 0),
            sum(snapshot.get("effects_by_type", {}).values()),
            snapshot.get("generations", {}).get("COMMITTED", 0),
        )

    def evaluate(self, snapshot):
        self._evaluation_number += 1
        rows = (self.history + [snapshot])[-self.repeat_cycles:]
        codes = set()
        if len(rows) >= self.repeat_cycles:
            pending = [
                row.get("backlog", {}).get(
                    "backlog_total",
                    row.get("backlog", {}).get("backlog_pending", 0))
                for row in rows]
            if pending[-1] > 0 and len({self._progress(row) for row in rows}) == 1:
                codes.add("NO_PROGRESS_REPEATED")
            if all(new > old for old, new in zip(pending, pending[1:])):
                codes.add("BACKLOG_GROWING")
            rpc = [row.get("rpc", {}) for row in rows]
            if all(new.get("errors", 0) > old.get("errors", 0)
                   for old, new in zip(rpc, rpc[1:])):
                codes.add("RPC_FAILURE_STREAK")
            if all(new.get("rate_limits", 0) > old.get("rate_limits", 0)
                   for old, new in zip(rpc, rpc[1:])):
                codes.add("RPC_429_REPEATED")
            if all(new.get("timeouts", 0) > old.get("timeouts", 0)
                   for old, new in zip(rpc, rpc[1:])):
                codes.add("RPC_TIMEOUT_REPEATED")
            rss = [row.get("resources", {}).get("rss_current_bytes", 0)
                   for row in rows]
            if (all(new > old for old, new in zip(rss, rss[1:])) and
                    rss[-1] - rss[0] >= self.growth_warning_bytes):
                codes.add("RSS_GROWTH_ANOMALOUS")
            durations = [row.get("last_cycle_duration_seconds", 0.0)
                         for row in rows]
            if (durations[0] > 0 and
                    all(new > old for old, new in zip(
                        durations, durations[1:])) and
                    durations[-1] >= durations[0] * 2):
                codes.add("CYCLE_DURATION_DEGRADING")
        if snapshot.get("oldest_pending_age_seconds", 0) >= self.oldest_pending_seconds:
            codes.add("OLDEST_PENDING_ELEVATED")
        if snapshot.get("evidence", {}).get("evidence_missing", 0):
            codes.add("EVIDENCE_MISSING")
        if (snapshot.get("evidence", {}).get(
                "snapshot_amplification_ratio", 0) >=
                self.snapshot_amplification_warning_ratio):
            codes.add("SNAPSHOT_AMPLIFICATION_HIGH")
        if (snapshot.get("evidence", {}).get(
                "max_delta_chain_length", 0) >=
                self.snapshot_chain_warning_length):
            codes.add("SNAPSHOT_CHAIN_LONG")
        if (snapshot.get("evidence", {}).get("verify_ms", 0) >=
                self.snapshot_verify_slow_ms):
            codes.add("SNAPSHOT_VERIFY_SLOW")
        if snapshot.get("runtime_status") == "ERROR":
            codes.add("PROCESS_UNHEALTHY")
        admission = snapshot.get("admission", {})
        if admission.get("wallets_throttled", 0):
            codes.add("ADMISSION_THROTTLED")
        if admission.get("wallets_paused", 0):
            codes.add("ADMISSION_PAUSED")
        if self.history:
            prior_sizes = self.history[-1].get("database_sizes_bytes", {})
            sizes = snapshot.get("database_sizes_bytes", {})
            if any(sizes.get(key, 0) - prior_sizes.get(key, 0) >=
                   self.growth_warning_bytes for key in sizes):
                codes.add("DATABASE_GROWTH_ANOMALOUS")
            evidence_name = "archive.sqlite3"
            if (sizes.get(evidence_name, 0) - prior_sizes.get(evidence_name, 0) >=
                    self.growth_warning_bytes):
                codes.add("EVIDENCE_ARCHIVE_GROWTH_ANOMALOUS")
        emitted = {
            code for code in codes
            if (code not in self._active_codes or
                self._evaluation_number - self._last_emitted.get(code, 0) >=
                self.warning_cooldown_cycles)
        }
        for code in emitted:
            self._last_emitted[code] = self._evaluation_number
        self._active_codes = codes
        self.history.append(snapshot)
        self.history = self.history[-max(3, self.repeat_cycles):]
        return tuple(sorted(emitted))


class WalletRpcEnduranceRunnerV1:
    """Bounded single-process coordinator with durable restart metadata."""

    def __init__(self, *, shadow_root, wallets, provider, quote_policy,
                 replay_quote_policy, duration_seconds, cycle_interval_seconds,
                 drain_duration_seconds=300.0, report_path=None, config=None,
                 bootstrap_history=1,
                 now=utc_now_datetime, monotonic=time.monotonic,
                 sleep=time.sleep, process=None):
        assert_endurance_safe(provider)
        if (not math.isfinite(duration_seconds) or duration_seconds <= 0 or
                duration_seconds > MAX_DURATION_SECONDS):
            raise EnduranceConfigurationError("invalid bounded duration")
        if (not math.isfinite(cycle_interval_seconds) or
                cycle_interval_seconds < 0):
            raise EnduranceConfigurationError("invalid cycle interval")
        if (not math.isfinite(drain_duration_seconds) or
                not 0 <= drain_duration_seconds <= 3600):
            raise EnduranceConfigurationError(
                "drain duration must be between 0 and 3600 seconds")
        self.wallets = tuple(sorted({solana_address(item) for item in wallets}))
        if not 1 <= len(self.wallets) <= MAX_WALLETS:
            raise EnduranceConfigurationError("endurance requires 1 to 5 wallets")
        self.paths = EndurancePathsV1.create(
            shadow_root, report_path=report_path)
        self.paths.root.mkdir(parents=True, exist_ok=True)
        self.duration_seconds = float(duration_seconds)
        self.cycle_interval_seconds = float(cycle_interval_seconds)
        self.drain_duration_seconds = float(drain_duration_seconds)
        self.now = now
        self.monotonic = monotonic
        self.sleep = sleep
        self.process = process or psutil.Process()
        self.quote_policy = quote_policy
        self.replay_quote_policy = replay_quote_policy
        self.config = config or default_pipeline_config()
        self.bootstrap_history = bootstrap_history
        self.code_head = _code_head()
        self.session_id = uuid.uuid4().hex
        self.errors = []
        self._drain_summary = {
            "drain_started_at": None,
            "drain_finished_at": None,
            "drain_duration_seconds": 0.0,
            "pending_before": 0,
            "pending_after": 0,
            "retry_wait_before": 0,
            "retry_wait_after": 0,
            "evidence_missing_before": 0,
            "evidence_missing_after": 0,
            "drain_stop_reason": "NOT_STARTED",
        }
        self._durations = [row.get("last_cycle_duration_seconds", 0.0)
                           for row in _read_jsonl(self.paths.telemetry)]
        self._prior_telemetry = _read_jsonl(self.paths.telemetry)
        self._rpc_baseline = (self._prior_telemetry[-1].get("rpc", {})
                              if self._prior_telemetry else {})
        self._rss_max = max(
            [self.process.memory_info().rss] +
            [row.get("resources", {}).get("rss_max_bytes", 0)
             for row in self._prior_telemetry])
        lock = self.paths.root / "state" / "campaign-state.json.writer.lock"
        self._preexisting_lock = lock.exists()
        self.runtime = WalletRpcShadowRuntimeV1(
            shadow_root=self.paths.root, wallets=self.wallets,
            provider=provider, quote_policy=quote_policy,
            replay_quote_policy=replay_quote_policy,
            config=self.config, bootstrap_history=bootstrap_history,
            now=lambda: _utc(self.now()))
        if self.runtime.execution_enabled is not False:
            self.runtime.close()
            raise EnduranceConfigurationError("runtime execution must be disabled")
        self.start_metadata = self._start_metadata()
        configured_drain = self.start_metadata.get("config", {}).get(
            "drain_duration_seconds", self.drain_duration_seconds)
        if float(configured_drain) != self.drain_duration_seconds:
            self.runtime.close()
            raise EnduranceConfigurationError(
                "restart drain duration contradicts durable metadata")
        self.run_id = self.start_metadata["run_id"]
        self.expected_finish = _parse_utc(
            self.start_metadata["expected_finish_at_utc"])
        self.initial_sizes = self.start_metadata["database_sizes_initial_bytes"]
        self.initial_rss = self.start_metadata["rss_initial_bytes"]
        self._prepare_process_metadata()
        self.monitor = HealthMonitorV1(self._prior_telemetry)
        if self._preexisting_lock:
            self._warning("STALE_WRITER_LOCK", context={
                "path": str(lock.relative_to(self.paths.root))})

    def _start_metadata(self):
        if self.paths.start.exists():
            value = _read_json(self.paths.start)
            if (value.get("schema_version") != ENDURANCE_SCHEMA or
                    tuple(value.get("wallets", ())) != self.wallets or
                    value.get("shadow_root") != str(self.paths.root) or
                    value.get("code_head") != self.code_head):
                raise EnduranceConfigurationError(
                    "restart metadata contradicts the requested endurance run")
            return value
        started = self.now()
        value = {
            "schema_version": ENDURANCE_SCHEMA,
            "run_id": uuid.uuid4().hex,
            "code_head": self.code_head,
            "start_timestamp_utc": _utc(started),
            "expected_finish_at_utc": _utc(
                started + timedelta(seconds=self.duration_seconds)),
            "planned_duration_seconds": self.duration_seconds,
            "wallets": list(self.wallets),
            "wallet_count": len(self.wallets),
            "shadow_root": str(self.paths.root),
            "execution_enabled": False,
            "config": {
                "cycle_interval_seconds": self.cycle_interval_seconds,
                "drain_duration_seconds": self.drain_duration_seconds,
                "bootstrap_history": self.bootstrap_history,
            },
            "rss_initial_bytes": self.process.memory_info().rss,
            "database_sizes_initial_bytes": self.runtime._database_sizes(),
        }
        _write_json(self.paths.start, value)
        _write_json(self.paths.expected_stop, {
            "schema_version": PROCESS_SCHEMA,
            "run_id": value["run_id"],
            "expected_finish_at_utc": value["expected_finish_at_utc"],
            "planned_duration_seconds": self.duration_seconds,
            "graceful_stop_file": str(self.paths.stop_request),
        })
        return value

    def _prepare_process_metadata(self):
        for path in (self.paths.stdout, self.paths.stderr,
                     self.paths.telemetry, self.paths.warnings):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch(exist_ok=True)
        sessions = [row for row in _read_jsonl(self.paths.sessions)
                    if row.get("event") == "SESSION_STARTED"]
        self.session_number = len(sessions) + 1
        started = {
            "schema_version": PROCESS_SCHEMA,
            "event": "SESSION_STARTED",
            "run_id": self.run_id,
            "session_id": self.session_id,
            "session_number": self.session_number,
            "restart_count": self.session_number - 1,
            "pid": os.getpid(),
            "timestamp_utc": _utc(self.now()),
            "execution_enabled": False,
        }
        _append_jsonl(self.paths.sessions, started)
        _write_json(self.paths.pid, started | {
            "status": "RUNNING",
            "expected_finish_at_utc": self.start_metadata[
                "expected_finish_at_utc"],
        })

    def _warning(self, code, *, context=None, severity="WARNING"):
        value = {
            "schema_version": WARNING_SCHEMA,
            "warning_id": _digest([
                self.run_id, self.session_id, code, _utc(self.now()), context or {}]),
            "run_id": self.run_id,
            "session_id": self.session_id,
            "timestamp_utc": _utc(self.now()),
            "code": code,
            "severity": severity,
            "context": context or {},
        }
        _append_jsonl(self.paths.warnings, value)
        return value

    def _rpc_totals(self, current):
        keys = {
            "logical_calls", "signature_calls", "transaction_calls", "attempts",
            "retries", "rate_limits", "timeouts", "errors", "elapsed_ms",
            "evidence_cache_hits",
        }
        result = {key: self._rpc_baseline.get(key, 0) + current.get(key, 0)
                  for key in keys}
        result["max_call_ms"] = max(
            self._rpc_baseline.get("max_call_ms", 0), current.get("max_call_ms", 0))
        return dict(sorted(result.items()))

    def _per_wallet_counts(self):
        counts = {wallet: {"discovered": 0, "hydrated": 0}
                  for wallet in self.wallets}
        rows = self.runtime.stores.work._connection.execute("""
            SELECT stream.wallet_address,
                   COUNT(DISTINCT membership.signature),
                   COUNT(DISTINCT CASE WHEN signature.last_hydrated_at_utc IS NOT NULL
                                      THEN membership.signature END)
              FROM wallet_rpc_discovery_stream_v1 stream
              JOIN wallet_rpc_generation_v1 generation
                ON generation.stream_id=stream.stream_id
              JOIN wallet_rpc_generation_signature_v1 membership
                ON membership.generation_id=generation.generation_id
              JOIN wallet_rpc_signature_v1 signature
                ON signature.chain=membership.chain
               AND signature.commitment=membership.commitment
               AND signature.signature=membership.signature
          GROUP BY stream.wallet_address
        """)
        for wallet, discovered, hydrated in rows:
            counts[wallet] = {"discovered": int(discovered),
                              "hydrated": int(hydrated)}
        return counts

    def _percentile(self, percentile):
        if not self._durations:
            return 0.0
        ordered = sorted(self._durations)
        position = max(0, math.ceil(percentile * len(ordered)) - 1)
        return ordered[position]

    def _telemetry(self, snapshot):
        duration = float(snapshot.get("last_cycle_duration_seconds", 0.0))
        self._durations.append(duration)
        rss = self.process.memory_info().rss
        self._rss_max = max(self._rss_max, rss)
        rpc = self._rpc_totals(snapshot.get("rpc", {}))
        value = dict(snapshot)
        value.update({
            "schema_version": TELEMETRY_SCHEMA,
            "timestamp_utc": _utc(self.now()),
            "run_id": self.run_id,
            "session_id": self.session_id,
            "session_number": self.session_number,
            "cycles_completed": snapshot.get("discovery_cycles", 0),
            "wallet_signatures": self._per_wallet_counts(),
            "generations_total": sum(snapshot.get("generations", {}).values()),
            "rpc": rpc,
            "cycle_duration_seconds": {
                "last": duration,
                "average": statistics.fmean(self._durations),
                "p50": self._percentile(0.50),
                "p95": self._percentile(0.95),
                "max": max(self._durations),
            },
            "resources": {
                "rss_current_bytes": rss,
                "rss_max_bytes": self._rss_max,
                "rss_delta_bytes": rss - self.initial_rss,
            },
            "execution_enabled": False,
            "checkpoint_failures": self._checkpoint_failures(),
        })
        return value

    def _checkpoint_failure_path(self, name):
        return (self.paths.root / "divergence" / "checkpoints" /
                f"{name}-error.json")

    def _checkpoint_failures(self):
        directory = self.paths.root / "divergence" / "checkpoints"
        if not directory.exists():
            return []
        return [_read_json(path) for path in sorted(
            directory.glob("*-error.json"))]

    @staticmethod
    def _error_details(exc, *, stage):
        value = {
            "type": type(exc).__name__,
            "stage": stage,
            "message": str(exc),
        }
        if isinstance(exc, ShadowEvidenceContradictionError):
            value.update(exc.diagnostic())
            value["stage"] = stage
        return value

    def _persist_telemetry(self, snapshot):
        value = self._telemetry(snapshot)
        _append_jsonl(self.paths.telemetry, value)
        for code in self.monitor.evaluate(value):
            self._warning(code, context={
                "cycle": value["cycles_completed"]})
        return value

    def _sleep_until_cycle(self, seconds, *, stop_at=None):
        stop_at = self.expected_finish if stop_at is None else stop_at
        deadline = self.monotonic() + max(0.0, seconds)
        while self.monotonic() < deadline:
            if self.paths.stop_request.exists() or self.now() >= stop_at:
                return
            self.sleep(min(0.25, max(0.0, deadline - self.monotonic())))

    @staticmethod
    def _drain_counts(snapshot):
        obligations = snapshot.get("obligations", {})
        generations = snapshot.get("generations", {})
        return {
            "pending": int(obligations.get("pending", 0)),
            "retry_wait": int(obligations.get("retry_wait", 0)),
            "scanning": int(generations.get("SCANNING", 0)),
            "evidence_missing": int(snapshot.get("evidence", {}).get(
                "evidence_missing", 0)),
        }

    def _drain(self, latest):
        started = self.now()
        before = self._drain_counts(latest)
        deadline = started + timedelta(seconds=self.drain_duration_seconds)
        reason = "GRACE_EXPIRED"
        if before["pending"] + before["retry_wait"] + before["scanning"] == 0:
            reason = "NO_PENDING_ADMITTED_WORK"
        elif self.drain_duration_seconds == 0:
            reason = "GRACE_DISABLED"
        else:
            while (self.now() < deadline and
                   not self.paths.stop_request.exists()):
                snapshot = self.runtime.cycle(discovery_mode="EXISTING_ONLY")
                latest = self._persist_telemetry(snapshot)
                after = self._drain_counts(latest)
                if (after["pending"] + after["retry_wait"] +
                        after["scanning"] == 0):
                    reason = "DRAINED"
                    break
                remaining = max(0.0, (deadline - self.now()).total_seconds())
                if remaining <= 0:
                    break
                self._sleep_until_cycle(min(
                    max(0.25, self.cycle_interval_seconds), remaining),
                    stop_at=deadline)
            if self.paths.stop_request.exists():
                reason = "MANUAL_STOP"
        finished = self.now()
        after = self._drain_counts(latest)
        self._drain_summary = {
            "drain_started_at": _utc(started),
            "drain_finished_at": _utc(finished),
            "drain_duration_seconds": max(
                0.0, (finished - started).total_seconds()),
            "pending_before": before["pending"],
            "pending_after": after["pending"],
            "retry_wait_before": before["retry_wait"],
            "retry_wait_after": after["retry_wait"],
            "evidence_missing_before": before["evidence_missing"],
            "evidence_missing_after": after["evidence_missing"],
            "drain_stop_reason": reason,
        }
        return latest

    def _checkpoint(self, name, *, shadow_categories=None, bundle=None,
                    comparable=None):
        divergence_path = (self.paths.final_divergence if name == "final" else
                           self.paths.checkpoint_divergence(name))
        if divergence_path.exists():
            return _read_json(divergence_path)
        bundle_path = (self.paths.final_bundle if name == "final" else
                       self.paths.checkpoint_bundle(name))
        if shadow_categories is None:
            shadow_categories = _semantic_categories(self.runtime.stores)
        if bundle is None:
            bundle = self.runtime.export_replay(bundle_path)
        missing_input = any(
            item.evidence is None or item.hydration_error is not None
            for wallet in bundle.wallets for item in wallet.signatures)
        missing_signatures = tuple(
            item.signature for wallet in bundle.wallets
            for item in wallet.signatures
            if item.evidence is None or item.hydration_error is not None)
        if comparable is None:
            comparable = _terminal(bundle, self.runtime.stores)
        with tempfile.TemporaryDirectory(
                prefix="m3m3-wallet-rpc-endurance-replay-") as temporary:
            output = Path(temporary) / "offline"
            replay_report = run_replay(bundle, output)
            replay_stores = _ReplayStores.open(output)
            try:
                replay_categories = _semantic_categories(replay_stores)
            finally:
                replay_stores.close()
        divergence = compare_semantic_categories(
            shadow_categories, replay_categories,
            missing_input=missing_input,
            missing_signatures=missing_signatures,
            comparable=(comparable and replay_report["status"] == "COMPLETE"))
        divergence.update({
            "run_id": self.run_id,
            "checkpoint": name,
            "timestamp_utc": _utc(self.now()),
            "source_bundle_id": bundle.bundle_id,
            "source_bundle_path": str(bundle_path),
            "replay_status": replay_report["status"],
            "semantic_digest": replay_report["semantic_digest"],
            "missing_input": replay_report["missing_input"],
        })
        replay_report_path = (self.paths.root / "replay" / "final-replay-report.json"
                              if name == "final" else
                              self.paths.checkpoint_replay_report(name))
        _write_json(replay_report_path, replay_report)
        _write_json(divergence_path, divergence)
        if divergence["global_result"].startswith("DIVERGED"):
            self._warning("REPLAY_DIVERGENCE", severity="ERROR", context={
                "checkpoint": name,
                "categories": sorted(category for category, value in
                                     divergence["categories"].items()
                                     if value["status"] == "DIVERGED")})
        return divergence

    def _periodic_checkpoint(self, name):
        try:
            return self._checkpoint(name)
        except (ShadowEvidenceContradictionError,
                ShadowExecutionProhibitedError, sqlite3.DatabaseError):
            raise
        except (OSError, ValueError, RuntimeError) as exc:
            error = self._error_details(
                exc, stage=f"{name.upper()}_CHECKPOINT")
            failure = {
                "schema_version": DIVERGENCE_SCHEMA,
                "run_id": self.run_id,
                "checkpoint": name,
                "timestamp_utc": _utc(self.now()),
                "status": "ERROR",
                "recoverable": True,
                "error": error,
            }
            _write_json(self._checkpoint_failure_path(name), failure)
            self.errors.append(error)
            self._warning("CHECKPOINT_FAILED", severity="ERROR", context={
                "checkpoint": name,
                "stage": error["stage"],
                "error_type": error["type"],
                "message": error["message"],
            })
            return None

    def _checkpoint_if_due(self, telemetry):
        evidence = telemetry.get("evidence", {})
        if (evidence.get("evidence_captured", 0) > 0 and
                evidence.get("evidence_missing", 0) == 0 and
                not self.paths.checkpoint_divergence("first").exists() and
                not self._checkpoint_failure_path("first").exists()):
            self._periodic_checkpoint("first")
        start = _parse_utc(self.start_metadata["start_timestamp_utc"])
        midpoint = start + timedelta(seconds=(
            self.start_metadata["planned_duration_seconds"] / 2))
        if (self.now() >= midpoint and
                not self.paths.checkpoint_divergence("midpoint").exists() and
                not self._checkpoint_failure_path("midpoint").exists()):
            self._periodic_checkpoint("midpoint")

    def _session_end(self, *, clean, error=None):
        value = {
            "schema_version": PROCESS_SCHEMA,
            "event": "SESSION_STOPPED",
            "run_id": self.run_id,
            "session_id": self.session_id,
            "session_number": self.session_number,
            "pid": os.getpid(),
            "timestamp_utc": _utc(self.now()),
            "clean_shutdown": bool(clean),
            "error": error,
            "execution_enabled": False,
        }
        _append_jsonl(self.paths.sessions, value)
        _write_json(self.paths.pid, value | {"status": "STOPPED"})

    def _final_report(self, telemetry, divergence, *, clean_shutdown):
        ended = self.now()
        started = _parse_utc(self.start_metadata["start_timestamp_utc"])
        sizes = telemetry.get("database_sizes_bytes", {})
        initial = self.initial_sizes
        warnings = _read_jsonl(self.paths.warnings)
        sessions = [row for row in _read_jsonl(self.paths.sessions)
                    if row.get("event") == "SESSION_STARTED"]
        durations = telemetry.get("cycle_duration_seconds", {})
        actual = max(0.0, (ended - started).total_seconds())
        obligations = telemetry.get("obligations", {})
        report = {
            "schema_version": FINAL_REPORT_SCHEMA,
            "run_id": self.run_id,
            "code_head": self.code_head,
            "start_timestamp_utc": self.start_metadata["start_timestamp_utc"],
            "end_timestamp_utc": _utc(ended),
            "expected_finish_at_utc": self.start_metadata[
                "expected_finish_at_utc"],
            "planned_duration_seconds": self.start_metadata[
                "planned_duration_seconds"],
            "actual_duration_seconds": actual,
            "sessions": len(sessions),
            "restart_count": max(0, len(sessions) - 1),
            "wallets": list(self.wallets),
            "wallet_count": len(self.wallets),
            "cycles": telemetry.get("cycles_completed", 0),
            "signatures": {
                "discovered": telemetry.get("signatures_discovered", 0),
                "hydrated": telemetry.get("signatures_hydrated", 0),
                "per_wallet": telemetry.get("wallet_signatures", {}),
            },
            "obligations": obligations,
            "generations": telemetry.get("generations", {}),
            "boundary_confidence": telemetry.get("boundary_confidence", {}),
            "effects": telemetry.get("effects_by_type", {}),
            "lineages": telemetry.get("lineages", {}),
            "active_lineages": telemetry.get("lineages_active", 0),
            "active_market_watches": telemetry.get("market_watches_active", 0),
            "rpc": telemetry.get("rpc", {}),
            "evidence": telemetry.get("evidence", {}),
            "backlog": telemetry.get("backlog", {}),
            "admission": telemetry.get("admission", {}),
            "oldest_pending_age_seconds": telemetry.get(
                "oldest_pending_age_seconds", 0),
            "resources": {
                "rss_initial_bytes": self.initial_rss,
                "rss_final_bytes": telemetry.get("resources", {}).get(
                    "rss_current_bytes", 0),
                "rss_max_bytes": telemetry.get("resources", {}).get(
                    "rss_max_bytes", 0),
                "rss_delta_bytes": telemetry.get("resources", {}).get(
                    "rss_current_bytes", 0) - self.initial_rss,
                "database_sizes_initial_bytes": initial,
                "database_sizes_final_bytes": sizes,
                "database_growth_bytes": {
                    key: sizes.get(key, 0) - initial.get(key, 0)
                    for key in sorted(set(initial) | set(sizes))},
                "evidence_archive_growth_bytes": (
                    sizes.get("archive.sqlite3", 0) -
                    initial.get("archive.sqlite3", 0)),
                "telemetry_bytes": (
                    self.paths.telemetry.stat().st_size
                    if self.paths.telemetry.exists() else 0),
            },
            "performance": {
                "signatures_per_second": (
                    telemetry.get("signatures_discovered", 0) /
                    max(actual, 0.000001)),
                "obligations_per_second": (
                    sum(obligations.values()) / max(actual, 0.000001)),
                "cycle_duration_seconds": durations,
                "rpc_elapsed_ms": telemetry.get("rpc", {}).get("elapsed_ms", 0),
                "rpc_max_call_ms": telemetry.get("rpc", {}).get("max_call_ms", 0),
            },
            "warnings": {
                "total": len(warnings),
                "by_code": dict(sorted(Counter(
                    item["code"] for item in warnings).items())),
            },
            "errors": list(self.errors),
            "checkpoint_failures": self._checkpoint_failures(),
            "drain": dict(self._drain_summary),
            "replay_status": None if divergence is None else divergence.get(
                "replay_status"),
            "divergence_global_result": (
                "INCOMPLETE" if divergence is None else
                divergence["global_result"]),
            "divergence_by_category": (
                {} if divergence is None else {
                    key: value["status"] for key, value in
                    divergence["categories"].items()}),
            "execution_enabled": False,
            "clean_shutdown": bool(clean_shutdown),
        }
        _write_json(self.paths.final_report, report)
        return report

    def run(self):
        print(json.dumps({
            "event": "ENDURANCE_STARTED", "run_id": self.run_id,
            "pid": os.getpid(), "wallets": len(self.wallets),
            "execution_enabled": False,
        }, sort_keys=True), flush=True)
        latest = None
        divergence = None
        clean = False
        error = None
        stage = "LIVE_CYCLE"
        try:
            while (self.now() < self.expected_finish and
                   not self.paths.stop_request.exists()):
                try:
                    snapshot = self.runtime.cycle()
                except (ShadowEvidenceContradictionError,
                        ShadowExecutionProhibitedError,
                        WalletRpcAdmissionInvariantError,
                        sqlite3.DatabaseError):
                    raise
                except Exception as exc:
                    error = self._error_details(exc, stage="LIVE_CYCLE")
                    self.errors.append(error)
                    snapshot = self.runtime.telemetry(status="ERROR")
                latest = self._persist_telemetry(snapshot)
                self._checkpoint_if_due(latest)
                remaining = max(0.0, (
                    self.expected_finish - self.now()).total_seconds())
                self._sleep_until_cycle(min(
                    self.cycle_interval_seconds, remaining))
            if latest is None:
                latest = self._persist_telemetry(
                    self.runtime.telemetry(status="STOPPED"))
            if (self.paths.stop_request.exists() and
                    self.now() < self.expected_finish):
                self.runtime.close()
                self.runtime = None
                lock = (self.paths.root / "state" /
                        "campaign-state.json.writer.lock")
                clean = not lock.exists()
                paused = {
                    "schema_version": FINAL_REPORT_SCHEMA,
                    "status": "PAUSED",
                    "run_id": self.run_id,
                    "session_id": self.session_id,
                    "timestamp_utc": _utc(self.now()),
                    "cycles": latest.get("cycles_completed", 0),
                    "clean_shutdown": clean,
                    "execution_enabled": False,
                }
                _write_json(
                    self.paths.root / "reports" /
                    f"session-{self.session_number}.json", paused)
                return paused
            stage = "BOUNDED_DRAIN"
            latest = self._drain(latest)
            stage = "FINAL_SHADOW_SNAPSHOT"
            shadow_categories = _semantic_categories(self.runtime.stores)
            stage = "FINAL_BUNDLE_EXPORT"
            bundle = self.runtime.export_replay(self.paths.final_bundle)
            stage = "FINAL_TERMINAL_CHECK"
            comparable = _terminal(bundle, self.runtime.stores)
            stage = "FINAL_RUNTIME_CLOSE"
            self.runtime.close()
            self.runtime = None
            stage = "FINAL_REPLAY_CHECKPOINT"
            divergence = self._checkpoint(
                "final", shadow_categories=shadow_categories,
                bundle=bundle, comparable=comparable)
            lock = self.paths.root / "state" / "campaign-state.json.writer.lock"
            clean = not lock.exists()
            stage = "FINAL_REPORT"
            report = self._final_report(
                latest, divergence, clean_shutdown=clean)
            return report
        except Exception as exc:
            error = self._error_details(exc, stage=stage)
            self.errors.append(error)
            try:
                self._warning("PROCESS_UNHEALTHY", severity="ERROR",
                              context=error)
            except OSError:
                pass
            if self.runtime is not None:
                try:
                    self.runtime.close()
                finally:
                    self.runtime = None
            if latest is None:
                latest = {
                    "cycles_completed": 0, "obligations": {},
                    "database_sizes_bytes": {}, "resources": {},
                    "cycle_duration_seconds": {},
                }
            self._final_report(latest, divergence, clean_shutdown=False)
            raise
        finally:
            self._session_end(clean=clean, error=error)
            print(json.dumps({
                "event": "ENDURANCE_STOPPED", "run_id": self.run_id,
                "clean_shutdown": clean, "error": error,
                "execution_enabled": False,
            }, sort_keys=True), flush=True)


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run",))
    parser.add_argument("--shadow-root", type=Path, required=True)
    cohort = parser.add_mutually_exclusive_group(required=True)
    cohort.add_argument("--wallet-registry", type=Path)
    cohort.add_argument("--wallet-file", type=Path)
    parser.add_argument("--max-wallets", type=int, default=MAX_WALLETS)
    parser.add_argument("--duration", type=parse_duration, required=True)
    parser.add_argument("--cycle-interval", type=float, default=10.0)
    parser.add_argument(
        "--drain-duration", type=parse_drain_duration, default=300.0)
    parser.add_argument("--report-path", type=Path)
    parser.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument("--rpc-min-interval", type=float, default=0.0)
    parser.add_argument("--bootstrap-history", type=int, default=1)
    parser.add_argument("--quote-spl", action="append", default=[])
    parser.add_argument("--quote-native", action="store_true")
    parser.add_argument("--allow-nonsigner", action="store_true")
    parser.add_argument("--discovery-pages", type=int, default=2)
    parser.add_argument("--discovery-page-limit", type=int, default=10)
    parser.add_argument("--signature-budget", type=int, default=20)
    parser.add_argument("--hydration-budget", type=int, default=20)
    parser.add_argument("--per-wallet-budget", type=int, default=5)
    parser.add_argument("--processing-budget", type=int, default=20)
    parser.add_argument("--admission-low-water", type=int, default=20)
    parser.add_argument("--admission-high-water", type=int, default=40)
    parser.add_argument(
        "--admission-throttled-page-depth", type=int, default=2)
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        wallets = select_wallets(
            wallet_registry=args.wallet_registry, wallet_file=args.wallet_file,
            max_wallets=args.max_wallets)
        endpoint = os.getenv(args.rpc_url_env, "").strip()
        if not endpoint:
            raise EnduranceConfigurationError(
                f"RPC configuration environment variable is missing: {args.rpc_url_env}")
        if not args.quote_spl and not args.quote_native:
            raise EnduranceConfigurationError(
                "at least one explicit quote asset is required")
        live_policy = SolanaTradeDetectionPolicyV1.create(
            spl_mints=tuple(sorted(set(args.quote_spl))),
            include_native=args.quote_native,
            require_wallet_signer=not args.allow_nonsigner)
        replay_policy = ReplayQuotePolicyV1(
            tuple(sorted(set(args.quote_spl))), args.quote_native,
            not args.allow_nonsigner)
        provider = SolanaWalletActivityRpcV1(
            endpoint, timeout=args.timeout, retries=args.retries,
            min_interval=args.rpc_min_interval)
        config = default_pipeline_config(
            discovery_pages=args.discovery_pages,
            discovery_page_limit=args.discovery_page_limit,
            signature_budget=args.signature_budget,
            hydration_budget=args.hydration_budget,
            per_wallet_budget=args.per_wallet_budget,
            processing_budget=args.processing_budget,
            admission_low_water=args.admission_low_water,
            admission_high_water=args.admission_high_water,
            admission_throttled_page_depth=
            args.admission_throttled_page_depth)
        runner = WalletRpcEnduranceRunnerV1(
            shadow_root=args.shadow_root, wallets=wallets, provider=provider,
            quote_policy=live_policy, replay_quote_policy=replay_policy,
            duration_seconds=args.duration,
            cycle_interval_seconds=args.cycle_interval,
            drain_duration_seconds=args.drain_duration,
            report_path=args.report_path, config=config,
            bootstrap_history=args.bootstrap_history)
        report = runner.run()
        return 0 if report["clean_shutdown"] else 2
    except (OSError, ValueError, RuntimeError) as exc:
        print(json.dumps({
            "event": "ENDURANCE_REJECTED", "error_type": type(exc).__name__,
            "execution_enabled": False,
        }, sort_keys=True), flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
