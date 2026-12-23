"""Compare steady-state capture cycles and checkpoint audits on synthetic shadow stores."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

from scripts.benchmark_prospective_evidence_capture_v1 import T0, _entry, _snapshot, _utc
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, _atomic_json, build_checkpoint_v1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import (
    ProspectiveCaptureConfigV1, ProspectiveEvidenceCaptureV1,
)
from m3m3.decision.outcome_observation_v1 import (
    FusedMarketEvidenceReaderV1, MissingMarketEvidenceReaderV1, observe_decision_outcome_v1,
)
from m3m3.decision.prospective_evidence_contract_v1 import (
    PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1, prospective_capture_task_id_v1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    GENESIS_HASH_V1, SHADOW_DECISION_LEDGER_SCHEMA_V1, ShadowDecisionLedgerEntryV1,
)
from m3m3.storage.feature_evidence_v1 import SCHEMA_SQL as FEATURE_SCHEMA
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.fused_v1 import open_fused_v1
from m3m3.storage.outcome_observation_v1 import (
    OUTCOME_TASK_SCHEMA_V1, OutcomeObservationStoreV1, _observation_json, outcome_task_id_v1,
)
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureStateStoreV1
from m3m3.storage.shadow_decision_ledger_v1 import SCHEMA_SQL as LEDGER_SCHEMA


SIZES = (10_000, 50_000, 100_000, 200_000)
SCRATCH = Path("c1-cost-scratch")
BOUNDARY = _utc(T0 + timedelta(hours=2))
RECORDED = _utc(T0 + timedelta(hours=1, minutes=5))
DUE_DECISIONS = 200
LATE_DECISIONS = 25
WARM_BOUNDARY = _utc(T0 + timedelta(hours=2, seconds=-1))


def due_token(index):
    return f"DueToken{index % 50:05d}111111111111111111111"


def late_token(index):
    return f"LateToken{index:05d}111111111111111111111"


class Stages:
    def __init__(self):
        self.seconds = Counter()

    @contextmanager
    def stage(self, name):
        started = perf_counter()
        try:
            yield
        finally:
            self.seconds[name] += perf_counter() - started


def seed_feature(path, size):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(FEATURE_SCHEMA)
        def rows():
            for i in range(size // 20):
                for component in ("activity", "security"):
                    for state in ("PENDING", "UNAVAILABLE"):
                        ident = f"{i}-{component}-{state}"
                        yield (ident, f"acquisition-{i}", component, "solana", "mainnet",
                               f"token-{i}", *([_utc(T0)] * 4), "synthetic", "synthetic",
                               f"source-{i}", state, 0.0, '{"reason_codes":[]}', "synthetic")
        db.executemany("""
            INSERT INTO feature_evidence_snapshot_v1
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, rows())


def seed(paths, capture, size, *, real_work=False):
    policy = capture.config.capture_policy
    outcome_policy = capture.config.outcome_policy
    created = _utc(T0)
    seed_feature(paths.feature_root / "feature-evidence.sqlite3", size)
    ledger_path = paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3"
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    paths.market_db.parent.mkdir(parents=True, exist_ok=True)
    # Every token has history. Missing tasks have an old point outside all
    # windows. The successful tasks share a realistic five-point series.
    tokens = tuple(f"SyntheticToken{i:05d}111111111111111111111" for i in range(1000))
    due_seconds = 7200 - policy.horizons_seconds[0]
    with closing(open_fused_v1(paths.market_db)) as db, db:
        for i, token in enumerate(tokens):
            for sec in (0, *policy.horizons_seconds) if i % 100 < 13 else (-300,):
                _snapshot(db, token, sec, 100 + sec // 60)
        if real_work:
            for i in range(50):
                _snapshot(db, due_token(i), due_seconds, 100)

    counts = Counter()
    previous_hash, last_id = GENESIS_HASH_V1, None
    decisions = size // len(policy.horizons_seconds)
    with (
        closing(sqlite3.connect(ledger_path)) as ledger,
        FusedMarketEvidenceReaderV1(paths.market_db) as evidence,
        ProspectiveCaptureStateStoreV1(capture.paths.capture_state_db,
                                       run_id=capture.run_id, policy=policy) as state,
        OutcomeObservationStoreV1(capture.paths.outcome_db) as outcomes,
    ):
        ledger.executescript(LEDGER_SCHEMA)
        s, o = state._connection, outcomes._connection
        s.execute("BEGIN")
        o.execute("BEGIN")
        for i in range(decisions):
            waiting = real_work and i >= decisions - DUE_DECISIONS
            late = real_work and 13 <= i < 13 + LATE_DECISIONS
            token = due_token(i) if waiting else late_token(i) if late else tokens[i % len(tokens)]
            content = _entry(i, token).content
            if waiting:
                content = replace(content, evaluated_at_utc=_utc(T0 + timedelta(seconds=due_seconds)))
            entry = ShadowDecisionLedgerEntryV1.seal(content, sequence=i + 1,
                        created_at_utc=created, previous_entry_hash=previous_hash)
            ledger.execute(
                "INSERT INTO shadow_decision_ledger_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)",
                (entry.sequence, entry.ledger_entry_id, content.chain, content.network,
                 token, content.evaluation_id, content.evaluated_at_utc,
                 content.analytical_decision, content.risk_decision,
                 json.dumps(content.to_dict(), sort_keys=True, separators=(",", ":")),
                 created, previous_hash, entry.entry_hash, content.schema_version),
            )
            previous_hash, last_id = entry.entry_hash, entry.ledger_entry_id
            missing = i % 100 >= 13
            for horizon in policy.horizons_seconds:
                observation = None if waiting else observe_decision_outcome_v1(
                    entry, horizon_seconds=horizon,
                    evidence=MissingMarketEvidenceReaderV1() if missing else evidence,
                    evaluation_boundary_utc=RECORDED, recorded_at_utc=RECORDED,
                    policy=outcome_policy,
                )
                capture_state = "WAITING_HORIZON" if waiting else "MISSING_INPUT" if missing else "OUTCOME_RECORDED"
                outcome_state = "WAITING_HORIZON" if waiting else "MISSING_INPUT" if missing else "RECORDED"
                counts[capture_state] += 1
                capture_id = prospective_capture_task_id_v1(last_id, horizon, policy.policy_digest)
                outcome_id = outcome_task_id_v1(last_id, horizon, outcome_policy.policy_digest)
                error = "REFERENCE_EVIDENCE_MISSING" if missing and not waiting else None
                target = _utc(T0 + timedelta(seconds=due_seconds + horizon)) if waiting else observation.target_at_utc
                observation_id = observation.observation_id if observation is not None else None
                scheduled_at = content.evaluated_at_utc
                updated = WARM_BOUNDARY if waiting else RECORDED
                s.execute("""
                    INSERT INTO prospective_capture_task_v1
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,?,?,?,?,?)
                """, (capture_id, entry.sequence, last_id, content.evaluation_id,
                      content.chain, content.network, token, content.analytical_decision,
                      content.risk_decision, scheduled_at, horizon, target,
                      policy.policy_digest, capture_state, observation_id, error,
                      int(not waiting), scheduled_at, updated, PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1))
                s.executemany("""
                    INSERT INTO prospective_capture_transition_v1(task_id,from_state,to_state,
                        reason_code,transitioned_at_utc,observation_id) VALUES(?,?,?,?,?,?)
                """, ((capture_id, None, "DISCOVERED", "DECISION_DISCOVERED", scheduled_at, None),
                      (capture_id, "DISCOVERED" if waiting else "OBSERVABLE", capture_state,
                       "HORIZON_NOT_REACHED" if waiting else "OUTCOME_APPENDED", updated, observation_id)))
                o.execute("""
                    INSERT INTO outcome_observation_task_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (outcome_id, last_id, content.evaluation_id, content.chain, content.network,
                      token, horizon, target, outcome_policy.policy_digest,
                      outcome_state, int(not waiting), observation_id, error, scheduled_at, updated,
                      OUTCOME_TASK_SCHEMA_V1))
                if waiting:
                    continue
                o.execute("""
                    INSERT INTO outcome_observation_v1(
                        observation_id,ledger_entry_id,evaluation_id,chain,network,token_address,
                        horizon_seconds,decision,risk_decision,status,reference_evidence_id,
                        target_evidence_id,evaluation_boundary_utc,recorded_at_utc,
                        observation_hash,content_json,schema_version)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (observation.observation_id, last_id, content.evaluation_id,
                      content.chain, content.network, token, horizon, content.analytical_decision,
                      content.risk_decision, observation.status.value,
                      None if missing else observation.reference.evidence_id,
                      None if missing else observation.target.evidence_id, RECORDED, RECORDED,
                      observation.observation_hash, _observation_json(observation),
                      observation.schema_version))
        s.execute("UPDATE prospective_capture_meta_v1 SET cursor_sequence=?, cursor_entry_id=?",
                  (decisions, last_id))
        ledger.execute("INSERT INTO shadow_decision_ledger_verified_v1 VALUES(1,?,?,?,?)",
                       (decisions, last_id, previous_hash, RECORDED))
        ledger.execute("INSERT INTO shadow_decision_ledger_head_v1 VALUES('GLOBAL_APPEND_ORDER_V1',?,?,?,?,?)",
                       (decisions, last_id, previous_hash, RECORDED, SHADOW_DECISION_LEDGER_SCHEMA_V1))
        s.commit()
        o.commit()
        ledger.commit()
    return dict(counts)


def idle_capture(capture, counts):
    capture.start()
    capture_stages = Stages()
    for name in ("_discover", "_reconcile_committed_outcomes", "_refresh_waiting_states",
                 "_requeue_late_evidence", "_process_ready", "_sufficiency_report"):
        original = getattr(capture, name)
        def timed(*args, _method=original, _name=name, **kwargs):
            with capture_stages.stage(_name):
                return _method(*args, **kwargs)
        setattr(capture, name, timed)
    try:
        # Bootstrap old-store retry and summary metadata before steady-state timing.
        capture.cycle(boundary_utc=BOUNDARY)
        capture_stages.seconds.clear()
        started = perf_counter()
        payload = capture.cycle(boundary_utc=BOUNDARY)
        cycle_seconds = perf_counter() - started
    finally:
        capture.close(clean_shutdown=False, verify_sources=False)
    assert payload["counts_by_state"] == counts
    return {"capture_seconds": cycle_seconds, "capture_stages_seconds": dict(capture_stages.seconds)}


def run_size(root, size, *, builder_only=False):
    from m3m3.campaign.prospective_calibration_campaign_v1 import (
        CHECKPOINT_SCHEMA, _SignalHealthTail, _checkpoint_integrity_plan, canonical_digest,
    )
    from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1

    paths = CampaignPathsV1.create("c1-bench", root)
    capture = ProspectiveEvidenceCaptureV1(
        root=paths.prospective_root("solana"),
        config=ProspectiveCaptureConfigV1(
            paths.runtime_root("solana"), paths.market_db, "0" * 40,
            dataset_builds_enabled=False, require_source_immutability=False,
        ),
        allow_test_root=True, clock=lambda: BOUNDARY,
    )
    print(f"{size:,} tasks: seed", flush=True)
    counts = seed(paths, capture, size)
    with FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3"):
        pass
    capture_result = {}
    if not builder_only:
        print(f"{size:,} tasks: one capture cycle", flush=True)
        capture_result = idle_capture(capture, counts)
    print(f"{size:,} tasks: one checkpoint audit", flush=True)
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    # Exercise quick_check on the largest seeded database, even if earlier slots are absent.
    integrity_store = max((path for path in stores if path.exists()), key=lambda path: path.stat().st_size)
    predecessor = {
        "schema_version": CHECKPOINT_SCHEMA,
        "campaign_id": paths.campaign_id,
        "checkpoint_id": "benchmark-seed",
        "recorded_at_utc": _utc(T0),
        "sqlite_integrity_rotation_next": stores.index(integrity_store),
    }
    predecessor["checkpoint_digest"] = canonical_digest(predecessor)
    _atomic_json(paths.checkpoint_latest, predecessor)
    stages = Stages()
    signal = _SignalHealthTail()
    started = perf_counter()
    signal.refresh(paths.runtime_root(chain) for chain in ("solana", "robinhood"))
    signal_bootstrap_seconds = perf_counter() - started
    signal_appends = 25 if builder_only else 0
    if signal_appends:
        with ShadowDecisionLedgerStoreV1(capture.config.ledger_db, verify_on_open=False) as ledger:
            for i in range(size // 4, size // 4 + signal_appends):
                ledger.append(_entry(i, due_token(i)).content, created_at_utc=BOUNDARY)
    started = perf_counter()
    result = build_checkpoint_v1(paths, started_at_utc=_utc(T0), profiler=stages, signal_health_tail=signal)
    audit_seconds = perf_counter() - started
    assert result["sqlite_integrity"][integrity_store.resolve().as_posix()]["quick_check"] == "ok"
    assert result["durable_counts"]["feature_snapshots_pending"] == 0
    assert result["temporal_audit"]["violations"] == 0
    assert result["signal_health"]["decisions"] == {"WATCH": size // 4 + signal_appends}
    return {"tasks": size, "states": counts, **capture_result,
            "checkpoint_seconds": audit_seconds, "checkpoint_stages_seconds": dict(stages.seconds),
            "signal_bootstrap_seconds": signal_bootstrap_seconds, "signal_appends": signal_appends,
            "sqlite_integrity_status": result["sqlite_integrity_status"],
            "quick_check_store": integrity_store.name,
            "live_identity_failures": result["identity_audit"]["failures"],
            "feature_rows": size // 5}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=SCRATCH / "benchmark")
    parser.add_argument("--sizes", type=int, nargs="+", default=SIZES)
    parser.add_argument("--builder-only", action="store_true", help="skip idle capture and append a 25-row signal tail")
    baseline = parser.add_mutually_exclusive_group()
    baseline.add_argument("--baseline-root", type=Path, help="checkout of round 1 (45c4226)")
    baseline.add_argument("--baseline-results", type=Path, help="round 1 benchmark.json for the same sizes")
    args = parser.parse_args()
    from scripts.analysis.c1_cost_profile import refuse_live, safe_paths
    out = safe_paths(None, args.out)[1]
    if any(n < 4 or n % 4 for n in args.sizes):
        parser.error("sizes must be positive multiples of the four campaign horizons")
    if args.builder_only and (args.baseline_root is not None or args.baseline_results is not None):
        parser.error("the 25-row signal tail intentionally changes the baseline workload")
    out.mkdir(parents=True, exist_ok=True)
    baseline_results = refuse_live(args.baseline_results) if args.baseline_results is not None else None
    if args.baseline_root is not None:
        baseline_out = out / "baseline"
        baseline_path = refuse_live(args.baseline_root) / "scripts/analysis/c1_cost_bench.py"
        subprocess.run([sys.executable, str(baseline_path),
                        "--out", str(baseline_out), "--sizes", *map(str, args.sizes)], check=True)
        baseline_results = baseline_out / "benchmark.json"
    old = ({row["tasks"]: row for row in json.loads(baseline_results.read_text(encoding="utf-8"))}
           if baseline_results is not None else {})
    if baseline_results is not None and set(args.sizes) - old.keys():
        parser.error("baseline results must contain all requested sizes")
    results = []
    for size in args.sizes:
        with tempfile.TemporaryDirectory(prefix=f"synthetic-{size}-", dir=out) as tmp:
            results.append(run_size(Path(tmp), size, builder_only=args.builder_only))
        if size in old:
            for field in ("states", "live_identity_failures", "feature_rows"):
                assert results[-1][field] == old[size][field], field
            results[-1]["baseline"] = old[size]
        (out / "benchmark.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(results[-1]), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
