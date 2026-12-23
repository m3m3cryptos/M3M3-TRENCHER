"""Run the ordered field-provenance fixture against a local checkout."""
import argparse
from contextlib import closing
from dataclasses import replace
from inspect import signature
import json
from pathlib import Path
import sqlite3
import subprocess
import sys


def collect(checkout, root, head):
    sys.path[:0] = [str(checkout / "src"), str(checkout), str(checkout / "tests/unit")]
    from pytest import MonkeyPatch
    from test_admission_bridge_v1 import TOKENS
    from test_offline_replay_v1 import _acquisition_manager, _at
    from m3m3.campaign.offline_replay_v1 import offline_replay_campaign_v1
    from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPolicyV1, _transition, create_campaign_v1
    from m3m3.dashboard.admission_profiles_v1 import AdmissionProfileStoreV1
    from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1
    from m3m3.decision.evidence_provenance_contract_v1 import EvidenceTimeV1
    from m3m3.decision.materializers.signal_materialization_v1 import (
        SignalMaterializationRepositoriesV1, materialize_signal_sources_v1,
    )
    from m3m3.decision.outcome_observation_v1 import FusedMarketEvidenceReaderV1, observe_decision_outcome_v1
    from m3m3.fusion.v1 import FusionPolicyV1, fuse_observations
    from m3m3.ingestion.gecko.canonical_v1 import normalize_gecko_pool_v1
    from m3m3.ingestion.gecko.normalizer import normalize_pool_payload
    from m3m3.storage.evidence_provenance_comparison_v1 import compare_market_page_v1, comparison_enabled_v1
    from m3m3.storage.fused_v1 import append_fused_snapshot, ensure_fused_v1_schema, load_shadow_source_observations
    from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
    from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1
    from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1

    def query(path, sql):
        with closing(sqlite3.connect(path)) as db:
            return db.execute(sql).fetchall()

    # Observation, source intake, fused publication, bridge receipt, price, liquidity, market cap.
    schedule = ((0, 0, 0, 0, 1, 20_000, 100_000), (60, 80, 81, 90, 2, None, None),
                (300, 325, 326, 330, None, None, 150_000), (360, 374, 375, 380, 3, 30_000, 150_000),
                (620, 622, 623, 631, 4, None, None))
    current = "published_at_utc" in signature(fuse_observations).parameters
    chains = {chain: {"stale_max_age_seconds": 320, "filters": [
        {"field": "liquidity_usd", "enabled": True, "min": 1000, "max": None, "missing_policy": "reject"},
    ]} for chain in TOKENS}
    profile = AdmissionProfileStoreV1(root).update({"operation": "new", "name": "Field fixture", "chains": chains})["saved"]
    policy = CampaignPolicyV1(duration_seconds=3600, gmgn_mode="disabled", minimum_free_disk_bytes=0)
    paths = create_campaign_v1("field-fixture", policy, repository_root=root, code_head=head,
                               created_at_utc=_at(0), admission_digests=dict.fromkeys(TOKENS, profile["digest"]))
    paths.market_root.mkdir(parents=True)
    sqlite3.connect(root / "data/trenches.db").close()
    clock = [_at(0)]
    snapshots = {}
    with MonkeyPatch.context() as patch:
        manager = _acquisition_manager(paths, clock, patch, lambda: None)
        try:
            for observed, ingested, published, receipt, price, liquidity, cap in schedule:
                with closing(open_shadow_v1(paths.market_db)) as db, db:
                    ensure_fused_v1_schema(db)
                    for chain, address in TOKENS.items():
                        raw = {"data": [{"id": "fixture_pool", "type": "pool", "attributes": {
                            "address": "fixture_pool", "base_token_price_usd": price,
                            "reserve_in_usd": liquidity, "market_cap_usd": cap,
                            **({"volume_usd": {"h1": 1000, "h24": 30000}, "transactions": {"h24": {"buys": 30, "sells": 10}}}
                               if observed in {0, 360} else {}),
                        }, "relationships": {"base_token": {"data": {"id": f"fixture_{address}"}}}}]}
                        pool, = normalize_pool_payload(raw, chain=chain, network="mainnet", view="new_pools",
                                                      observed_at_utc=_at(observed), raw_reference="fixture")
                        if current:
                            candidate = normalize_gecko_pool_v1(pool, raw_payload=raw, available_at_utc=_at(ingested))
                        else:
                            candidate = normalize_gecko_pool_v1(pool, raw_payload=raw)
                            candidate = replace(candidate, observation=replace(
                                candidate.observation, time=replace(candidate.observation.time, ingested_at_utc=_at(ingested))))
                        append_shadow_observation(db, candidate)
                        sources = [source for source in load_shadow_source_observations(db) if source.address == address]
                        timing = ({"published_at_utc": _at(published), "source_cutoff_utc": _at(ingested),
                                   "source_highwater": sources[-1].ingest_sequence} if current else {})
                        fused = fuse_observations(sources, fused_at_utc=_at(observed), policy=FusionPolicyV1(840), **timing)
                        append_fused_snapshot(db, fused)
                        snapshots[fused.snapshot.identity.snapshot_id] = [chain, observed]
                if comparison_enabled_v1():
                    with closing(open_shadow_v1(paths.market_db)) as db:
                        comparison = compare_market_page_v1(
                            db, EvidenceTimeV1(_at(published), "market_publication"), minimum_free_disk_bytes=0,
                        )
                    assert not comparison["pending"], comparison
                clock[0] = _at(receipt)
                if observed == 0:
                    manager._open_pipeline()
                else:
                    manager._pipeline_cycle()
            clock[0] = _at(1000)
            drain = manager._drain_checkpoint(max_cycles=3, timeout_seconds=20)
            checkpoint = manager._checkpoint(full_audit=True)["identity_audit"]["status"]
            for bridge in manager.bridges.values():
                bridge.publish_exports()
            replay_inputs, source_heads = manager._freeze_replay_tails()
        finally:
            manager._close_pipeline(clean=True)
        sealed = manager._replay(replay_inputs, timeout_seconds=60, incremental=True)
        for chain, result in sealed.items():
            assert result["status"] == "MATCH" and result["head_entry_hash"] == source_heads[chain]["entry_hash"], result
            result["admission"] = source_heads[chain]["admission"]
        report = paths.root / "reports/replay.json"
        report.write_text(json.dumps({**json.loads(report.read_text(encoding="utf-8")), "chains": sealed}), encoding="utf-8")
    _transition(paths, "CLOSED")
    for source in (paths.market_db, paths.feature_root / "source-history.sqlite3"):
        with closing(sqlite3.connect(source)) as db:
            assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
    replay = offline_replay_campaign_v1(paths, work_dir=root / "replay", executed_code_head=head)
    assert replay["status"] == checkpoint == drain["identity"]["status"] == "MATCH", replay

    trace = {}
    ledger_rows = {}
    for chain, address in TOKENS.items():
        intake = paths.intake_root(chain)
        bridge = intake / "bridge-state.sqlite3"
        journal = [json.loads(row[0]) for row in query(bridge, "SELECT payload_json FROM decision_intake_admission_v1 ORDER BY sequence")]
        triggers = {row[0]: json.loads(row[1]) for row in query(bridge, "SELECT trigger_id,trigger_json FROM decision_intake_trigger_v1")}
        risk = {row[0]: json.loads(row[1]) for row in query(bridge, "SELECT trigger_id,payload_json FROM decision_intake_risk_context_v1")}
        keys = {trigger: [snapshots.get(row["source_row_id"], row["verdict"].get("component")), triggers[trigger]["trigger_kind"]]
                for row in journal for trigger in row["trigger_ids"]}
        ledger_path = paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3"
        ledger_rows[chain] = query(ledger_path, "SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence")
        runtime_state = paths.runtime_root(chain) / "state/runtime.sqlite3"
        trigger_by_entry = dict(query(runtime_state, "SELECT ledger_entry_id,trigger_id FROM shadow_decision_runtime_item_v1"))
        decisions = []
        with (ShadowDecisionLedgerReaderV1(ledger_path) as ledger, FusedMarketEvidenceReaderV1(paths.market_db) as evidence,
              SignalSourceHistoryReaderV1(intake / "source-history.sqlite3") as history):
            for sequence, entry_id in query(ledger_path, "SELECT sequence,ledger_entry_id FROM shadow_decision_ledger_v1 ORDER BY sequence"):
                entry = ledger.get_by_entry_id(entry_id)
                content = entry.content.to_dict()
                trigger_id = trigger_by_entry[entry_id]
                materialized = materialize_signal_sources_v1(
                    repositories=SignalMaterializationRepositoriesV1(history=history),
                    identity=SignalEvaluationIdentityV1(chain, "mainnet", address),
                    evaluated_at_utc=entry.content.evaluated_at_utc,
                    **{name: triggers[trigger_id][name] for name in ("history_cut", "market_snapshot_id")
                       if name in triggers[trigger_id]},
                ).to_dict()
                outcome = observe_decision_outcome_v1(entry, horizon_seconds=300, evidence=evidence,
                                                      evaluation_boundary_utc=_at(1000), recorded_at_utc=_at(1000))
                decisions.append({"sequence": sequence, "key": keys[trigger_id], "trigger": triggers[trigger_id],
                                  "decisions": content["decisions"], "meta": content["meta"],
                                  "sources": materialized["sources"], "risk_context": risk[trigger_id],
                                  "outcome": outcome.to_dict()})
        trace[chain] = {"admission": journal, "decisions": decisions,
                        "acquired_activity": query(paths.feature_root / "source-history.sqlite3",
                            f"SELECT observed_at_utc,persisted_at_utc FROM signal_source_history_v1 "
                            f"WHERE component='activity' AND chain='{chain}' ORDER BY rowid")}
    (root / "ledger-rows.json").write_text(
        json.dumps(ledger_rows, separators=(",", ":"), ensure_ascii=True), encoding="utf-8",
    )
    return {"head": head, "snapshots": snapshots, "chains": trace, "checkpoint": checkpoint, "offline": replay["status"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkout", type=Path)
    parser.add_argument("workspace", type=Path)
    parser.add_argument("head", nargs="?")
    args = parser.parse_args()
    checkout = args.checkout.resolve()
    head = args.head or subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=checkout, text=True).strip()
    args.workspace.mkdir(parents=True, exist_ok=False)
    result = collect(checkout, args.workspace, head)
    (args.workspace / "trace.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
