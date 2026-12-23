from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path, PurePosixPath
import sqlite3
from types import SimpleNamespace

import pytest

from m3m3.campaign import admission_replay_v1 as replay
from m3m3.campaign import candidate_register_v1 as candidate_register
from m3m3.campaign import discard_sample_v1 as discard_sample
from m3m3.campaign import durable_decision_intake_bridge_v1 as intake
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import shadow_decision_runtime_v1 as decision_runtime
from m3m3.campaign.admission_profile_bridge_v1 import CONTRACT_KEY, frozen_admission_v1
from m3m3.campaign.admission_market_v1 import SEMANTICS
from m3m3.campaign.admission_replay_v1 import verify_admission_v1
from m3m3.campaign.durable_decision_intake_bridge_v1 import DurableDecisionIntakeBridgeV1
from m3m3.dashboard import admission_profiles_v1 as profiles
from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1, ShadowRiskSeedV1,
)
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.decision.materializers.codecs_v1 import encode_signal_source_payload_v1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.fusion.v1 import FusionPolicyV1, fuse_observations
from m3m3.ingestion.gecko.canonical_v1 import normalize_gecko_pool_v1
from m3m3.ingestion.gecko.normalizer import normalize_pool_payload
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.fused_v1 import append_fused_snapshot, ensure_fused_v1_schema, load_shadow_source_observations
from m3m3.storage.gecko_shadow_v1 import append_gecko_observation, open_gecko_shadow_v1
from m3m3.storage import decision_intake_bridge_state_v1
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1, SignalSourceHistoryStoreV1


TOKENS = {"solana": "So11111111111111111111111111111111111111112", "robinhood": "0x" + "a" * 40}
HEAD = "a" * 40


def at(seconds):
    return (datetime(2026, 10, 15, 12, tzinfo=timezone.utc) + timedelta(seconds=seconds)).isoformat()


def starter(root, name="active-discovery"):
    store = profiles.AdmissionProfileStoreV1(root)
    entry = next(row for row in store.payload()["profiles"] if row["name"] == name)
    return store.version(entry["versions"][0]["digest"])


def frozen(chain, profile):
    return frozen_admission_v1({
        chain: {"chain": chain, "profile": profile, "digest": profiles.profile_digest(profile)},
    })[chain]


def market_snapshot(path, chain, seconds, *, liquidity=20_000, volume=1_000, swaps=50,
                    captured=None, ingested=None, liquidity_observed=None, published=None, pool_address="fixture_pool",
                    source_only=False, bound_cut=False, market_fields=False, venue=None, fdv=300_000, cap=100_000,
                    include_previous=False):
    token = TOKENS[chain]
    captured = seconds if captured is None else captured
    raw = {"data": [{
        "id": pool_address, "type": "pool",
        "attributes": {
            "address": pool_address, "reserve_in_usd": liquidity,
            "base_token_price_usd": 1, "market_cap_usd": cap,
            "volume_usd": {"h1": volume, "h24": 30_000},
            "transactions": {"h24": {"buys": swaps, "sells": 0}},
        },
        "relationships": {"base_token": {"data": {"id": f"fixture_{token}"}}},
    }]}
    if venue is not None:
        raw["data"][0]["relationships"]["dex"] = {"data": {"id": venue}}
    if market_fields:
        raw["data"][0]["attributes"].update(fdv_usd=fdv, pool_created_at=at(-10))
    pool, = normalize_pool_payload(
        raw, chain=chain, network="mainnet", view="new_pools",
        observed_at_utc=at(captured), raw_reference="fixture",
    )
    if market_fields:
        with closing(open_gecko_shadow_v1(path)) as db, db:
            append_gecko_observation(db, pool, raw_payload=raw, provider_source="LIVE", freshness="FRESH", cache_age_seconds=None)
    with closing(open_shadow_v1(path)) as db, db:
        ensure_fused_v1_schema(db)
        candidate = normalize_gecko_pool_v1(pool, raw_payload=raw)
        if liquidity_observed is not None:
            fields = dict(candidate.observation.features)
            fields["liquidity_usd"] = replace(fields["liquidity_usd"], observed_at=at(liquidity_observed))
            candidate = replace(candidate, observation=replace(candidate.observation, features=fields))
        append_shadow_observation(db, candidate)
        if source_only:
            return None
        identity = candidate.observation.identity
        sources = load_shadow_source_observations(db, identity=(identity.chain, identity.address))
        if not include_previous:
            sources = [item for item in sources if item.observation_id == pool.observation_id]
        cut = {
            "source_cutoff_utc": at(seconds),
            "source_highwater": db.execute("SELECT MAX(rowid) FROM shadow_v1_observations").fetchone()[0],
        } if bound_cut else {}
        snapshot = fuse_observations(sources, fused_at_utc=at(seconds), policy=FusionPolicyV1(180),
                                     published_at_utc=None if published is None else at(published), **cut)
        if ingested is not None:
            db.execute("UPDATE shadow_v1_observations SET ingested_at_utc=? WHERE observation_id=?",
                       (at(ingested), pool.observation_id))
        append_fused_snapshot(db, snapshot)
    return snapshot.snapshot.identity.snapshot_id


def security_source(path, chain, persisted, observed, *, producer_stamp=False):
    source = SignalSourceBindingV1(
        chain, "mainnet", TOKENS[chain], at(observed), "fixture:security", "v1",
        f"fixture-{persisted}", RiskAssessment(
            status="LEGACY_ASSESSMENT", hard_reject=False, risk_score=20,
            quality_score=80, confidence="HIGH", reject_reasons=(),
        ),
    )
    with SignalSourceHistoryStoreV1(path) as store:
        if producer_stamp:
            return store.append(
                component="security", chain=chain, network=source.network, token_address=source.token_address,
                observed_at_utc=source.observed_at_utc, persisted_at_utc=at(persisted),
                source_name=source.source_name, source_version=source.source_version, source_identity=source.source_identity,
                payload={**encode_signal_source_payload_v1("security", source.payload),
                         "producer_available_at_utc": canonical_utc(at(persisted))},
            )
        return append_signal_source_snapshot_v1(
            store, component="security", source=source, persisted_at_utc=at(persisted),
        )


def open_bridge(root, chain, market_db, acquired_db, config, **kwargs):
    return DurableDecisionIntakeBridgeV1(
        root=root, sources=DurableDecisionIntakeSourcePathsV1(fused_snapshots=market_db, source_history=acquired_db),
        chain=chain, network="mainnet", policy=DurableDecisionIntakePolicyV1(
            trigger_every_snapshot=config.material_change_bps is None,
            market_material_change_bps=config.material_change_bps or 100.0,
        ),
        risk_seed=ShadowRiskSeedV1(), code_head=HEAD, allow_test_root=True, admission=config, **kwargs,
    )


def journal(path):
    with closing(sqlite3.connect(path)) as db:
        return [json.loads(row[0]) for row in db.execute(
            "SELECT payload_json FROM decision_intake_admission_v1 ORDER BY sequence",
        )]


def test_k10_profile_changed_under_old_digest(tmp_path):
    record = starter(tmp_path)
    record["profile"]["chains"]["solana"]["filters"][0]["min"] += 1
    with pytest.raises(profiles.AdmissionProfileError, match="Frozen admission digest mismatch"):
        frozen_admission_v1({"solana": {
            "chain": "solana", "digest": record["digest"], "profile": record["profile"],
        }})


def test_admission_ages_field_from_observation_and_replays_the_receipt(tmp_path):
    from m3m3.decision.evidence_provenance_contract_v1 import EvidenceTimeV1
    from m3m3.storage.evidence_provenance_comparison_v1 import compare_market_page_v1, open_comparison_journal_v1
    from m3m3.storage.evidence_provenance_v1 import MARKET_STREAM, full_audit_v1

    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    chain = "solana"
    profile = starter(tmp_path)["profile"]
    profile["chains"][chain]["stale_max_age_seconds"] = 32
    config = frozen(chain, profile)
    snapshot_id = market_snapshot(market, chain, 30, liquidity_observed=0, published=33)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(32))
        assert journal(bridge.paths.state_db) == []
        bridge.process_cycle(evaluated_at_utc=at(40))
        row, = journal(bridge.paths.state_db)
        field = next(item["evidence"] for item in row["verdict"]["rules"] if item["field"] == "liquidity_usd")
        assert (row["source_row_id"], row["verdict"]["state"], field["status"], field["age_seconds"]) == (
            snapshot_id, "FILTERED", "STALE", 40,
        )
        report = verify_admission_v1(config, bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                                     market_db=market, acquired_db=acquired)
        assert report["sequence"] == 1 and report["trigger_count"] == 0
    with closing(open_shadow_v1(market)) as db:
        assert not compare_market_page_v1(db, EvidenceTimeV1(at(50), "comparison"), minimum_free_disk_bytes=0)["pending"]
    with open_comparison_journal_v1(market, MARKET_STREAM, readonly=True) as proof:
        assert full_audit_v1(proof, proof.head(), {})["status"] == "MATCH"


def test_snapshot_commit_during_loading_is_received_in_the_next_source_view(tmp_path, monkeypatch):
    market, acquired, root = (tmp_path / name for name in ("market.sqlite3", "acquired.sqlite3", "bridge"))
    chain = "solana"
    config = frozen(chain, starter(tmp_path)["profile"])
    with closing(open_shadow_v1(market)) as db:
        ensure_fused_v1_schema(db)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    with open_bridge(root, chain, market, acquired, config) as bridge:
        load = bridge._load_candidates
        published = []
        clock = [at(30)]

        def load_after_commit():
            clock[0] = at(40)
            published.append(market_snapshot(market, chain, 10, published=20))
            return load()

        with monkeypatch.context() as patch:
            patch.setattr(bridge, "_load_candidates", load_after_commit)
            bridge.process_cycle(evaluated_at_utc=clock[0])
        assert journal(bridge.paths.state_db) == []
        bridge.process_cycle(evaluated_at_utc=clock[0], receipt_clock=lambda: clock[0],
                             downstream_pending=bridge.policy.downstream_pending_limit)
        assert journal(bridge.paths.state_db) == []

    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(50))
        row, = journal(bridge.paths.state_db)
        assert row["source_row_id"] == published[0]
        assert row["available_at_utc"] == canonical_utc(at(40))
        assert verify_admission_v1(
            config, bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
            market_db=market, acquired_db=acquired,
        )["trigger_count"] == 2


@pytest.mark.parametrize(("source", "chain"), [("fused", "robinhood"), ("history", "solana")])
def test_checkpoint_receipt_uses_both_pinned_chain_views(tmp_path, monkeypatch, source, chain):
    from test_offline_replay_v1 import _acquisition_manager

    profile = starter(tmp_path)
    paths = campaign.create_campaign_v1(
        "campaign", campaign.CampaignPolicyV1(duration_seconds=3600, gmgn_mode="disabled", minimum_free_disk_bytes=0),
        repository_root=tmp_path, code_head=HEAD, created_at_utc=at(0),
        admission_digests=dict.fromkeys(TOKENS, profile["digest"]),
    )
    paths.market_root.mkdir(parents=True)
    sqlite3.connect(tmp_path / "data/trenches.db").close()
    for current in TOKENS:
        market_snapshot(paths.market_db, current, 0, published=0)
    first = next(current for current in TOKENS if current != chain)
    clock = [at(0)]
    manager = _acquisition_manager(paths, clock, monkeypatch, lambda: None)
    try:
        manager._open_pipeline()
        if source == "history":
            with closing(sqlite3.connect(manager.source_store.path)) as db:
                assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        clock[0] = at(30)
        earlier, later = manager.bridges[first], manager.bridges[chain]
        load = earlier._load_candidates
        published = []

        def load_after_commit():
            clock[0] = at(40)
            if source == "fused":
                row_id = market_snapshot(paths.market_db, chain, 10, published=20)
            else:
                row_id = security_source(manager.source_store.path, chain, 20, 10, producer_stamp=True)
            published.append(row_id)
            return load()

        with monkeypatch.context() as patch:
            patch.setattr(manager, "chains", (first, chain))
            patch.setattr(earlier, "_load_candidates", load_after_commit)
            checkpoint = manager._drain_checkpoint()
        assert checkpoint["identity"]["status"] == "MATCH"
        assert checkpoint["boundary_utc"] == at(30)
        assert published[0] not in {row["source_row_id"] for row in journal(later.paths.state_db)}
        assert manager._drain_checkpoint()["identity"]["status"] == "MATCH"
        row = next(row for row in journal(later.paths.state_db) if row["source_row_id"] == published[0])
        assert row["available_at_utc"] == canonical_utc(at(40))
        assert manager._checkpoint(full_audit=True)["identity_audit"]["status"] == "MATCH"
    finally:
        manager._close_pipeline(clean=True)


def test_standalone_intake_samples_clock_for_live_source_receipt(tmp_path, monkeypatch):
    acquired = tmp_path / "acquired.sqlite3"
    chain = "solana"
    security_source(acquired, chain, 20, 10, producer_stamp=True)
    monkeypatch.setattr(intake, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(intake, "_code_head", lambda: HEAD)
    monkeypatch.setattr(intake, "_utc_now", lambda: at(40))
    root = tmp_path / "data" / "shadow" / "decision_inputs" / "v6_8_1a" / "fixture"
    assert intake.main([
        "--shadow", "--execution-disabled", "--output-root", str(root),
        "--source-history-db", str(acquired), "--evaluated-at", at(30), "--max-cycles", "1",
    ]) == 0
    trigger, = [json.loads(line) for line in (root / "triggers.jsonl").read_text().splitlines()]
    assert trigger["evaluated_at_utc"] == canonical_utc(at(40))


def test_standalone_intake_keeps_deferred_receipt_on_restart(tmp_path, monkeypatch):
    acquired = tmp_path / "acquired.sqlite3"
    for seconds in (10, 20):
        security_source(acquired, "solana", seconds, seconds - 1, producer_stamp=True)
    monkeypatch.setattr(intake, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(intake, "_code_head", lambda: HEAD)
    root = tmp_path / "data" / "shadow" / "decision_inputs" / "v6_8_1a" / "fixture"
    for seconds in (30, 40):
        monkeypatch.setattr(intake, "_utc_now", lambda: at(seconds))
        assert intake.main([
            "--shadow", "--execution-disabled", "--output-root", str(root),
            "--source-history-db", str(acquired), "--evaluated-at", at(seconds), "--max-cycles", "1",
            "--batch-per-source", "1",
        ]) == 0
    rows = [json.loads(line) for line in (root / "triggers.jsonl").read_text().splitlines()]
    assert [row["evaluated_at_utc"] for row in rows] == [canonical_utc(at(30))] * 2


def test_bridge_waits_when_the_receipt_clock_moves_behind_the_cycle_boundary(tmp_path):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    chain = "solana"
    config = frozen(chain, starter(tmp_path)["profile"])
    snapshot_id = market_snapshot(market, chain, 10, published=20)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        assert bridge.process_cycle(evaluated_at_utc=at(40), receipt_clock=lambda: at(30)) == {"clock_behind": True}
        assert journal(bridge.paths.state_db) == []
        bridge.process_cycle(evaluated_at_utc=at(40), receipt_clock=lambda: at(45))
        row, = journal(bridge.paths.state_db)
        assert (row["source_row_id"], row["available_at_utc"]) == (snapshot_id, canonical_utc(at(45)))


@pytest.mark.parametrize("same_pool", [False, True])
@pytest.mark.parametrize("through_producer", [False, True])
def test_market_comparison_keeps_selected_pool_versions(tmp_path, monkeypatch, through_producer, same_pool):
    from m3m3.decision.evidence_provenance_contract_v1 import EvidenceTimeV1
    from m3m3.fusion import materializer_v1
    from m3m3.storage.evidence_provenance_comparison_v1 import compare_market_page_v1, open_comparison_journal_v1
    from m3m3.storage.evidence_provenance_v1 import MARKET_STREAM, full_audit_v1

    market = tmp_path / "market.sqlite3"

    class FixtureDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(at(110)).astimezone(tz)

    monkeypatch.setattr(materializer_v1, "datetime", FixtureDatetime)
    monkeypatch.setenv("M3M3_SHADOW_ONLY", "1")
    monkeypatch.setenv("M3M3_EVIDENCE_PROVENANCE_COMPARISON", "1")
    monkeypatch.setenv("M3M3_EVIDENCE_PROVENANCE_MINIMUM_FREE_DISK_BYTES", "0")
    market_snapshot(market, "solana", 0, published=0, pool_address="pool-a", source_only=through_producer)
    market_snapshot(market, "solana", 100, published=100, pool_address="pool-a" if same_pool else "pool-b",
                    liquidity=30_000 if same_pool else 20_000, source_only=through_producer)
    with closing(open_shadow_v1(market)) as db, db:
        db.execute("UPDATE shadow_v1_observations SET normalized_json="
                   "json_remove(normalized_json,'$.provenance.source_stream_id') WHERE rowid=1")
        if through_producer:
            assert materializer_v1.materialize_cycle(db, policy=FusionPolicyV1(180)).persisted == 2
        else:
            assert not compare_market_page_v1(
                db, EvidenceTimeV1(at(110), "comparison"), minimum_free_disk_bytes=0,
            )["pending"]
    with open_comparison_journal_v1(market, MARKET_STREAM, readonly=True) as proof:
        audit = full_audit_v1(proof, proof.head(), {})
        assert audit["status"] == "MATCH", audit
        entries = [json.loads(data)["sample"] for (data,) in proof.db.execute(
            "SELECT body FROM ep_v1_entry WHERE kind='history' ORDER BY sequence",
        )]
        leaves = [sample for sample in entries if sample["source"]["authority"] == "gecko"
                  and sample["source"]["fact"] == "liquidity_usd"]
        clocks = [canonical_utc(at(0)), canonical_utc(at(100))]
        assert sorted(sample["observed"]["at_utc"] for sample in leaves) == clocks
        assert len({sample["source"]["dataset"] for sample in leaves}) == (1 if same_pool and not through_producer else 2)
        copies = [sample for sample in entries if sample["reducer"] == "copy/v1"
                  and sample["source"]["fact"] == "liquidity_usd"]
        assert [sample["inputs"][0]["source"] for sample in copies] == [sample["source"] for sample in leaves]
        assert len({sample["source"]["dataset"] for sample in copies}) == (1 if same_pool and not through_producer else 2)
        derived = [sample for sample in entries if sample["source"]["fact"] == "average_swap_usd_24h"]
        assert sorted(sample["observed"]["at_utc"] for sample in derived) == (
            [clocks[0]] if same_pool and through_producer else clocks
        )


@pytest.mark.parametrize("producer_stamp", [True, False])
@pytest.mark.parametrize("together", [False, True])
@pytest.mark.parametrize("chain", TOKENS)
def test_delayed_source_admission_and_consumers_use_one_snapshot(tmp_path, producer_stamp, together, chain):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    config = frozen(chain, starter(tmp_path)["profile"])
    admitted = market_snapshot(market, chain, 0, published=5)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(10))
        filtered = market_snapshot(market, chain, 18, liquidity=100, published=19)
        if not together:
            bridge.process_cycle(evaluated_at_utc=at(20))
        source = security_source(acquired, chain, 15, 14, producer_stamp=producer_stamp)
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(30))
        first, *later = journal(bridge.paths.state_db)
        second, = [row for row in later if row["source_row_id"] == filtered]
        delayed, = [row for row in later if row["source_row_id"] == source]
        assert (first["verdict"]["state"], second["verdict"]["state"]) == ("ADMITTED", "FILTERED")
        assert delayed["source_row_id"] == source and delayed["available_at_utc"] == canonical_utc(at(30))
        if producer_stamp:
            assert delayed["verdict"]["snapshot_id"] == filtered
            assert delayed["verdict"]["state"] == "FILTERED" and delayed["trigger_ids"] == []
        else:
            assert delayed["verdict"]["snapshot_id"] == admitted
            trigger, = [item for item in bridge.state.ordered_triggers() if item.trigger_id in delayed["trigger_ids"]]
            materialized = decision_runtime.materialize_signal_sources_v1(
                repositories=decision_runtime.SignalMaterializationRepositoriesV1(history=bridge.history),
                identity=decision_runtime.SignalEvaluationIdentityV1(chain, "mainnet", TOKENS[chain]),
                evaluated_at_utc=trigger.evaluated_at_utc,
                history_cut=trigger.history_cut,
                **({"market_snapshot_id": trigger.market_snapshot_id} if hasattr(trigger, "market_snapshot_id") else {}),
            )
            with closing(sqlite3.connect(bridge.paths.state_db)) as db:
                data, = db.execute(
                    "SELECT payload_json FROM decision_intake_risk_context_v1 WHERE trigger_id=?", (trigger.trigger_id,),
                ).fetchone()
            risk = json.loads(data)
            assert risk["known_fields"]["market"]["liquidity"]["amount"] == "20000.0"
            for component in ("market", "liquidity"):
                outcome = materialized.outcomes[component]
                assert outcome.source.source_identity == admitted
                assert risk["provenance"]["market_source_records"][component]["record_id"] == outcome.source_record_id
            assert trigger.market_snapshot_id == admitted
        verify = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired)
        assert verify_admission_v1(config, **verify)["trigger_count"] == (2 if producer_stamp else 3)
        with closing(sqlite3.connect(bridge.paths.state_db)) as db, db:
            db.execute("""UPDATE decision_intake_admission_v1
                          SET payload_json=json_set(payload_json,'$.market_snapshot_id',?)
                          WHERE source_row_id=?""", (admitted if producer_stamp else filtered, source))
        with pytest.raises(ValueError, match="ADMISSION_INPUT_CUT_MISMATCH"):
            verify_admission_v1(config, **verify)


def test_fused_trigger_keeps_missing_liquidity_from_its_admitted_snapshot(tmp_path):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    chain = "solana"
    profile = starter(tmp_path)["profile"]
    for rule in profile["chains"][chain]["filters"]:
        if rule["field"] == "liquidity_usd":
            rule["missing_policy"] = "pass"
    config = frozen(chain, profile)
    market_snapshot(market, chain, 0, published=5)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(10))
        snapshot = market_snapshot(market, chain, 18, liquidity=None, published=19)
        bridge.process_cycle(evaluated_at_utc=at(20))
        row = journal(bridge.paths.state_db)[-1]
        assert row["source_row_id"] == snapshot
        assert row["verdict"]["reason"] == "ADMITTED_BY_MISSING_POLICY"
        trigger = next(item for item in bridge.state.ordered_triggers() if item.trigger_id in row["trigger_ids"])
        with closing(sqlite3.connect(bridge.paths.state_db)) as db:
            data, = db.execute(
                "SELECT payload_json FROM decision_intake_risk_context_v1 WHERE trigger_id=?", (trigger.trigger_id,),
            ).fetchone()
        risk = json.loads(data)
        assert risk["known_fields"]["market"]["liquidity"] is None
        assert "liquidity" not in risk["provenance"]["market_source_records"]
        materialized = decision_runtime.materialize_signal_sources_v1(
            repositories=decision_runtime.SignalMaterializationRepositoriesV1(history=bridge.history),
            identity=decision_runtime.SignalEvaluationIdentityV1(chain, "mainnet", TOKENS[chain]),
            evaluated_at_utc=trigger.evaluated_at_utc, **trigger.history_selection,
        )
        assert materialized.outcomes["liquidity"].status == "MISSING"
        assert verify_admission_v1(
            config, bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
            market_db=market, acquired_db=acquired,
        )["trigger_count"] == 4


@pytest.mark.parametrize("eligible_first", [False, True], ids=["history-after-cut", "history-within-cut"])
def test_replay_checks_trigger_eligibility_at_each_receipt_cut(tmp_path, eligible_first):
    chain = "solana"
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    fixture = Path(__file__).parents[1] / "fixtures" / "solana_broad_pilot_profile_v1.json"
    profile = json.loads(fixture.read_text(encoding="utf-8"))
    config = frozen_admission_v1({chain: {
        "chain": chain, "digest": profiles.profile_digest(profile), "profile": profile,
        "market_fields": SEMANTICS, "material_change_bps": 100,
    }})[chain]
    feature = tmp_path / "feature-evidence.sqlite3"
    with SignalSourceHistoryStoreV1(acquired), FeatureEvidenceStoreV1(feature):
        pass
    # A filtered receipt gives rolling replay a verified prefix without captured history.
    market_snapshot(market, chain, 0, liquidity=1, published=0, bound_cut=True,
                    market_fields=True, pool_address="filtered", venue="pumpswap")
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config,
                     strict_evidence=True, feature_db=feature) as bridge:
        verify = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired, strict_evidence=True)
        bridge.process_cycle(evaluated_at_utc=at(0))
        prefix = verify_admission_v1(config, incremental=True, **verify)
        anchor = {"campaign_id": "strict-fixture", "contract_digest": config.digest, "code": HEAD}
        bound_prefix = verify_admission_v1(
            config, incremental=True, proof_anchor=anchor, check_budget=lambda: 30, **verify,
        )
        assert (prefix["sequence"], prefix["history_highwater"], prefix["trigger_count"]) == (1, 0, 0)

        empty_at, full_at = 201, 200 if eligible_first else 202
        pool = dict(liquidity=30_000, volume=2_001, swaps=75, market_fields=True, venue="pumpswap")
        # A fresh poll repeats an expired fusion field version. Raw pool
        # admission still sees the fresh poll, but fusion has no values to project.
        market_snapshot(market, chain, 1, pool_address="unchanged", source_only=True, **pool)
        market_snapshot(market, chain, empty_at, pool_address="unchanged", published=empty_at,
                        bound_cut=True, include_previous=True, **pool)
        market_snapshot(market, chain, full_at, pool_address="new", published=203, bound_cut=True, **pool)
        bridge.process_cycle(evaluated_at_utc=at(204))
        receipts = {row["event_at_utc"]: row for row in journal(bridge.paths.state_db)}
        empty, full = (receipts[canonical_utc(at(seconds))] for seconds in (empty_at, full_at))
        assert empty["available_at_utc"] == full["available_at_utc"] == canonical_utc(at(204))
        assert empty["verdict"]["state"] == "ADMITTED"
        assert empty["history_record_ids"] == []
        assert empty["snapshot_baselines"] == {
            "market": {"price_usd": None, "market_cap_usd": None}, "liquidity": {"liquidity_usd": None},
        }
        assert len(empty["trigger_ids"]) == (2 if eligible_first else 0)
        assert len(full["trigger_ids"]) == 2 and full["history_record_ids"]
        assert empty["history_cut"] == (full["history_cut"] if eligible_first else 0)

        rolling = verify_admission_v1(config, previous=prefix, incremental=True, **verify)
        full_proof = verify_admission_v1(config, **verify)
        assert {key: rolling[key] for key in full_proof} == full_proof
        reuse = {}
        assert verify_admission_v1(
            config, previous=bound_prefix, proof_anchor=anchor, proof_status=reuse, check_budget=lambda: 30, **verify,
        ) == full_proof
        assert reuse["verified_admissions"] == 1 and reuse["tail_admissions"] == 2
        assert (rolling["sequence"], rolling["trigger_count"]) == (3, 4 if eligible_first else 2)

    # A missing link is still fatal even when the candidate captured no history of its own.
    required = empty if eligible_first else full
    with closing(sqlite3.connect(verify["bridge_db"])) as db, db:
        db.execute("""DELETE FROM decision_intake_source_trigger_v1
                      WHERE source_name=? AND source_row_id=? AND trigger_id=?""",
                   (required["source_name"], required["source_row_id"], required["trigger_ids"][0]))
    with pytest.raises(ValueError, match="ADMISSION_REPLAY_TRIGGER_LINKAGE_MISMATCH"):
        verify_admission_v1(config, previous=prefix, incremental=True, **verify)


def test_equal_receipts_preserve_each_trigger_input_cut(tmp_path, monkeypatch):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    chain = "solana"
    config = frozen(chain, starter(tmp_path)["profile"])
    market_snapshot(market, chain, 0, liquidity=20_000, published=20)
    market_snapshot(market, chain, 1, liquidity=200_000, published=21)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(30))
        first, second = journal(bridge.paths.state_db)
        assert first["available_at_utc"] == second["available_at_utc"] == canonical_utc(at(30))
        expected = {}
        with closing(sqlite3.connect(bridge.paths.state_db)) as db:
            for event, amount in ((first, "20000.0"), (second, "200000.0")):
                for trigger_id in event["trigger_ids"]:
                    data, = db.execute(
                        "SELECT payload_json FROM decision_intake_risk_context_v1 WHERE trigger_id=?", (trigger_id,),
                    ).fetchone()
                    risk = json.loads(data)
                    assert risk["known_fields"]["market"]["liquidity"]["amount"] == amount
                    expected[trigger_id] = risk["provenance"]["market_source_records"]["liquidity"]["record_id"]

        selected = []
        materialize = decision_runtime.materialize_signal_sources_v1

        def record_selection(**kwargs):
            result = materialize(**kwargs)
            selected.append((result.materialization_digest, result.outcomes["liquidity"].source_record_id))
            return result

        monkeypatch.setattr(decision_runtime, "materialize_signal_sources_v1", record_selection)
        with SignalSourceHistoryReaderV1(bridge.paths.history_db) as history:
            runtime_config = decision_runtime.ShadowDecisionRuntimeConfigV1(
                decision_runtime.SignalMaterializationRepositoriesV1(history=history),
                decision_runtime._JsonRiskContextProviderV1(bridge.paths.risk_context_json),
            )
            with decision_runtime.ShadowDecisionRuntimeV1(
                root=tmp_path / "runtime", config=runtime_config, allow_test_root=True,
                trigger_source=decision_runtime._JsonlTriggerSourceV1(bridge.paths.trigger_jsonl),
                code_head=HEAD, now=lambda: at(30),
            ) as runtime:
                runtime.process_cycle(now_utc=at(30))
        runtime_db = tmp_path / "runtime/state/runtime.sqlite3"
        with closing(sqlite3.connect(runtime_db)) as db:
            actual = dict(db.execute("SELECT trigger_id,materialization_digest FROM shadow_decision_runtime_item_v1"))
        assert actual.keys() == expected.keys()
        assert {trigger_id: dict(selected)[digest] for trigger_id, digest in actual.items()} == expected
        verify = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired, runtime_db=runtime_db)
        assert verify_admission_v1(config, **verify)["trigger_count"] == 4
        with closing(sqlite3.connect(runtime_db)) as db, db:
            db.execute("UPDATE shadow_decision_runtime_item_v1 SET materialization_digest=? WHERE trigger_id=?",
                       (actual[second["trigger_ids"][0]], first["trigger_ids"][0]))
        with pytest.raises(ValueError, match="SIGNAL_INPUT_CUT_MISMATCH"):
            verify_admission_v1(config, **verify)
        with closing(sqlite3.connect(bridge.paths.state_db)) as db, db:
            db.execute("""UPDATE decision_intake_risk_context_v1
                          SET payload_json=json_set(payload_json,'$.provenance.market_source_records.liquidity.record_id',?)
                          WHERE trigger_id=?""", (expected[second["trigger_ids"][0]], first["trigger_ids"][0]))
        with pytest.raises(ValueError, match="RISK_INPUT_CUT_MISMATCH"):
            verify_admission_v1(config, **verify)


def test_k14_journal_head_digest_changed(tmp_path):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    market_snapshot(market, "solana", 0)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    config = frozen("solana", starter(tmp_path)["profile"])
    with open_bridge(tmp_path / "bridge", "solana", market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(0))
        args = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                    market_db=market, acquired_db=acquired)
    with closing(sqlite3.connect(args["bridge_db"])) as db, db:
        db.execute("UPDATE decision_intake_admission_meta_v1 SET journal_digest=?", ("f" * 64,))
    with pytest.raises(ValueError, match="ADMISSION_REPLAY_JOURNAL_MISMATCH"):
        verify_admission_v1(config, **args)


@pytest.mark.parametrize("curve", [False, True])
def test_frozen_market_fields_replay(tmp_path, curve):
    chain = "solana"
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    accepted = market_snapshot(market, chain, 2, liquidity=30_000, volume=2_001, swaps=75,
                               published=2, bound_cut=True, market_fields=True, venue="pump-fun" if curve else None)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    profile = starter(tmp_path)["profile"]
    if curve:
        profile["chains"][chain]["launch_curve_policy"] = "include"
    for field, ceiling in (("market_cap_usd", 100_000), ("fdv_usd", 300_000), ("pool_age_seconds", 12)):
        profile["chains"][chain]["filters"].append({
            "field": field, "enabled": True, "min": None, "max": ceiling, "missing_policy": "reject",
        })
    config = frozen_admission_v1({chain: {"chain": chain, "digest": profiles.profile_digest(profile),
                                        "profile": profile, "market_fields": SEMANTICS}})[chain]
    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(2))
        receipt, = journal(bridge.paths.state_db)
        assert receipt["market_snapshot_id"] == accepted and receipt["verdict"]["state"] == "ADMITTED"
        assert receipt["verdict"]["market_facts"]["fdv_usd"]["value"] == 300_000
        if curve:
            assert receipt["verdict"]["venue_class"] == "launch_curve"
            assert receipt["verdict"]["launch_curve_policy"] == "include"
        proof = verify_admission_v1(config, bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                                    market_db=market, acquired_db=acquired)
        assert proof["sequence"] == 1 and proof["trigger_count"] > 0


@pytest.mark.parametrize("cap,status", [(None, "MISSING"), (100_000, "AVAILABLE")], ids=["missing", "provider"])
def test_curve_supply_valuation_only_populates_fdv(tmp_path, cap, status):
    chain = "solana"
    market, acquired, register = (tmp_path / f"{name}.sqlite3" for name in ("market", "acquired", "register"))
    fixture = Path(__file__).parents[1] / "fixtures" / "solana_broad_pilot_profile_v1.json"
    config = frozen(chain, json.loads(fixture.read_text(encoding="utf-8")))
    with SignalSourceHistoryStoreV1(acquired):
        pass
    # The supply and price observations are exactly 120 seconds apart.
    sample = SimpleNamespace(identity="curve-supply", observed_at_utc=canonical_utc(at(0)))
    candidate_register.record_mint_supplies(
        register, [(TOKENS[chain], sample, "18000000000", 6, 42)], canonical_utc(at(0)),
    )
    market_snapshot(market, chain, 120, published=120, bound_cut=True,
                    market_fields=True, venue="pump-fun", fdv=None, cap=cap)

    with open_bridge(tmp_path / "bridge", chain, market, acquired, config, supply_register=register) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(120))
        receipt, = journal(bridge.paths.state_db)

    facts = receipt["verdict"]["market_facts"]
    market_cap = facts["market_cap_usd"]
    assert (market_cap["status"], market_cap["value"]) == (status, cap)
    assert market_cap["source_path"].endswith(".attributes.market_cap_usd")
    fdv = facts["fdv_usd"]
    assert (fdv["status"], fdv["value"], fdv["basis"]) == ("AVAILABLE", 18_000, "curve_price_x_outstanding_supply")


def test_curve_supply_prefix_survives_interrupted_admission_and_replays(tmp_path, monkeypatch):
    chain = "solana"
    market, acquired, register = (tmp_path / f"{name}.sqlite3" for name in ("market", "acquired", "register"))
    candidate_register.initialize_register(register)
    profile = json.loads((Path(__file__).parents[1] / "fixtures/solana_broad_pilot_profile_v1.json").read_text())
    config = frozen(chain, profile)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    older = market_snapshot(market, chain, 2, published=2, bound_cut=True, market_fields=True, venue="pump-fun", fdv=None)
    root = tmp_path / "bridge"
    with open_bridge(root, chain, market, acquired, config, supply_register=register) as bridge:
        def interrupt(db, payload):
            raise RuntimeError("interrupted supply receipt")

        with monkeypatch.context() as patch:
            patch.setattr(decision_intake_bridge_state_v1, "record_admission_v1", interrupt)
            with pytest.raises(RuntimeError, match="interrupted supply receipt"):
                bridge.process_cycle(evaluated_at_utc=at(2))
        assert bridge.state.admission_inflight()["mint_supply_highwater"] == 0

    sample = SimpleNamespace(identity="existing-supply", observed_at_utc=canonical_utc(at(1)))
    candidate_register.record_mint_supplies(
        register, [(TOKENS[chain], sample, "18000000000", 6, 42)], canonical_utc(at(2)),
    )
    newer = market_snapshot(market, chain, 4, published=4, bound_cut=True, market_fields=True, venue="pump-fun", fdv=None)
    provider = market_snapshot(market, chain, 5, published=5, bound_cut=True, market_fields=True, venue="pump-fun")
    stale = market_snapshot(market, chain, 125, published=125, bound_cut=True,
                            market_fields=True, venue="pump-fun", fdv=None)
    with open_bridge(root, chain, market, acquired, config, supply_register=register) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(125))
        for seconds in (126, 127, 128):
            bridge.process_cycle(evaluated_at_utc=at(seconds))
        proof_args = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                          market_db=market, acquired_db=acquired, supply_register=register)
        receipts = {item["source_row_id"]: item["verdict"] for item in journal(bridge.paths.state_db)}
        assert len(receipts) == 4
        assert receipts[older]["market_facts"]["fdv_usd"]["detail"] == "MINT_SUPPLY_UNAVAILABLE_AT_CUTOFF"
        fallback = receipts[newer]["market_facts"]["fdv_usd"]
        assert fallback["detail"] == "GECKO_POOL_FACT_UNAVAILABLE"
        assert receipts[provider]["market_facts"]["fdv_usd"]["value"] == 300_000
        assert receipts[stale]["market_facts"]["fdv_usd"]["detail"] == "MINT_SUPPLY_STALE"
        assert verify_admission_v1(config, **proof_args)["sequence"] == 4

    fresh_supply = SimpleNamespace(identity="fresh", observed_at_utc=canonical_utc(at(125)))
    candidate_register.record_mint_supplies(
        register, [(TOKENS[chain], fresh_supply, "18000000000", 6, 43)], canonical_utc(at(129)),
    )
    fresh = market_snapshot(market, chain, 130, published=130, bound_cut=True,
                            market_fields=True, venue="pump-fun", fdv=None)
    with open_bridge(root, chain, market, acquired, config, supply_register=register) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(130))
        latest = journal(bridge.paths.state_db)[-1]
        assert latest["source_row_id"] == fresh and latest["verdict"]["state"] == "ADMITTED"
        fact = latest["verdict"]["market_facts"]["fdv_usd"]
        assert (fact["basis"], fact["value"], fact["curve_program"], fact["curve_mode"]) == (
            "curve_price_x_outstanding_supply", 18_000, "pump-fun", "UNKNOWN",
        )
        assert fact["supply"]["slot"] == 43 and fact["supply"]["register_sequence"] == 2
        assert verify_admission_v1(config, **proof_args)["sequence"] == 5


@pytest.mark.parametrize("options,contract_golden", [
    pytest.param({}, (
        "cc43932559af54edabd40a843ba1b9ed3f24d4cff4f8db4eb8712aa27989f69d",
        "d9826b155fc57db37a02eaec21e43509ed54f81f12253ef415fe6a39d0e3e064",
        "e1e80c8ee58bc60ca88614a38a5bb44ac3774761b73f816ca72544271841b886",
    ), id="default"),
    pytest.param({"candidate_register": True, "reference_requests_per_minute": 1}, (
        "6a050571fa408629c96c198ad8516135284d090c8f66e16936be91546fe4dc76",
        "233aeddc5557f3b745a9e882c35eb533d5fa86344887a22e5bfa7996564f5ce4",
        "43ede124aefcbfbd97ce2ad857df85f1740b1e7b224938cc4361237a421fbbf9",
    ), id="register-and-reference"),
])
def test_research_flags_off_preserve_0effc17_contract_and_admission_receipts(tmp_path, options, contract_golden):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    chain = "solana"
    curve = market_snapshot(market, chain, 2, liquidity=2_500, volume=150, swaps=15, published=2,
                            bound_cut=True, market_fields=True, pool_address="curve", venue="pump-fun")
    dex = market_snapshot(market, chain, 4, liquidity=2_500, volume=150, swaps=15, published=4,
                          bound_cut=True, market_fields=True, pool_address="dex", venue="pumpswap")
    with SignalSourceHistoryStoreV1(acquired):
        pass
    fixture = Path(__file__).parents[1] / "fixtures" / "solana_broad_pilot_profile_v1.json"
    profile = json.loads(fixture.read_text(encoding="utf-8"))
    saved = profiles.AdmissionProfileStoreV1(tmp_path).update({
        "operation": "new", **{key: profile[key] for key in ("name", "chains", "sample")},
    })["saved"]
    digest = profiles.profile_digest(profile)
    assert saved["digest"] == digest
    policy = campaign.CampaignPolicyV1(duration_seconds=3600, gmgn_mode="disabled", minimum_free_disk_bytes=0,
                                       curve_supply_valuation=False, discard_sample_requests_per_hour=None, **options)
    paths = campaign.create_campaign_v1("pilot", policy, repository_root=tmp_path, code_head=HEAD,
                                        created_at_utc=at(0), admission_digests={chain: digest})
    contract = json.loads(paths.contract.read_text(encoding="utf-8"))
    assert contract[CONTRACT_KEY][chain]["market_fields"] == SEMANTICS
    config = campaign._campaign_admission(paths, contract, policy)[chain]

    # The serialized contract and digests match 0effc17. Fix the absolute roots across platforms.
    portable = replace(paths, repository_root=PurePosixPath("/fixture"))
    fixed_contract = campaign.campaign_contract_v1(
        portable, policy, created_at_utc=at(0), code_head=HEAD, admission_profiles=contract[CONTRACT_KEY],
    )
    golden_input = tmp_path / "portable-contract.json"
    campaign._atomic_json(golden_input, fixed_contract)
    file_hash, contract_digest, policy_digest = contract_golden
    assert sha256(golden_input.read_bytes()).hexdigest() == file_hash
    assert fixed_contract["contract_digest"] == contract_digest
    assert fixed_contract["policy_digest"] == policy_digest

    with open_bridge(tmp_path / "bridge", chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(4))
        receipts = journal(bridge.paths.state_db)
        assert [(row["market_snapshot_id"], row["verdict"]["state"], row["verdict"]["market_state"])
                for row in receipts] == [(curve, "ADMITTED", "launch_curve"), (dex, "FILTERED", "dex")]
        for row in receipts:
            verdict = row["verdict"]
            state = verdict["market_state_evidence"]
            reserve = verdict["market_facts"]["liquidity_usd"]
            assert state["observation_id"] == verdict["venue_observation_id"] == reserve["observation_id"]
            assert state["raw_hash"] == reserve["raw_hash"]
            assert state["captured_at_utc"] == reserve["captured_at_utc"]
            assert state["ingested_at_utc"] == reserve["ingested_at_utc"]
            assert state["source_path"].endswith(".relationships.dex.data.id")
        proof = verify_admission_v1(config, bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                                    market_db=market, acquired_db=acquired)
        assert proof["sequence"] == 2 and proof["trigger_count"] > 0
        with closing(sqlite3.connect(bridge.paths.state_db)) as db:
            receipt_hashes = tuple(sha256(raw).hexdigest() for raw, in db.execute(
                "SELECT CAST(payload_json AS BLOB) FROM decision_intake_admission_v1 ORDER BY sequence",
            ))

    assert receipt_hashes == (
        "356ddd8e3e935ba6031c7b0aa324ffa7fc17dd970744d2b3b0b32f074b0630d9",
        "0ca230dcf70d247b06e1413a086b1221c6dc39938b1f29c7df5cac6640ac6ddb",
    )


def test_discard_sample_contract_validates_rates_and_accepts_legacy_contract(tmp_path, monkeypatch):
    chain = "solana"
    profile = starter(tmp_path)["profile"]
    records = {chain: {"chain": chain, "digest": profiles.profile_digest(profile), "profile": profile}}
    paths = campaign.CampaignPathsV1.create("sample-policy", tmp_path)
    policy = campaign.CampaignPolicyV1(candidate_register=True, reference_requests_per_minute=1,
                                       discard_sample_requests_per_hour=0)
    contract = campaign.campaign_contract_v1(paths, policy, created_at_utc=at(0), code_head=HEAD,
                                             admission_profiles=records)
    assert campaign._policy_from_contract(contract) == policy
    assert chain in campaign._campaign_admission(paths, contract, policy)

    legacy = {key: value for key, value in contract.items() if key not in ("discard_sample_policy", "contract_digest")}
    legacy["contract_digest"] = canonical_digest(legacy)
    assert campaign._policy_from_contract(legacy) == policy
    assert chain in campaign._campaign_admission(paths, legacy, policy)

    monkeypatch.setitem(discard_sample.BROAD_RATES_PPM, ("launch_curve", "not_applicable"), 4_000)
    with pytest.raises(ValueError, match="DISCARD_SAMPLE_CONTRACT_POLICY_MISMATCH"):
        campaign._policy_from_contract(contract)


@pytest.mark.parametrize("chain", TOKENS)
def test_frozen_admission_evidence_and_trigger_replay(tmp_path, chain, monkeypatch):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    profile = starter(tmp_path)["profile"]
    minimum = profile["chains"][chain]["filters"][0]["min"]
    profile["chains"][chain]["filters"][0]["max"] = minimum + 10
    config = frozen(chain, profile)
    snapshots = {}
    for seconds, fields in [
        (0, {"liquidity": minimum - 1, "volume": None}),
        (10, {"liquidity": minimum, "volume": None}),
        (299, {"liquidity": minimum + 10, "volume": None}),
        (300, {"liquidity": minimum, "volume": None}),
        (301, {"liquidity": minimum, "swaps": None}),
        (302, {"liquidity": minimum + 11, "volume": 999, "swaps": 49}),
        (420, {"liquidity": minimum + 10, "captured": 300}),
        (422, {"liquidity": minimum, "captured": 301}),
        (423, {"liquidity": minimum, "ingested": 424}),
    ]:
        snapshots[seconds] = market_snapshot(market, chain, seconds, **fields)
    security_source(acquired, chain, 2, 1)
    security_source(acquired, chain, 303, 299)
    security_source(acquired, chain, 424, 420)
    root = tmp_path / "bridge"
    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(301))
        kwargs = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired)
        prefix = verify_admission_v1(config, incremental=True, **kwargs)
        assert prefix["sequence"] == 6 and prefix["trigger_count"] == 2
    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(425))
        bridge.process_cycle(evaluated_at_utc=at(426))
        bridge.freeze_existing_publication_frontier(evaluated_at_utc=at(426))
        bridge.publish_exports(evaluated_at_utc=at(426))
        proof = verify_admission_v1(config, previous=prefix, trigger_export=bridge.paths.trigger_jsonl, **kwargs)
        assert proof["sequence"] == 12 and proof["trigger_count"] == 4

        verified_snapshots = []
        evaluate = replay.snapshot_admission_v1

        def count_evaluations(config, market, snapshot, previous, **options):
            verified_snapshots.append(snapshot.identity.snapshot_id)
            return evaluate(config, market, snapshot, previous, **options)

        monkeypatch.setattr(replay, "snapshot_admission_v1", count_evaluations)
        # Use the same JSON boundary as the rolling report across processes.
        rolling_prefix = json.loads(json.dumps(prefix))
        extended = verify_admission_v1(config, previous=rolling_prefix, incremental=True, **kwargs)
        assert {key: extended[key] for key in proof} == proof
        assert verified_snapshots == [snapshots[302], snapshots[420], snapshots[422], snapshots[423]]
        verified_snapshots.clear()
        assert verify_admission_v1(config, previous=extended, incremental=True, **kwargs) == extended
        assert verified_snapshots == []

        legacy = {key: val for key, val in prefix.items() if key != "source_watermarks"}
        assert verify_admission_v1(config, previous=legacy, incremental=True, **kwargs) == extended
        assert len(verified_snapshots) == len(snapshots)
        rows = journal(bridge.paths.state_db)
        baseline = bridge.state.snapshot_baseline("liquidity", chain, "mainnet", TOKENS[chain])
        assert baseline["snapshot_id"] == snapshots[420]

    snapshot_rows = {row["source_row_id"]: row for row in rows if row["source_name"] == "FUSED_SNAPSHOTS"}
    expected = {
        0: ("FILTERED", "BELOW_MIN", [1, 2]),
        10: ("PENDING", "PENDING", [2]),
        299: ("PENDING", "PENDING", [2]),
        300: ("FILTERED", "MISSING", [2]),
        301: ("ADMITTED", "ADMITTED_BY_MISSING_POLICY", []),
        302: ("FILTERED", "ABOVE_MAX", [1, 2, 3]),
        420: ("ADMITTED", "RULES_SATISFIED", []),
        422: ("FILTERED", "MISSING", [1, 2]),
        423: ("FILTERED", "MISSING", [1, 2]),
    }
    for seconds, (state, reason, order) in expected.items():
        row = snapshot_rows[snapshots[seconds]]
        verdict = row["verdict"]
        assert (verdict["state"], verdict["reason"], verdict["failure_order"]) == (state, reason, order)
        assert len(row["trigger_ids"]) == (2 if state == "ADMITTED" else 0)
        assert row["history_record_ids"]
    verdicts = {sec: snapshot_rows[identity]["verdict"] for sec, identity in snapshots.items()}
    assert verdicts[300]["rules"][1]["first_missing_at_utc"] == verdicts[0]["rules"][1]["first_missing_at_utc"]
    assert verdicts[301]["missing_since"].keys() == {"swap_count_24h"}
    assert verdicts[422]["rules"][1]["first_missing_at_utc"] == verdicts[422]["missing_since"]["volume_1h_usd"]
    assert verdicts[422]["rules"][0]["evidence"]["status"] == "STALE"
    assert verdicts[423]["rules"][0]["evidence"]["detail"] == "AFTER_SNAPSHOT_BOUNDARY"
    assert verdicts[420]["rules"][0]["evidence"]["raw_hash"]

    history_rows = [row for row in rows if row["source_name"] == "SOURCE_HISTORY"]
    assert [row["verdict"]["snapshot_id"] for row in history_rows] == [snapshots[s] for s in (0, 302, 423)]
    assert all(not row["trigger_ids"] and row["history_record_ids"] == [row["source_row_id"]] for row in history_rows)

    with closing(sqlite3.connect(kwargs["bridge_db"])) as db, db:
        db.execute("DELETE FROM decision_intake_admission_v1 WHERE source_row_id=?", (snapshots[423],))
    with pytest.raises(ValueError, match="ADMISSION_REPLAY_"):
        verify_admission_v1(config, previous=prefix, incremental=True, **kwargs)
    with pytest.raises(ValueError, match="ADMISSION_REPLAY_"):
        verify_admission_v1(config, previous=extended, trigger_export=bridge.paths.trigger_jsonl, **kwargs)


@pytest.mark.parametrize("chain", TOKENS)
def test_admission_material_change_through_resume_and_replay(tmp_path, chain):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    record = starter(tmp_path)
    config = frozen_admission_v1({chain: {
        "chain": chain, "digest": record["digest"], "profile": record["profile"], "material_change_bps": 2500,
    }})[chain]
    snapshots = {
        seconds: market_snapshot(market, chain, seconds, liquidity=liquidity)
        for seconds, liquidity in ((0, 20_000), (5, 24_000), (10, 1), (15, 25_000), (20, 26_000), (25, 32_000))
    }
    evidence = security_source(acquired, chain, 7, 6)
    root = tmp_path / "bridge"
    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(10))
        kwargs = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired)
        prefix = verify_admission_v1(config, incremental=True, **kwargs)
        assert (prefix["sequence"], prefix["trigger_count"]) == (4, 3)

    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(25))
        bridge.freeze_existing_publication_frontier(evaluated_at_utc=at(25))
        bridge.publish_exports(evaluated_at_utc=at(25))
        proof = verify_admission_v1(config, previous=prefix, incremental=True, **kwargs)
        full = verify_admission_v1(config, trigger_export=bridge.paths.trigger_jsonl, **kwargs)
        assert {key: proof[key] for key in full} == full
        assert (proof["sequence"], proof["trigger_count"]) == (7, 5)
        rows = {row["source_row_id"]: row for row in journal(bridge.paths.state_db)}
        assert rows[evidence]["trigger_ids"]
        assert {sec: len(rows[source_id]["trigger_ids"]) for sec, source_id in snapshots.items()} == {
            0: 2, 5: 0, 10: 0, 15: 1, 20: 0, 25: 1,
        }
        assert rows[snapshots[10]]["snapshot_baselines"] == {}
        assert rows[snapshots[15]]["snapshot_baselines"] == {"liquidity": {"liquidity_usd": 25_000}}
        assert bridge.state.snapshot_baseline("liquidity", chain, "mainnet", TOKENS[chain])["snapshot_id"] == snapshots[25]
        export_path = bridge.paths.trigger_jsonl

    with closing(sqlite3.connect(kwargs["bridge_db"])) as db, db:
        db.execute(
            """UPDATE decision_intake_admission_v1
               SET payload_json=json_set(payload_json,'$.snapshot_baselines.liquidity.liquidity_usd', 24999)
               WHERE source_row_id=?""",
            (snapshots[15],),
        )
    with pytest.raises(ValueError, match="ADMISSION_REPLAY_VERDICT_MISMATCH"):
        verify_admission_v1(config, previous=prefix, incremental=True, **kwargs)
    with pytest.raises(ValueError, match="ADMISSION_REPLAY_VERDICT_MISMATCH"):
        verify_admission_v1(config, trigger_export=export_path, **kwargs)


@pytest.mark.parametrize("writes_history", [True, False], ids=["cross-store", "same-store"])
def test_interrupted_admission_reuses_source_receipt_after_restart(tmp_path, monkeypatch, writes_history):
    market, acquired, root = (tmp_path / name for name in ("market.sqlite3", "acquired.sqlite3", "bridge"))
    chain = "solana"
    config = frozen(chain, starter(tmp_path)["profile"])
    snapshot_id = market_snapshot(market, chain, 10, liquidity=20_000 if writes_history else 1, published=11)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    feature_db = tmp_path / "feature.sqlite3"
    with FeatureEvidenceStoreV1(feature_db):
        pass

    receipt_at = canonical_utc(at(30))
    original_record = decision_intake_bridge_state_v1.record_admission_v1
    options = dict(strict_evidence=True, feature_db=feature_db)
    with open_bridge(root, chain, market, acquired, config, **options) as bridge:
        state_db, history_db = bridge.paths.state_db, bridge.paths.history_db
        watermark = dict(bridge.state.watermark("FUSED_SNAPSHOTS"))
        original_capture = bridge._capture_history

        def durable_reservation():
            with closing(sqlite3.connect(state_db)) as observer:
                encoded, = observer.execute(
                    "SELECT inflight_json FROM decision_intake_admission_meta_v1"
                ).fetchone()
            return None if encoded is None else json.loads(encoded)

        def capture(write, available):
            reservation = durable_reservation()
            assert reservation is not None
            assert (reservation["source_row_id"], reservation["available_at_utc"]) == (snapshot_id, receipt_at)
            return original_capture(write, available)

        def interrupt(db, payload):
            assert payload["source_row_id"] == snapshot_id
            assert payload["available_at_utc"] == receipt_at
            if not writes_history:
                assert durable_reservation() is None
            original_record(db, payload)
            raise RuntimeError("interrupted before intake commit")

        with monkeypatch.context() as patch:
            patch.setattr(bridge, "_capture_history", capture)
            patch.setattr(decision_intake_bridge_state_v1, "record_admission_v1", interrupt)
            with pytest.raises(RuntimeError, match="interrupted before intake commit"):
                bridge.process_cycle(evaluated_at_utc=at(30))
        assert bridge.state.processed_at("FUSED_SNAPSHOTS", snapshot_id) is None
        assert bridge.state.watermark("FUSED_SNAPSHOTS") == watermark
        assert bridge.state.stats()["trigger_count"] == 0
        assert journal(state_db) == []

    def captured_history():
        with closing(sqlite3.connect(history_db)) as db:
            return dict(db.execute("SELECT record_id,persisted_at_utc FROM signal_source_history_v1"))

    history_after_crash = captured_history()
    assert bool(history_after_crash) is writes_history
    assert all(canonical_utc(stamp) == receipt_at for stamp in history_after_crash.values())
    with open_bridge(root, chain, market, acquired, config, **options) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(50))
        bridge.process_cycle(evaluated_at_utc=at(51))
        receipt, = journal(state_db)
        assert (receipt["source_row_id"], receipt["available_at_utc"]) == (snapshot_id, receipt_at)
        assert receipt["verdict"]["state"] == ("ADMITTED" if writes_history else "FILTERED")
        assert bridge.state.processed_at("FUSED_SNAPSHOTS", snapshot_id) == receipt_at
        assert bridge.state.admission_inflight() is None
        assert set(receipt["history_record_ids"]) == set(history_after_crash)
        assert captured_history() == history_after_crash


def test_interrupted_intake_retries_original_boundary_and_acquisition_cannot_use_hindsight(tmp_path, monkeypatch):
    market, acquired = tmp_path / "market.sqlite3", tmp_path / "acquired.sqlite3"
    chain = "solana"
    config = frozen(chain, starter(tmp_path)["profile"])
    rejected = market_snapshot(market, chain, 10, liquidity=1)
    with SignalSourceHistoryStoreV1(acquired):
        pass
    root = tmp_path / "bridge"
    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(20))
        baseline = dict(bridge.state.watermark("FUSED_SNAPSHOTS"))
        eligible = market_snapshot(market, chain, 11)
        old, new = security_source(acquired, chain, 12, 11), security_source(acquired, chain, 32, 29)
        original = decision_intake_bridge_state_v1.record_admission_v1

        def interrupt(db, payload):
            original(db, payload)
            raise RuntimeError("interrupted before commit")

        with monkeypatch.context() as patch:
            patch.setattr(decision_intake_bridge_state_v1, "record_admission_v1", interrupt)
            with pytest.raises(RuntimeError, match="interrupted before commit"):
                bridge.process_cycle(evaluated_at_utc=at(30))
        assert bridge.state.admission_inflight()["source_row_id"] == eligible
        assert bridge.state.watermark("FUSED_SNAPSHOTS") == baseline
        assert bridge.state.stats()["trigger_count"] == 0
        assert [row["source_row_id"] for row in journal(bridge.paths.state_db)] == [rejected]

    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(31))
        bridge.process_cycle(evaluated_at_utc=at(33))
        bridge.process_cycle(evaluated_at_utc=at(34))
        rows = {row["source_row_id"]: row for row in journal(bridge.paths.state_db)}
        assert len(rows) == 4
        assert rows[eligible]["available_at_utc"] == campaign.canonical_utc(at(30))
        assert rows[old]["verdict"]["snapshot_id"] == rejected and rows[old]["trigger_ids"] == []
        assert rows[new]["verdict"]["snapshot_id"] == eligible and len(rows[new]["trigger_ids"]) == 1
        assert rows[new]["verdict"]["observed_at_utc"] == campaign.canonical_utc(at(29))
        assert rows[new]["verdict"]["persisted_at_utc"] == campaign.canonical_utc(at(32))
        kwargs = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired)
        assert verify_admission_v1(config, **kwargs)["trigger_count"] == 3

    with closing(sqlite3.connect(kwargs["bridge_db"])) as db, db:
        db.execute("DELETE FROM decision_intake_trigger_v1 WHERE trigger_id=?", (rows[new]["trigger_ids"][0],))
    with pytest.raises(ValueError, match="TRIGGER_LINKAGE_MISMATCH"):
        verify_admission_v1(config, **kwargs)


def test_cli_freezes_exact_version_and_requires_explicit_activation(tmp_path, monkeypatch, capsys):
    store = profiles.AdmissionProfileStoreV1(tmp_path)
    legacy = starter(tmp_path)
    chains = starter(tmp_path)["profile"]["chains"]
    chains["solana"]["filters"].append({
        "field": "market_cap_usd", "enabled": True, "min": None, "max": 100_000, "missing_policy": "reject",
    })
    store.update({"operation": "clone", "base_digest": legacy["digest"], "name": "market-active", "chains": chains})
    record = starter(tmp_path, "market-active")
    digest = record["digest"]
    store.update({"operation": "select", "chain": "solana", "digest": digest, "expected_revision": 0})
    edited = store.update({"operation": "edit", "base_digest": digest})
    newer = next(row["versions"][0]["digest"] for row in edited["profiles"] if row["name"] == "market-active")
    assert newer != digest
    unsupported = starter(tmp_path, "conservative")["profile"]
    unsupported["name"] = "historical-unsupported"
    unsupported["chains"]["solana"]["filters"][1]["field"] = "holder_count"
    unsupported_digest = profiles.profile_digest(unsupported)
    document = json.loads(store.path.read_text(encoding="utf-8"))
    document["versions"][unsupported_digest] = {
        "profile": unsupported, "digest": unsupported_digest, "created_at_utc": at(0),
    }
    store.path.write_text(json.dumps(document), encoding="utf-8")
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "utc_now", lambda: at(0))
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    called = []

    def fixture_manager(manager):
        called.append(manager)
        return 0

    def fixture_spawn(paths):
        assert campaign.main(["run", "--campaign-id", paths.campaign_id]) == 0
        return 123

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", fixture_manager)
    monkeypatch.setattr(campaign, "_spawn_manager", fixture_spawn)
    monkeypatch.setattr(campaign, "_wait_for_state", lambda *_: {"state": "RUNNING"})

    def start(campaign_id, *args):
        return campaign.main(["start", "--campaign-id", campaign_id, "--duration-seconds", "3600",
                              "--checkpoint-interval", "300", *args])

    assert start("default", "--foreground") == 0
    disabled = called[-1]
    assert disabled.admission_profiles == {}
    assert disabled.contract == campaign.campaign_contract_v1(
        disabled.paths, disabled.policy, created_at_utc=at(0), code_head=HEAD,
    )
    assert start("frozen", "--admission-profile-solana", digest) == 0
    manager = called[-1]
    assert manager.contract[CONTRACT_KEY] == {"solana": {
        "chain": "solana", "digest": digest, "profile": record["profile"],
        "market_fields": SEMANTICS,
    }}
    assert manager.contract["policy_digest"] == disabled.contract["policy_digest"]
    for bad_id, bad_digest, message in [
        ("unknown", "f" * 64, "unavailable"),
        ("unsupported", unsupported_digest, "unknown or duplicate filter field"),
    ]:
        assert start(bad_id, "--admission-profile-solana", bad_digest) == 2
        assert message in capsys.readouterr().err
        assert not campaign.CampaignPathsV1.create(bad_id, tmp_path).root.exists()
    assert start("threshold-without-profile", "--admission-material-change-bps", "2000") == 2
    assert "requires an explicitly selected admission profile" in capsys.readouterr().err
    assert not campaign.CampaignPathsV1.create("threshold-without-profile", tmp_path).root.exists()
    assert start("invalid-threshold", "--admission-profile-solana", digest,
                 "--admission-material-change-bps", "nan") == 2
    assert "must be finite and positive" in capsys.readouterr().err
    assert not campaign.CampaignPathsV1.create("invalid-threshold", tmp_path).root.exists()
    assert len(called) == 2
    assert start("material-change", "--admission-profile-solana", digest,
                 "--admission-material-change-bps", "2000") == 0
    assert called[-1].contract[CONTRACT_KEY]["solana"]["material_change_bps"] == 2000
    assert called[-1].admission_profiles["solana"].material_change_bps == 2000
    assert start("legacy-frozen", "--admission-profile-solana", legacy["digest"]) == 0
    assert called[-1].contract[CONTRACT_KEY]["solana"] == {
        "chain": "solana", "digest": legacy["digest"], "profile": legacy["profile"],
    }
    assert not called[-1].admission_profiles["solana"].main_pool_liquidity

    document = json.loads(store.path.read_text(encoding="utf-8"))
    document["versions"][digest]["profile"]["name"] = "tampered"
    store.path.write_text(json.dumps(document), encoding="utf-8")
    assert start("tampered-store", "--admission-profile-solana", digest) == 2
    assert not campaign.CampaignPathsV1.create("tampered-store", tmp_path).root.exists()
    assert campaign.main(["resume", "--campaign-id", "frozen"]) == 0
    assert called[-1].admission_profiles["solana"].digest == digest

    tampered = manager.contract
    tampered["roots"]["intake"]["solana"] = tampered["roots"]["campaign"]
    tampered["contract_digest"] = canonical_digest({k: v for k, v in tampered.items() if k != "contract_digest"})
    manager.paths.contract.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="INVALID_ADMISSION_CAMPAIGN_CONTRACT"):
        campaign.main(["run", "--campaign-id", "frozen"])


def test_cli_wires_coingecko_watch_and_freezes_a_two_chain_budget(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    monkeypatch.setattr(campaign, "utc_now", lambda: at(0))
    monkeypatch.delenv("COINGECKO_DEMO_API_KEY", raising=False)
    opened = []

    def inspect(manager):
        manager._assert_watch_provider()
        opened.append(manager)
        return 0

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", inspect)
    digest = starter(tmp_path)["digest"]
    args = ["start", "--campaign-id", "demo-watch", "--duration-seconds", "7200", "--checkpoint-interval", "600",
            "--foreground", "--admitted-token-watch", "coingecko-demo", "--admission-profile-solana", digest]
    assert campaign.main(args) == 2
    assert "choose an admission profile for both chains" in capsys.readouterr().err
    paths = campaign.CampaignPathsV1.create("demo-watch", tmp_path)
    assert not paths.root.exists()
    args += ["--admission-profile-robinhood", digest]
    assert campaign.main(args) == 2
    assert "configure COINGECKO_DEMO_API_KEY" in capsys.readouterr().err
    assert not paths.root.exists()
    (tmp_path / ".env").write_text("COINGECKO_DEMO_API_KEY=CG-fixture-key\n", encoding="utf-8")
    assert campaign.main(args) == 0
    manager, = opened
    assert manager._watch_provider.provider_id == "coingecko-demo"
    watch = manager.contract["policy"]["admitted_token_watch"]
    assert (watch["batch_size"], watch["shared_requests_per_minute"], watch["max_requests_total"]) == (30, 2, 240)
    assert "CG-fixture-key" not in paths.contract.read_text(encoding="utf-8")
    monkeypatch.setenv("COINGECKO_DEMO_API_KEY", "CG-another-fixture-key")
    assert "COINGECKO_DEMO_API_KEY" not in manager._sanitise_process_environment()
    assert campaign.main(["run", "--campaign-id", "demo-watch"]) == 0
    assert opened[-1]._watch_provider.provider_id == "coingecko-demo"


def test_demo_watch_uses_idle_time_without_advancing_pipeline_or_passing_stop(monkeypatch):
    from types import SimpleNamespace

    clock = [0]
    calls = []
    monkeypatch.setattr(campaign.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(campaign.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    manager = SimpleNamespace(
        policy=SimpleNamespace(
            cycle_interval_seconds=60,
            admitted_token_watch=SimpleNamespace(provider="coingecko-demo"),
        ),
        admitted_watch=SimpleNamespace(acquisition_open=lambda: clock[0] < 25),
        _write_admitted_watch_report=lambda: calls.append(clock[0]),
    )
    campaign.ProspectiveCalibrationCampaignV1._wait_for_pipeline_cycle(manager, started=0)
    assert calls == [10, 20]
    assert clock[0] == 30  # Stop is observed before the next report.

@pytest.mark.parametrize("corruption", (None, "row", "delete", "duplicate", "cross_store", "rowid", "missing", "code"))
def test_close_admission_proof_preserves_full_verdict_and_counters(tmp_path, corruption):
    chain = "solana"
    market = tmp_path / "market.sqlite3"
    acquired = tmp_path / "acquired.sqlite3"
    config = frozen(chain, starter(tmp_path)["profile"])
    market_snapshot(market, chain, 0)
    market_snapshot(market, chain, 10)
    security_source(acquired, chain, 1, 0)
    root = tmp_path / "bridge"
    anchor = {"campaign_id": "close-fixture", "contract_digest": "a" * 64, "code": "b" * 40, "chain": chain}
    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(2))
        kwargs = dict(bridge_db=bridge.paths.state_db, history_db=bridge.paths.history_db,
                      market_db=market, acquired_db=acquired)
        prefix = verify_admission_v1(config, incremental=True, proof_anchor=anchor, check_budget=lambda: 30, **kwargs)
        assert 0 < prefix["sequence"] and "close_proof" in prefix
    # Append a new raw input, then process the future receipts after rebuilding the writer.
    security_source(acquired, chain, 5, 4)
    with open_bridge(root, chain, market, acquired, config) as bridge:
        bridge.process_cycle(evaluated_at_utc=at(11))
        bridge.freeze_existing_publication_frontier(evaluated_at_utc=at(12))
        kwargs["trigger_export"] = bridge.paths.trigger_jsonl
    if corruption in ("row", "delete", "duplicate", "cross_store", "rowid"):
        statement = {
            "row": """UPDATE decision_intake_admission_v1
                      SET payload_json=json_set(payload_json,'$.source_digest','forged') WHERE sequence=1""",
            "delete": "DELETE FROM decision_intake_admission_v1 WHERE sequence=1",
            "duplicate": """INSERT INTO decision_intake_admission_v1
                SELECT sequence+100,source_name,source_row_id||'-copy',source_rowid+100,token_address,
                event_at_utc,available_at_utc,payload_json FROM decision_intake_admission_v1 WHERE sequence=1""",
            "cross_store": """UPDATE shadow_v1_raw_evidence SET canonical_raw_json='{}'
                              WHERE raw_hash=(SELECT raw_hash FROM shadow_v1_observations ORDER BY rowid LIMIT 1)""",
            "rowid": "UPDATE fused_v1_snapshots SET rowid=rowid+100 WHERE rowid=(SELECT MIN(rowid) FROM fused_v1_snapshots)",
        }[corruption]
        with closing(sqlite3.connect(market if corruption in ("rowid", "cross_store") else kwargs["bridge_db"])) as db:
            db.execute(statement)
            db.commit()
    elif corruption == "code":
        anchor = {**anchor, "code": "c" * 40}
    elif corruption == "missing":
        del prefix["close_proof"]
    status = {}
    if corruption in ("row", "delete", "duplicate", "cross_store", "rowid"):
        with pytest.raises(ValueError):
            verify_admission_v1(config, **kwargs)
        with pytest.raises(ValueError):
            verify_admission_v1(config, previous=prefix, proof_anchor=anchor, proof_status=status,
                                check_budget=lambda: 30, **kwargs)
    else:
        full = verify_admission_v1(config, **kwargs)
        reused = verify_admission_v1(config, previous=prefix, proof_anchor=anchor, proof_status=status,
                                     check_budget=lambda: 30, **kwargs)
        assert reused == full
        if corruption is None:
            assert status == {"verified_admissions": prefix["sequence"], "mode": "CONTENT_VERIFIED_TAIL",
                              "tail_admissions": full["sequence"] - prefix["sequence"]}
            assert status["tail_admissions"] > 0
        else:
            assert status["mode"] == "FULL"


def test_close_admission_proof_from_previous_manager_lifetime_requires_full_verification(tmp_path):
    chain = "solana"
    record = starter(tmp_path)
    policy = campaign.CampaignPolicyV1(minimum_free_disk_bytes=0, close_reuse_rolling_proofs=True)
    paths = campaign.create_campaign_v1(
        "admission-proof-lifetime", policy, repository_root=tmp_path, code_head=HEAD,
        created_at_utc=at(0), admission_digests={chain: record["digest"]},
    )
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    config = manager.admission_profiles[chain]
    anchor = {"campaign_id": paths.campaign_id, "contract_digest": manager.contract["contract_digest"],
              "code": {"head": HEAD}, "chain": chain}
    acquired = paths.feature_root / "source-history.sqlite3"
    paths.market_root.mkdir(parents=True, exist_ok=True)
    paths.feature_root.mkdir(parents=True, exist_ok=True)
    market_snapshot(paths.market_db, chain, 0)
    security_source(acquired, chain, 1, 0)
    proof_file = paths.root / "admission-proof.json"

    def budget():
        return 30

    with open_bridge(paths.intake_root(chain), chain, paths.market_db, acquired, config) as bridge:
        manager.bridges[chain] = bridge
        bridge.process_cycle(evaluated_at_utc=at(2))
        proof = manager._verify_admission(chain, proof_anchor=anchor, check_budget=budget)
        assert proof["sequence"] > 0
        campaign._atomic_json(proof_file, proof)
        on_disk = json.loads(proof_file.read_text(encoding="utf-8"))
        warm_status = {}
        assert manager._verify_admission(
            chain, previous=on_disk, proof_anchor=anchor, proof_status=warm_status, check_budget=budget,
        ) == proof
        assert warm_status["mode"] == "CONTENT_VERIFIED_TAIL"

    restarted = campaign.ProspectiveCalibrationCampaignV1(paths)
    with open_bridge(paths.intake_root(chain), chain, paths.market_db, acquired, config) as bridge:
        restarted.bridges[chain] = bridge
        restart_status = {}
        assert restarted._verify_admission(
            chain, previous=on_disk, proof_anchor=anchor, proof_status=restart_status, check_budget=budget,
        ) == proof
    assert restart_status == {"mode": "FULL", "verified_admissions": 0, "tail_admissions": proof["sequence"]}
