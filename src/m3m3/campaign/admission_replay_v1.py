"""Verify frozen admission against durable source evidence and trigger membership."""
from __future__ import annotations

from contextlib import closing, nullcontext
from dataclasses import replace
from itertools import zip_longest
import json
from pathlib import Path
import sqlite3
import time

from m3m3.campaign.admission_profile_bridge_v1 import (
    CHAIN_NAMESPACES, FrozenAdmissionV1, acquisition_admission_v1, acquisition_snapshot_cutoff_v1,
    observation_highwater_v1, snapshot_admission_v1,
)
from m3m3.campaign.curve_supply_v1 import supply_highwater
from m3m3.campaign.close_rolling_proof_v1 import admission_content_v1, open_proof, seal_proof
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1, RISK_CONTEXT_EXPORT_SCHEMA_V1, history_risk_inputs_v1,
    intake_trigger_v1,
)
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1
from m3m3.decision.materializers.codecs_v1 import encode_signal_source_payload_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1, materialize_signal_sources_v1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionTriggerV1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.storage.decision_intake_admission_v1 import (
    FUSED_SOURCE, HISTORY_SOURCE, INITIAL_DIGEST, admission_journal_digest_v1,
    admission_meta_v1, latest_snapshot_admission_v1, snapshot_admission_parent_v1, snapshot_replay_baseline_v1,
)
from m3m3.storage.decision_intake_bridge_state_v1 import _COUNTER_PROCESSED, _COUNTER_TRIGGERS
from m3m3.storage.feature_evidence_v1 import acquisition_history_parent_v1
from m3m3.storage.signal_source_history_v1 import SIGNAL_SOURCE_HISTORY_SCHEMA_V1, SignalSourceHistoryReaderV1


def _read(path: Path, *, immutable=False, deadline=None):
    if immutable and any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-shm")):
        _fail("SOURCE_NOT_QUIESCENT")
    options = "?mode=ro&immutable=1" if immutable else "?mode=ro"
    connection = sqlite3.connect(path.resolve().as_uri() + options, uri=True, timeout=5.0 if deadline is None else 0.1)
    connection.row_factory = sqlite3.Row
    if deadline is not None:
        connection.set_progress_handler(lambda: time.monotonic() >= deadline, 1024)
    connection.execute("PRAGMA query_only=ON")
    connection.execute("BEGIN")
    return closing(connection)


def verify_admission_identity_v1(bridge_db, config):
    if not bridge_db.is_file():
        return
    with _read(bridge_db) as bridge:
        meta = admission_meta_v1(bridge)
        if (None if meta is None else meta["profile_digest"]) != (None if config is None else config.digest):
            raise ValueError("ADMISSION_PROFILE_STATE_MISMATCH")


def _fail(detail):
    raise ValueError(f"ADMISSION_REPLAY_{detail}")


def _captured_history(history, candidate, available, ids):
    if not isinstance(ids, list) or len(ids) != len(candidate.history):
        _fail("SOURCE_HISTORY_MISMATCH")
    highwater = 0
    for item, record_id in zip(candidate.history, ids, strict=True):
        row = history.execute("SELECT rowid,* FROM signal_source_history_v1 WHERE record_id=?", (record_id,)).fetchone()
        if row is None:
            _fail("SOURCE_HISTORY_MISSING")
        highwater = max(highwater, row["rowid"])
        record = DurableDecisionIntakeBridgeV1._history_record(row)
        if item.record is not None:
            original = item.record
            if candidate.producer_available_at is not None:
                comparable = ("component", "chain", "network", "token_address", "source_name", "source_version",
                              "source_identity", "observed_at_utc", "source_digest", "payload")
                if record.persisted_at_utc > available or any(getattr(original, key) != getattr(record, key)
                                                               for key in comparable):
                    _fail("ORIGINAL_SOURCE_MISMATCH")
                if "fused_projection" not in original.payload and record.persisted_at_utc != available:
                    _fail("ORIGINAL_SOURCE_RECEIPT_MISMATCH")
            elif original != record:
                _fail("ORIGINAL_SOURCE_MISMATCH")
            continue
        binding = item.binding
        expected_payload = encode_signal_source_payload_v1(item.component, binding.payload)
        persisted = available
        if binding.projection_references is not None:
            expected_payload["fused_projection"] = binding.projection_references
            if item.component in {"holder", "activity"} and record.persisted_at_utc <= available:
                persisted = record.persisted_at_utc
        expected = {
            "schema_version": SIGNAL_SOURCE_HISTORY_SCHEMA_V1,
            "component": item.component, "chain": binding.chain, "network": binding.network,
            "token_address": binding.token_address, "observed_at_utc": canonical_utc(binding.observed_at_utc),
            "persisted_at_utc": persisted, "source_name": binding.source_name, "source_version": binding.source_version,
            "source_identity": binding.source_identity, "source_digest": canonical_digest(expected_payload),
        }
        if record.record_id != canonical_digest(expected) or any(
            getattr(record, key) != value for key, value in expected.items()
        ):
            _fail("SOURCE_HISTORY_MISMATCH")
    return highwater


def _verify_risk_cut(bridge, history, trigger, admitted_snapshot_id, *, versioned=False):
    row = bridge.execute(
        "SELECT * FROM decision_intake_risk_context_v1 WHERE trigger_id=?", (trigger.trigger_id,),
    ).fetchone()
    if row is None:
        _fail("RISK_INPUT_CUT_MISMATCH")
    payload = json.loads(row["payload_json"])
    provenance = payload["provenance"]
    market = (payload if row["complete"] else payload["known_fields"])["market"]
    references, liquidity, market_at, liquidity_at = history_risk_inputs_v1(history, trigger)
    if trigger.market_snapshot_id is None and not versioned:
        # Older profile journals did not carry a snapshot selector. Check that
        # their original unrestricted reads resolve to the admitted snapshot.
        for component in ("market", "liquidity"):
            scope = dict(
                component=component, chain=trigger.chain, network=trigger.network,
                token_address=trigger.token_address, evaluated_at_utc=trigger.evaluated_at_utc,
                history_cut=trigger.history_cut,
            )
            selected = history.latest_at_or_before(**scope)
            admitted = history.latest_at_or_before(**scope, market_snapshot_id=admitted_snapshot_id)
            if selected != admitted:
                _fail("ADMISSION_INPUT_CUT_MISMATCH")
    context_identity = {
        "schema_version": RISK_CONTEXT_EXPORT_SCHEMA_V1,
        "trigger_id": trigger.trigger_id, "chain": trigger.chain, "network": trigger.network,
        "token_address": trigger.token_address, "available_at_utc": trigger.evaluated_at_utc,
        "risk_seed_digest": provenance["risk_seed_digest"], "payload": payload,
    }
    if (
        provenance.get("history_cut") != trigger.history_cut
        or provenance.get("market_source_records", {}) != references
        or market["liquidity"] != (None if liquidity is None else liquidity.to_dict())
        or market["market_observed_at_utc"] != market_at
        or market["liquidity_observed_at_utc"] != liquidity_at
        or row["available_at_utc"] != trigger.evaluated_at_utc
        or row["context_id"] != canonical_digest(context_identity)
    ):
        _fail("RISK_INPUT_CUT_MISMATCH")
    return references


def verify_admission_v1(
    config: FrozenAdmissionV1, *, bridge_db: Path, history_db: Path, market_db: Path, acquired_db: Path,
    previous=None, runtime_db: Path | None = None, trigger_export: Path | None = None,
    check_budget=None, immutable_sources=False, incremental=False, strict_evidence=False, deadline=None,
    supply_register: Path | None = None, proof_anchor=None, proof_status=None,
):
    """Verify admission from the sources, or extend a checkpoint over the append-only journal.

    Closing and offline replay verify the full history, including publication
    membership and previously verified receipts. A rolling checkpoint checks
    the newly committed inputs and compares the new aggregate head and cursors.
    """
    chain = config.chain
    feature_db = acquired_db.with_name("feature-evidence.sqlite3")
    with (
        _read(bridge_db, deadline=deadline) as bridge, _read(history_db, deadline=deadline) as history,
        SignalSourceHistoryReaderV1(history_db, timeout=5.0 if deadline is None else 0.1) as history_reader,
        _read(market_db, immutable=immutable_sources, deadline=deadline) as market,
        _read(acquired_db, immutable=immutable_sources, deadline=deadline) as acquired,
        (_read(feature_db, immutable=immutable_sources, deadline=deadline) if strict_evidence
         else nullcontext()) as feature,
        (_read(supply_register, immutable=immutable_sources, deadline=deadline)
         if supply_register is not None else nullcontext()) as supply,
    ):
        supply_top = supply_highwater(supply) if supply is not None else None
        meta = admission_meta_v1(bridge)
        if meta is None or meta["profile_digest"] != config.digest:
            _fail("PROFILE_MISMATCH")
        coverage = meta["coverage"]
        if coverage is None:
            coverage = {FUSED_SOURCE: 0, HISTORY_SOURCE: 0}
        if (not isinstance(coverage, dict) or set(coverage) != {FUSED_SOURCE, HISTORY_SOURCE}
                or any(type(v) is not int or v < 0 for v in coverage.values())):
            _fail("COVERAGE_INVALID")
        if proof_anchor is None and previous is not None and (
            previous["profile_digest"] != config.digest or not 0 <= previous["sequence"] <= meta["sequence"]
            or any(previous["coverage"][name] > coverage[name] for name in coverage)
        ):
            _fail("PREFIX_REGRESSED")
        # Older checkpoint artifacts lack the verified watermarks. Seed
        # them with a full pass before using the incremental path.
        rolling = incremental and runtime_db is None and trigger_export is None
        prefix = previous if rolling and previous and {"source_watermarks", "history_highwater"} <= previous.keys() else None
        pinned_gecko = config.main_pool_liquidity or config.launch_curve_policy is not None
        if proof_anchor is not None:
            candidate = open_proof((previous or {}).get("close_proof"), proof_anchor)
            prefix = None
            if candidate is not None and {"counters", "content"} <= candidate.keys():
                counters = {key: value for key, value in previous.items() if key != "close_proof"}
                content = candidate["content"]
                if (counters == candidate["counters"] and counters.get("profile_digest") == config.digest
                        and 0 < counters["sequence"] <= meta["sequence"]
                        and all(counters["coverage"][name] <= coverage[name] for name in coverage)):
                    observed = admission_content_v1(
                        bridge, history, market, acquired, feature, supply, sequence=counters["sequence"],
                        history_cut=content["history_cut"], source_cuts=content["source_cuts"],
                        check_budget=check_budget, pinned_gecko=pinned_gecko,
                    )
                    if observed == content:
                        prefix = counters
            if proof_status is not None:
                proof_status.update({
                    "verified_admissions": 0 if prefix is None else prefix["sequence"],
                    "tail_admissions": meta["sequence"] - (0 if prefix is None else prefix["sequence"]),
                    "mode": "FULL" if prefix is None else "CONTENT_VERIFIED_TAIL",
                })
            # A missing or stale proof is not an input to the full verifier.
            previous = prefix
        observation_top = observation_highwater_v1(market)
        source_tops = {
            FUSED_SOURCE: market.execute("SELECT COALESCE(MAX(rowid),0) FROM fused_v1_snapshots").fetchone()[0],
            HISTORY_SOURCE: acquired.execute("SELECT COALESCE(MAX(rowid),0) FROM signal_source_history_v1").fetchone()[0],
        }
        digest = INITIAL_DIGEST
        sequence = trigger_count = 0
        history_highwater = 0
        latest_key = {}
        covered_before = {FUSED_SOURCE: 0, HISTORY_SOURCE: 0}
        if prefix is not None:
            sequence = prefix["sequence"]
            digest = prefix["journal_digest"]
            trigger_count = prefix["trigger_count"]
            history_highwater = prefix["history_highwater"]
            covered_before = prefix["coverage"]
            latest_key = {source: tuple(key) for source, key in prefix["source_watermarks"].items()}
            if sequence and bridge.execute(
                "SELECT 1 FROM decision_intake_admission_v1 WHERE sequence=?", (sequence,),
            ).fetchone() is None:
                _fail("PREFIX_MISSING")
        if previous is not None and previous["sequence"] == 0 and previous["journal_digest"] != INITIAL_DIGEST:
            _fail("PREFIX_MISMATCH")
        start_sequence = sequence
        rows = bridge.execute(
            """SELECT a.*,p.source_digest,p.metadata_json,p.source_event_at_utc,p.available_at_utc AS processed_at
               FROM decision_intake_admission_v1 a LEFT JOIN decision_intake_processed_source_v1 p
                   USING(source_name,source_row_id) WHERE a.sequence>? ORDER BY a.sequence""",
            (start_sequence,),
        )
        for row in rows:
            sequence += 1
            if check_budget is not None and (sequence - start_sequence) % 64 == 1:
                check_budget()
            source, rowid = row["source_name"], row["source_rowid"]
            payload = json.loads(row["payload_json"])
            # The legacy contract predates pinned admission history cuts.
            # Only its older receipts use full fused snapshots and capture-time freshness.
            legacy_receipt = not strict_evidence and "history_cut" not in payload
            bound_snapshot = "market_snapshot_id" in payload
            available = row["available_at_utc"]
            parent_available = None
            if source == FUSED_SOURCE:
                raw = market.execute(
                    "SELECT * FROM fused_v1_snapshots WHERE rowid=?", (rowid,),
                ).fetchone()
                if raw is None:
                    _fail("FUSED_INPUT_MISSING")
                candidate = DurableDecisionIntakeBridgeV1.fused_candidate_for_scope(
                    chain, "mainnet", raw["snapshot_id"], raw["snapshot_json"], raw["quality_json"],
                    legacy_receipt=legacy_receipt,
                )
                if (raw["chain"], raw["address"], canonical_utc(raw["fused_at_utc"])) != (
                    candidate.fused_snapshot.identity.chain, candidate.token_address,
                    canonical_utc(candidate.event_at_utc),
                ):
                    _fail("FUSED_INPUT_SCOPE_MISMATCH")
                highwater = payload["verdict"]["observation_highwater"]
                if type(highwater) is not int or not 0 <= highwater <= observation_top:
                    _fail("OBSERVATION_BOUNDARY_INVALID")
                supply_cut = payload["verdict"].get("mint_supply_highwater")
                if supply is not None and (type(supply_cut) is not int or not 0 <= supply_cut <= supply_top):
                    _fail("MINT_SUPPLY_BOUNDARY_INVALID")
                prior = latest_snapshot_admission_v1(
                    bridge, candidate.token_address, canonical_utc(candidate.event_at_utc), candidate.row_id,
                    available, before_sequence=sequence,
                )
                verdict = snapshot_admission_v1(
                    config, market, candidate.fused_snapshot, None if prior is None else prior["verdict"],
                    highwater=highwater, evaluated_at_utc=available, legacy_receipt=legacy_receipt,
                    supply_register=supply, mint_supply_highwater=supply_cut,
                )
                admitted_snapshot_id = candidate.row_id
            elif source == HISTORY_SOURCE:
                highwater = payload.get("market_read_highwater")
                if highwater is not None and (type(highwater) is not int or not 0 <= highwater <= source_tops[FUSED_SOURCE]):
                    _fail("MARKET_READ_BOUNDARY_INVALID")
                raw = acquired.execute(
                    "SELECT * FROM signal_source_history_v1 WHERE rowid=?", (rowid,),
                ).fetchone()
                if raw is None:
                    _fail("ACQUISITION_INPUT_MISSING")
                candidate = DurableDecisionIntakeBridgeV1._history_candidate(raw, legacy_receipt=legacy_receipt)
                record = candidate.history[0].record
                if (record.chain, record.network) != (chain, "mainnet"):
                    _fail("ACQUISITION_SCOPE_MISMATCH")
                cutoff = (acquisition_snapshot_cutoff_v1(record, available) if bound_snapshot
                          else canonical_utc(record.persisted_at_utc))
                final = acquisition_history_parent_v1(feature, record) if strict_evidence else None
                if strict_evidence and final is None:
                    _fail("ACQUISITION_FINAL_MISSING")
                if final is not None:
                    parent_available = final["evaluated_at_utc"]
                if final is not None and final["market_id"] is not None:
                    parent = snapshot_admission_parent_v1(bridge, final["market_id"], before_sequence=sequence)
                    if parent is None:
                        _fail("ACQUISITION_MARKET_PARENT_MISSING")
                    parent_available = max(parent_available, parent["available_at_utc"])
                    prior = parent if highwater is None or parent["source_rowid"] <= highwater else None
                else:
                    prior = latest_snapshot_admission_v1(
                        bridge, record.token_address, cutoff, "\uffff", cutoff, before_sequence=sequence,
                        source_highwater=highwater,
                    )
                verdict = acquisition_admission_v1(record, prior)
                admitted_snapshot_id = verdict["snapshot_id"]
            else:
                _fail("UNKNOWN_INPUT_SOURCE")
            if rowid <= covered_before[source]:
                _fail("SOURCE_CURSOR_OVERLAP")
            event_at = canonical_utc(candidate.event_at_utc)
            if (
                row["sequence"] != sequence or row["source_row_id"] != candidate.row_id
                or row["token_address"] != candidate.token_address or row["source_digest"] != candidate.source_digest
                or row["event_at_utc"] != event_at or row["source_event_at_utc"] != event_at
                or row["processed_at"] != available or canonical_utc(available) != available
                or available < canonical_utc(candidate.ready_at) or available < event_at
            ):
                _fail("INPUT_LINKAGE_MISMATCH")
            source_read = {}
            if "history_cut" in payload and candidate.producer_available_at is not None:
                receipt = bridge.execute(
                    "SELECT * FROM decision_intake_source_read_v1 WHERE source_name=? AND source_row_id=?",
                    (source, candidate.row_id),
                ).fetchone()
                if (receipt is None or receipt["source_rowid"] != rowid
                        or not rowid <= receipt["source_highwater"] <= source_tops[source]
                        or max(receipt["read_at_utc"], parent_available or "") != available
                        or receipt["observation_highwater"] != highwater):
                    _fail("SOURCE_READ_MISMATCH")
                source_read = {"source_read_highwater": receipt["source_highwater"]}
                if source == HISTORY_SOURCE and highwater is not None:
                    source_read["market_read_highwater"] = highwater
            latest_key[source] = max(latest_key.get(source, ("", "")), (event_at, candidate.row_id))
            kinds = candidate.trigger_kinds if verdict["state"] == "ADMITTED" else ()
            baselines = ()
            if kinds and source == FUSED_SOURCE and config.material_change_bps is not None:
                kinds, baselines = DurableDecisionIntakeBridgeV1._plan_snapshot(
                    candidate, trigger_every_snapshot=False, material_change_bps=config.material_change_bps,
                    baseline=lambda component, _chain, _network, token: snapshot_replay_baseline_v1(
                        bridge, token, component, sequence,
                    ),
                )
            ids = payload["history_record_ids"]
            if bound_snapshot and payload["market_snapshot_id"] != admitted_snapshot_id:
                _fail("ADMISSION_INPUT_CUT_MISMATCH")
            if json.loads(row["metadata_json"]) != {**candidate.metadata, "history_record_ids": ids}:
                _fail("PROCESSED_METADATA_MISMATCH")
            if strict_evidence and verdict["state"] != "ADMITTED":
                candidate = replace(candidate, history=())
            history_highwater = max(history_highwater, _captured_history(history, candidate, available, ids))
            history_cut = history_highwater if "history_cut" in payload else None
            # Intake suppresses triggers with no materializable source, even
            # for admitted snapshots. Later receipts can share the same clock,
            # so use the reconstructed history highwater as well as time.
            if kinds and not candidate.history and not history_reader.has_any_at_or_before(
                chain=chain, network=candidate.network, token_address=candidate.token_address,
                evaluated_at_utc=available, history_cut=history_highwater,
            ):
                kinds = ()
            triggers = {
                trigger.trigger_id: trigger.to_dict() for kind in kinds
                for trigger in (intake_trigger_v1(
                    source=source, row_id=candidate.row_id, identity=candidate.trigger_identity,
                    chain=chain, network="mainnet", token=candidate.token_address, kind=kind,
                    available=available, source_digest=candidate.source_digest,
                    history_cut=history_cut,
                    market_snapshot_id=admitted_snapshot_id if bound_snapshot else None,
                ),)
            }
            links = bridge.execute(
                """SELECT s.trigger_id,t.trigger_json FROM decision_intake_source_trigger_v1 s
                   LEFT JOIN decision_intake_trigger_v1 t USING(trigger_id)
                   WHERE s.source_name=? AND s.source_row_id=?""", (source, candidate.row_id),
            )
            if {tid: json.loads(data) if data else None for tid, data in links} != triggers:
                _fail("TRIGGER_LINKAGE_MISMATCH")
            if history_cut is not None:
                for trigger in triggers.values():
                    _verify_risk_cut(bridge, history_reader, ShadowDecisionTriggerV1.from_dict(trigger), admitted_snapshot_id)
            trigger_count += len(triggers)
            expected = {
                "source_name": source, "source_row_id": candidate.row_id, "source_rowid": rowid,
                "source_digest": candidate.source_digest, "chain": chain, "network": "mainnet",
                "token_address": candidate.token_address, "event_at_utc": event_at, "available_at_utc": available,
                "profile_digest": config.digest, "verdict": verdict, "trigger_ids": sorted(triggers),
                "history_record_ids": ids,
                **({"history_cut": history_cut} if history_cut is not None else {}),
                **({"market_snapshot_id": admitted_snapshot_id} if bound_snapshot else {}),
                **source_read,
                **({"snapshot_baselines": {item["component"]: item["metrics"] for item in baselines}}
                   if config.material_change_bps is not None else {}),
            }
            if payload != expected:
                _fail("VERDICT_MISMATCH")
            digest = admission_journal_digest_v1(digest, sequence, expected)
            if previous is not None and sequence == previous["sequence"] and digest != previous["journal_digest"]:
                _fail("PREFIX_MISMATCH")
        if (sequence, digest) != (meta["sequence"], meta["journal_digest"]):
            _fail("JOURNAL_MISMATCH")
        watermarks = {
            source: (event_at, row_id) for source, event_at, row_id in bridge.execute(
                """SELECT source_name,last_event_at_utc,last_row_id FROM decision_intake_watermark_v1
                   WHERE last_event_at_utc IS NOT NULL OR last_row_id IS NOT NULL""",
            )
        }
        if watermarks != latest_key:
            _fail("SOURCE_WATERMARK_MISMATCH")
        if prefix is not None and rolling:
            counters = dict(bridge.execute(
                "SELECT name,value FROM decision_intake_counter_v1 WHERE name IN (?,?)",
                (_COUNTER_PROCESSED, _COUNTER_TRIGGERS),
            ))
            if counters != {_COUNTER_PROCESSED: sequence, _COUNTER_TRIGGERS: trigger_count}:
                _fail("INPUT_OR_TRIGGER_COUNT_MISMATCH")
        else:
            for table, expected_count in (
                ("decision_intake_processed_source_v1", sequence),
                ("decision_intake_trigger_v1", trigger_count),
                ("decision_intake_source_trigger_v1", trigger_count),
            ):
                if bridge.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] != expected_count:
                    _fail("INPUT_OR_TRIGGER_COUNT_MISMATCH")
        for source, db, table, scope, args in (
            (FUSED_SOURCE, market, "fused_v1_snapshots", "lower(trim(chain)) IN (" +
             ",".join("?" for _ in CHAIN_NAMESPACES[chain]) + ")", CHAIN_NAMESPACES[chain]),
            (HISTORY_SOURCE, acquired, "signal_source_history_v1", "chain=? AND network='mainnet'", (chain,)),
        ):
            bound = coverage[source]
            if bound > db.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {table}").fetchone()[0]:
                _fail("SOURCE_CURSOR_REGRESSED")
            lower = covered_before[source]
            raw_count = db.execute(
                f"SELECT COUNT(*) FROM {table} WHERE rowid>? AND rowid<=? AND {scope}", (lower, bound, *args),
            ).fetchone()[0]
            covered = bridge.execute(
                """SELECT COUNT(*) FROM decision_intake_admission_v1
                   WHERE source_name=? AND source_rowid>? AND source_rowid<=?""",
                (source, lower, bound),
            ).fetchone()[0]
            if raw_count != covered:
                _fail("SOURCE_COVERAGE_MISMATCH")
        frontier = bridge.execute("SELECT * FROM decision_intake_publication_frontier_v1").fetchone()
        if frontier is not None and (prefix is None or not rolling):
            members = tuple(row[0] for row in bridge.execute(
                "SELECT trigger_id FROM decision_intake_publication_closed_trigger_v1 ORDER BY trigger_id",
            ))
            expected_members = tuple(row[0] for row in bridge.execute(
                "SELECT trigger_id FROM decision_intake_trigger_v1 WHERE evaluated_at_utc<=? ORDER BY trigger_id",
                (frontier["closed_through_utc"],),
            ))
            if (
                members != expected_members or len(members) != frontier["durable_trigger_count"]
                or canonical_digest({"identities": members}) != frontier["identity_digest"]
            ):
                _fail("PUBLICATION_FRONTIER_MISMATCH")
        if runtime_db is not None:
            if frontier is None or len(members) != trigger_count:
                _fail("FINAL_FRONTIER_INCOMPLETE")
            if bridge.execute("SELECT inflight_json FROM decision_intake_admission_meta_v1").fetchone()[0] is not None:
                _fail("FINAL_SOURCE_INFLIGHT")
            with _read(runtime_db) as runtime:
                actual = runtime.execute("SELECT trigger_json FROM shadow_decision_trigger_v1 ORDER BY trigger_id")
                expected = bridge.execute("SELECT trigger_json FROM decision_intake_trigger_v1 ORDER BY trigger_id")
                _compare_triggers(expected, actual, check_budget)
                repositories = SignalMaterializationRepositoriesV1(history=history_reader)
                for index, (data, digest_at_runtime) in enumerate(runtime.execute(
                    """SELECT t.trigger_json,i.materialization_digest FROM shadow_decision_trigger_v1 t
                       JOIN shadow_decision_runtime_item_v1 i USING(trigger_id)
                       WHERE (i.state='COMMITTED' OR i.materialization_digest IS NOT NULL)
                         AND json_type(t.trigger_json,'$.history_cut')='integer'""",
                )):
                    if check_budget is not None and index % 64 == 0:
                        check_budget()
                    trigger = ShadowDecisionTriggerV1.from_dict(json.loads(data))
                    materialized = materialize_signal_sources_v1(
                        repositories=repositories, **trigger.history_selection,
                        identity=SignalEvaluationIdentityV1(trigger.chain, trigger.network, trigger.token_address),
                        evaluated_at_utc=trigger.evaluated_at_utc,
                    )
                    if materialized.materialization_digest != digest_at_runtime:
                        _fail("SIGNAL_INPUT_CUT_MISMATCH")
        if trigger_export is not None:
            with trigger_export.open(encoding="utf-8") as export:
                expected = bridge.execute(
                    "SELECT trigger_json FROM decision_intake_trigger_v1 ORDER BY evaluated_at_utc,durable_order,trigger_id",
                )
                _compare_triggers(expected, ((line,) for line in export), check_budget)
        result = {
            "profile_digest": config.digest, "sequence": sequence, "journal_digest": digest,
            "coverage": coverage, "trigger_count": trigger_count,
            "frontier_digest": None if frontier is None else frontier["identity_digest"],
            **({"source_watermarks": {source: list(key) for source, key in latest_key.items()},
                "history_highwater": history_highwater} if rolling else {}),
        }
        if rolling and proof_anchor is not None and sequence:
            content = admission_content_v1(
                bridge, history, market, acquired, feature, supply, sequence=sequence,
                history_cut=history_highwater, check_budget=check_budget, pinned_gecko=pinned_gecko,
            )
            result["close_proof"] = seal_proof(proof_anchor, {"content": content, "counters": dict(result)})
        return result


def _compare_triggers(expected, actual, check_budget):
    for index, (left, right) in enumerate(zip_longest(expected, actual)):
        if check_budget is not None and index % 128 == 0:
            check_budget()
        if left is None or right is None or json.loads(left[0]) != json.loads(right[0]):
            _fail("TRIGGER_ARTIFACT_MISMATCH")


def verify_admission_segment_v1(bridge_db, triggers, *, check_budget=None, deadline=None):
    with _read(bridge_db, deadline=deadline) as bridge:
        for index, trigger in enumerate(triggers):
            if check_budget is not None and index % 16 == 0:
                check_budget()
            row = bridge.execute(
                """SELECT t.trigger_json FROM decision_intake_trigger_v1 t
                   JOIN decision_intake_publication_closed_trigger_v1 c USING(trigger_id)
                   WHERE t.trigger_id=?""", (trigger.trigger_id,),
            ).fetchone()
            if row is None or json.loads(row[0]) != trigger.to_dict():
                _fail("SEGMENT_TRIGGER_MISMATCH")
