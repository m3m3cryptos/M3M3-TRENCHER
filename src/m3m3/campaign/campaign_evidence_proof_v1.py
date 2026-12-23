"""Incremental verification of the campaign-owned decision input and output stores."""
from __future__ import annotations

from contextlib import ExitStack, closing
from dataclasses import asdict, replace
from decimal import Decimal
from functools import lru_cache
import json
import sqlite3

from m3m3.campaign.admission_profile_bridge_v1 import CONTRACT_KEY
from m3m3.campaign.admission_replay_v1 import _captured_history, _verify_risk_cut
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1, _canonical_chain, intake_trigger_v1,
)
from m3m3.campaign.evidence_provenance_comparison_v1 import compare_campaign_v1
from m3m3.campaign.shadow_decision_runtime_v1 import decision_evidence_manifest_v1
from m3m3.data_contract.observation import DERIVATION_VERSION, ObservationValue, derive_core_features
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1
from m3m3.decision.evidence_provenance_contract_v1 import EvidenceStreamV1, EvidenceTimeV1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1, materialize_signal_sources_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import (
    CANONICAL_FUSED_SOURCE_V1, WATCH_SOURCE_V1, OutcomeEvidencePointV1,
)
from m3m3.decision.outcome_observation_v1 import FusedMarketEvidenceReaderV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionPipelineStateV1, ShadowDecisionTriggerV1, shadow_decision_evaluation_id_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.decision.shadow_decision_ledger_contract_v1 import GENESIS_HASH_V1
from m3m3.events.feature_evidence_v1 import FeatureEvidenceSnapshotV1, LEGACY_HISTORY_REFERENCE, digest as feature_digest
from m3m3.fusion.projection_v1 import project_fused_v1
from m3m3.fusion.v1 import DERIVED_OPERANDS, FEATURE_REGISTRY, FusionPolicyV1, _snapshot_id, field_digest
from m3m3.storage.admitted_watch_price_v1 import AdmittedWatchPriceReaderV1
from m3m3.storage.evidence_provenance_comparison_v1 import (
    evidence_journal_path_v1, open_comparison_journal_v1, validated_market_field_v1,
)
from m3m3.storage.feature_evidence_v1 import acquisition_history_parent_v1
from m3m3.storage.fused_v1 import fused_snapshot_from_payload, shadow_observation_pool_join_v1
from m3m3.storage.evidence_provenance_v1 import (
    FEATURE_STREAM, MARKET_STREAM, PAGE_ROWS, EvidenceIntegrityErrorV1, _require, full_audit_v1,
)
from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1


TABLES = {
    "market": ("fused_v1_snapshots", "snapshot_id"),
    "feature": ("feature_evidence_snapshot_v1", "snapshot_id"),
    "acquired": ("signal_source_history_v1", "record_id"),
    "history": ("signal_source_history_v1", "record_id"),
    "processed": ("decision_intake_processed_source_v1", "source_row_id"),
    "intake": ("decision_intake_trigger_v1", "trigger_id"),
    "runtime": ("shadow_decision_runtime_item_v1", "evaluation_id"),
    "ledger": ("shadow_decision_ledger_v1", "ledger_entry_id"),
    "outcomes": ("outcome_observation_v1", "observation_id"),
}
GENESIS = canonical_digest({"evidence_prefix": 1})
STRICT_RECORD_ROWS = 1024
STRICT_MARKET_RECORD_ROWS = 2048
TERMINAL = {"LEDGER_COMMITTED", "EXPIRED", "NOT_ADMITTED_LOAD"}
WAITING = {state.value for state in ShadowDecisionPipelineStateV1} - TERMINAL


def _at(db, table, column, key):
    _require(db is not None, "EVIDENCE_DEPENDENCY_STORE")
    return db.execute(f"SELECT rowid AS position,* FROM {table} WHERE {column}=?", (key,)).fetchone()


def verify_prefix_v1(db, role, validate, previous=None, *, budget=PAGE_ROWS, check_budget=None,
                     should_yield=None, admitted=None, closing_cut=False, through=None):
    """Verify one frozen table prefix. A nonterminal row is left for the next page."""
    table, identity = TABLES[role]
    state = dict(previous or {"position": 0, "row_digest": None, "digest": GENESIS, "seen": 0,
                              "failure": None})
    rows = 0
    current = state.get("id")
    cut = published_head = None
    if closing_cut:
        state.setdefault("admitted_through", state["position"])
        state["not_admitted"] = list(state.get("not_admitted", ()))
    try:
        published_head = db.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {table}").fetchone()[0]
        cut = published_head if through is None else through
        _require(cut <= published_head, "EVIDENCE_SOURCE_CUT_UNAVAILABLE")
        _require(type(state["seen"]) is int and cut >= state["seen"] >= state["position"] >= 0,
                 "EVIDENCE_HEAD_ROLLBACK")
        if state["position"]:
            anchor = _at(db, table, "rowid", state["position"])
            current = state.get("id")
            _require(anchor is not None and canonical_digest(dict(anchor)) == state["row_digest"],
                     "EVIDENCE_HEAD_MISMATCH")
        state["seen"] = cut
        if state["position"] < cut and not state["failure"]:
            for row in db.execute(
                f"SELECT rowid AS position,* FROM {table} WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?",
                (state["position"], cut, -1 if budget is None else budget),
            ):
                if should_yield is not None and should_yield():
                    break
                if check_budget is not None:
                    check_budget()
                current = row[identity]
                rows += 1
                _require(row["position"] == state["position"] + 1, "EVIDENCE_PREFIX_GAP")
                eligible = admitted is None or admitted(row)
                if not eligible and not closing_cut:
                    break
                if eligible and not validate(row):
                    break
                digest = canonical_digest(dict(row))
                if eligible:
                    state["digest"] = canonical_digest([state["digest"], digest])
                    if closing_cut:
                        state["admitted_through"] = row["position"]
                else:
                    state["not_admitted"].append({
                        "position": row["position"], "id": current,
                        "chain": _canonical_chain(row["chain"]), "digest": digest,
                    })
                state.update(position=row["position"], id=current, row_digest=digest)
    except (ValueError, KeyError, IndexError, TypeError, AttributeError, OverflowError, sqlite3.DatabaseError) as error:
        state["failure"] = state["failure"] or {"id": current, "code": (
            str(error) if isinstance(error, EvidenceIntegrityErrorV1) else type(error).__name__
        )}
    return {
        "cursor": state, "cut": cut, "rows": rows,
        **({"published_head": published_head} if through is not None else {}),
        "remaining": None if cut is None else max(0, cut - state["position"]),
        "status": "MISMATCH" if state["failure"] else "MATCH" if cut == state["position"] else "PENDING",
    }


def _history(row):
    try:
        record = SignalSourceHistoryReaderV1._record(row)
    except ValueError as error:
        raise EvidenceIntegrityErrorV1("EVIDENCE_HISTORY_PAYLOAD") from error
    _verify_history_identity(record)
    return record


def _verify_history_identity(record):
    scope = {name: getattr(record, name) for name in (
        "schema_version", "component", "chain", "network", "token_address", "observed_at_utc",
        "persisted_at_utc", "source_name", "source_version", "source_identity", "source_digest",
    )}
    _require(record.record_id == canonical_digest(scope), "EVIDENCE_HISTORY_ID")
    _require(record.observed_at_utc is not None and record.observed_at_utc <= record.persisted_at_utc,
             "EVIDENCE_HISTORY_CLOCK")


def _open(stack, path, *, immutable=False):
    uri = path.as_uri() + ("?mode=ro&immutable=1" if immutable else "?mode=ro")
    db = stack.enter_context(closing(sqlite3.connect(uri, uri=True, timeout=0.025)))
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
    return db


def campaign_evidence_proof_v1(paths, chains, *, previous=None, full=False, close=False,
                               check_budget=None, should_yield=None, market_through=None):
    """Certify bounded record batches or rebuild the same heads from genesis."""
    prior = {} if previous is None else previous["streams"]
    contract = json.loads(paths.contract.read_bytes())
    protocol = contract["evidence_provenance_protocol"]
    streams = {}
    summary = {}
    with ExitStack() as stack:
        feature_root = paths.feature_root
        dbs = {}
        readers = {}

        def open_store(key, path):
            try:
                dbs[key] = _open(stack, path, immutable=full)
            except (OSError, sqlite3.Error):
                dbs[key] = None

        def open_history(key, path):
            try:
                reader = stack.enter_context(SignalSourceHistoryReaderV1(path, immutable=full, timeout=0.025))
                db = reader._connection
                db.execute("BEGIN")
                reader.input_cut()
            except (OSError, ValueError, sqlite3.Error):
                db = reader = None
            dbs[key] = db
            readers[key] = reader

        # Capture workers can publish outcomes while the market worker writes.
        # Pin the outcomes first so every committed price parent is visible.
        for chain in chains:
            open_store((chain, "outcomes"), paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3")
        open_store("feature", feature_root / "feature-evidence.sqlite3")
        open_history("acquired", feature_root / "source-history.sqlite3")
        open_store("market", paths.market_db)
        for chain in chains:
            intake, runtime = paths.intake_root(chain), paths.runtime_root(chain)
            open_history((chain, "history"), intake / "source-history.sqlite3")
            open_store((chain, "processed"), intake / "bridge-state.sqlite3")
            open_store((chain, "runtime"), runtime / "state/runtime.sqlite3")
            open_store((chain, "ledger"), runtime / "ledger/shadow-decisions.sqlite3")

        source_stores = {role: (dbs[role], role) for role in ("market", "feature", "acquired")}
        source_stores.update({f"{chain}.processed": (dbs[chain, "processed"], "processed") for chain in chains})
        close_cuts = (previous or {}).get("close_cuts")
        if close or close_cuts is not None:
            frozen = {key: None if db is None else db.execute(
                f"SELECT COALESCE(MAX(rowid),0) FROM {TABLES[role][0]}",
            ).fetchone()[0] for key, (db, role) in source_stores.items()}
            _require(close_cuts is None or close_cuts == frozen, "EVIDENCE_CLOSE_CUT_CHANGED")
            close_cuts = frozen

        def scan(key, role, db, validate, *, admitted=None, through=None):
            previous_stream = prior.get(key, {})
            if db is None:
                cursor = dict(previous_stream.get("cursor") or {})
                cursor["failure"] = cursor.get("failure") or {"id": cursor.get("id"), "code": "EVIDENCE_STORE_UNAVAILABLE"}
                streams[key] = {"status": "MISMATCH", "rows": 0, "cut": None, "remaining": None, "cursor": cursor}
            else:
                streams[key] = verify_prefix_v1(
                    db, role, validate, previous_stream.get("cursor") or None,
                    budget=None if full else STRICT_MARKET_RECORD_ROWS if role == "market" else STRICT_RECORD_ROWS,
                    check_budget=check_budget, admitted=admitted, should_yield=should_yield,
                    closing_cut=close_cuts is not None and admitted is not None, through=through,
                )

        market, feature, acquired = (dbs[role] for role in ("market", "feature", "acquired"))
        pool_join = None if market is None else shadow_observation_pool_join_v1(market)
        observation_top = None if market is None else market.execute(
            "SELECT COALESCE(MAX(rowid),0) FROM shadow_v1_observations",
        ).fetchone()[0]
        watch = None
        if feature is not None and feature.execute(
            "SELECT 1 FROM sqlite_master WHERE name='admitted_watch_price_v1'",
        ).fetchone() is not None:
            watch = stack.enter_context(AdmittedWatchPriceReaderV1(
                feature_root / "feature-evidence.sqlite3", immutable=full,
            ))
            watch.db.execute("BEGIN")

        def admitted_source(chain, source, key):
            _require(chain in chains, "EVIDENCE_SOURCE_SCOPE")
            bridge = dbs[chain, "processed"]
            _require(bridge is not None, "EVIDENCE_DEPENDENCY_STORE")
            return bridge.execute(
                "SELECT 1 FROM decision_intake_processed_source_v1 WHERE source_name=? AND source_row_id=?",
                (source, key),
            ).fetchone() is not None

        # A feature final and several outcomes can cite the same market row.
        # The market transaction pins both the row and its validation inputs.
        @lru_cache(maxsize=256)
        def market_row(row):
            chain = _canonical_chain(row["chain"])
            _require(chain in chains, "EVIDENCE_MARKET_SCOPE")
            value = json.loads(row["snapshot_json"], parse_float=Decimal)
            time = value["time"]
            stamp = EvidenceTimeV1(time["available_at_utc"], "market_publication")
            evaluated = canonical_utc(time["fused_at_utc"])
            _require(type(time.get("source_highwater")) is int and 0 < time["source_highwater"] <= observation_top
                     and max(evaluated, canonical_utc(time["source_cutoff_utc"])) <= stamp.at_utc,
                     "EVIDENCE_MARKET_INPUT_CUT")
            fields = value["features"]
            _require(fields.keys() <= FEATURE_REGISTRY.keys(), "MARKET_FEATURE_SCHEMA")
            for name, field in fields.items():
                if field["availability"] != "VALUE":
                    continue
                _require(bool(field.get("source_digest")) and field.get("source_available_at") is not None,
                         "EVIDENCE_MARKET_FIELD_LINEAGE")
                observed = canonical_utc(field["source_observed_at"])
                _require(observed <= evaluated and field["age_seconds"] == Decimal(str(
                    (parse_utc(evaluated) - parse_utc(observed)).total_seconds(),
                )), "MARKET_FIELD_AGE")
                roles = DERIVED_OPERANDS.get(name)
                if roles is None:
                    validated_market_field_v1(market, value, name, field, stamp, *pool_join, strict=True)
                    continue
                _require(tuple(field.get("operands", ())) == roles and field.get("derivation_version") == DERIVATION_VERSION,
                         "MARKET_DERIVATION_ROLES")
                operands = {role: ObservationValue.observed(
                    float(fields[role]["value"]), unit=fields[role]["unit"], source_path=role, observed_at=None,
                ) for role in roles}
                reduced = derive_core_features(operands)[name]
                _require((Decimal(str(reduced.value)), reduced.unit) == (field["value"], field["unit"])
                         and field_digest(reduced) == field["source_digest"], "MARKET_DERIVATION_VALUE")
                _require(observed == min(canonical_utc(fields[role]["source_observed_at"]) for role in roles)
                         and canonical_utc(field["source_available_at"]) == max(
                             canonical_utc(fields[role]["source_available_at"]) for role in roles
                         ), "MARKET_DERIVATION_CLOCK")
            snapshot = fused_snapshot_from_payload(json.loads(row["snapshot_json"]))
            policy = FusionPolicyV1(snapshot.provenance.max_source_age_seconds, snapshot.provenance.fusion_policy_version)
            _require(snapshot.provenance.fusion_policy_hash == policy.policy_hash
                     and (snapshot.identity.chain, snapshot.identity.address, snapshot.time.fused_at_utc) == (
                         row["chain"], row["address"], row["fused_at_utc"],
                     ) and row["snapshot_id"] == snapshot.identity.snapshot_id == _snapshot_id(
                         snapshot.identity.chain, snapshot.identity.address, snapshot.time.fused_at_utc,
                         policy, snapshot.features,
                     ), "EVIDENCE_MARKET_SNAPSHOT_ID")
            return True

        acquired_reader = readers["acquired"]

        def feature_row(row):
            payload = json.loads(row["payload_json"])
            snapshot = FeatureEvidenceSnapshotV1.from_dict(payload)
            _require(all(getattr(snapshot, name) == row[name] for name in row.keys()
                         if name not in {"position", "payload_json"}), "EVIDENCE_FEATURE_ROW")
            _require(snapshot.chain in chains and snapshot.network == "mainnet"
                     and snapshot.materialized_at_utc <= snapshot.evaluated_at_utc, "EVIDENCE_FEATURE_SCOPE")
            status = snapshot.availability
            if status not in {"AVAILABLE", "PARTIAL"} or {"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"} & set(payload["reason_codes"]):
                return True
            plan = _at(feature, "feature_evidence_acquisition_plan_v1", "acquisition_id", snapshot.acquisition_id)
            _require(plan is not None, "EVIDENCE_FINAL_PLAN")
            plan_payload = json.loads(plan["plan_json"])
            source = plan_payload["candidate"]
            _require(plan["plan_digest"] == feature_digest(plan_payload)
                     and canonical_utc(plan["created_at_utc"]) <= snapshot.evaluated_at_utc
                     and (source["chain"], source["network"], source["token_address"]) == (
                         snapshot.chain, snapshot.network, snapshot.token_address,
                     ) and snapshot.acquisition_id == feature_digest({
                         "policy": plan["policy_digest"], "chain": snapshot.chain, "network": snapshot.network,
                         "token": snapshot.token_address, "source": source["source_identity"],
                         "source_digest": source["source_digest"],
                     }), "EVIDENCE_FINAL_PLAN")
            anchor = _at(market, TABLES["market"][0], "snapshot_id", source["source_identity"])
            _require(anchor is not None, "EVIDENCE_FINAL_MARKET_PARENT")
            anchor_payload = json.loads(anchor["snapshot_json"])
            _require(feature_digest(anchor_payload) == source["source_digest"]
                     and _canonical_chain(anchor["chain"]) == snapshot.chain
                     and anchor["address"] == snapshot.token_address
                     and canonical_utc(anchor_payload["time"]["available_at_utc"]) <= snapshot.evaluated_at_utc,
                     "EVIDENCE_FINAL_MARKET_PARENT")
            if not admitted_source(snapshot.chain, "FUSED_SNAPSHOTS", source["source_identity"]):
                market_row(anchor)
            refs = [ref.removeprefix(LEGACY_HISTORY_REFERENCE) for ref in payload["raw_evidence_references"]
                    if ref.startswith(LEGACY_HISTORY_REFERENCE)]
            binding = _at(feature, "feature_evidence_history_binding_v1", "snapshot_id", snapshot.snapshot_id)
            _require(binding is not None and acquired_reader is not None
                     and (not refs or refs == [binding["record_id"]]), "EVIDENCE_FINAL_HISTORY_BINDING")
            if "snapshot_position" in binding.keys():
                _require(binding["snapshot_position"] == row["position"], "EVIDENCE_FINAL_HISTORY_BINDING")
            match = acquired_reader.match_acquisition(
                component=row["component_name"], chain=row["chain"], network=row["network"],
                token_address=row["token_address"], observed_at_utc=payload["observed_at_utc"],
                evaluated_at_utc=payload["evaluated_at_utc"], source_name=payload["source"],
                values=payload["normalized_feature_values"], record_id=binding["record_id"],
            )
            _require(match is not None, "EVIDENCE_FINAL_HISTORY")
            _verify_history_identity(match)
            if "fused_projection" in match.payload:
                projected = project_fused_v1(fused_snapshot_from_payload(anchor_payload), snapshot.component_name)
                _require(projected is not None and (match.source_identity, match.payload["fused_projection"]) == (
                    projected.source_identity, projected.references,
                ), "EVIDENCE_FINAL_MARKET_PROJECTION")
            elif not refs:
                _require(match.source_identity == snapshot.snapshot_id, "EVIDENCE_FINAL_HISTORY_ID")
            return True

        scan("market", "market", market, market_row, admitted=lambda row: admitted_source(
            _canonical_chain(row["chain"]), "FUSED_SNAPSHOTS", row["snapshot_id"],
        ), through=None if full or close_cuts is not None else market_through)
        scan("feature", "feature", feature, feature_row)
        def acquired_row(row):
            record = _history(row)
            _require(record.chain in chains and record.network == "mainnet", "EVIDENCE_ACQUIRED_SCOPE")
            if feature is None or feature.execute("""SELECT 1 FROM sqlite_master
                 WHERE name='feature_evidence_history_binding_v1'""").fetchone() is None:
                return False
            final = feature.execute("""SELECT s.component_name,s.availability,s.payload_json
                FROM feature_evidence_history_binding_v1 b JOIN feature_evidence_snapshot_v1 s USING(snapshot_id)
                WHERE b.record_id=? ORDER BY b.snapshot_id LIMIT 1""", (record.record_id,)).fetchone()
            if final is None:
                return False
            _require(final["component_name"] == record.component and final["availability"] in {"AVAILABLE", "PARTIAL"}
                     and not {"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"} &
                     set(json.loads(final["payload_json"])["reason_codes"]), "EVIDENCE_ACQUIRED_FINAL")
            return True

        scan("acquired", "acquired", acquired, acquired_row, admitted=lambda row: admitted_source(
            row["chain"], "SOURCE_HISTORY", row["record_id"],
        ))
        for chain in chains:
            def run_chain(chain):
                history, bridge, runtime, ledger, outcomes = (
                    dbs[chain, role] for role in ("history", "processed", "runtime", "ledger", "outcomes")
                )
                history_reader = readers[chain, "history"]
                profiled = chain in contract.get(CONTRACT_KEY, {})

                def processed_source(source, key):
                    return bridge.execute(
                        """SELECT rowid AS position,* FROM decision_intake_processed_source_v1
                           WHERE source_name=? AND source_row_id=?""", (source, key),
                    ).fetchone()

                def admitted(receipt):
                    if not profiled:
                        return True
                    verdict = bridge.execute(
                        """SELECT json_extract(payload_json,'$.verdict.state'),available_at_utc
                           FROM decision_intake_admission_v1 WHERE source_name=? AND source_row_id=?""",
                        (receipt["source_name"], receipt["source_row_id"]),
                    ).fetchone()
                    _require(verdict is not None and verdict[0] in {"ADMITTED", "FILTERED", "PENDING"}
                             and verdict[1] == receipt["available_at_utc"], "EVIDENCE_SOURCE_ADMISSION")
                    return verdict[0] == "ADMITTED"

                def acquisition_parents(record):
                    _require(feature is not None, "EVIDENCE_DEPENDENCY_STORE")
                    final = acquisition_history_parent_v1(feature, record)
                    _require(final is not None, "EVIDENCE_ACQUISITION_ANCESTOR")
                    market_parent = None if final["market_id"] is None else processed_source(
                        "FUSED_SNAPSHOTS", final["market_id"],
                    )
                    return final, market_parent

                def verify_source_ancestry(receipt, trigger_parent, trigger):
                    _require(receipt["position"] <= trigger_parent["position"]
                             and receipt["available_at_utc"] <= trigger.evaluated_at_utc
                             and admitted(receipt), "EVIDENCE_DECISION_SOURCE_ANCESTOR")
                    if receipt["source_name"] == "SOURCE_HISTORY":
                        record = _at(acquired, TABLES["acquired"][0], "record_id", receipt["source_row_id"])
                        _require(record is not None, "EVIDENCE_ACQUISITION_ANCESTOR")
                        final, market_parent = acquisition_parents(_history(record))
                        _require(final["evaluated_at_utc"] <= receipt["available_at_utc"],
                                 "EVIDENCE_ACQUISITION_ANCESTOR")
                        if final["market_id"] is not None:
                            _require(market_parent is not None and admitted(market_parent)
                                     and market_parent["position"] < receipt["position"]
                                     and market_parent["available_at_utc"] <= receipt["available_at_utc"],
                                     "EVIDENCE_DECISION_MARKET_ANCESTOR")

                def history_origin(record_id):
                    return bridge.execute(
                        """SELECT p.rowid AS position,p.* FROM dib_history_origin_v1 h
                           JOIN decision_intake_processed_source_v1 p USING(source_name,source_row_id)
                           WHERE h.record_id=?""", (record_id,),
                    ).fetchone()

                def verify_history_ancestry(ids, trigger_parent, trigger):
                    seen = {trigger_parent["position"]}
                    for record_id in dict.fromkeys(ids):
                        record = _at(history, TABLES["history"][0], "record_id", record_id)
                        origin = history_origin(record_id)
                        _require(record is not None and origin is not None
                                 and record_id in json.loads(origin["metadata_json"])["history_record_ids"]
                                 and record["position"] <= trigger.history_cut
                                 and record["persisted_at_utc"] <= trigger.evaluated_at_utc
                                 and (record["chain"], record["network"], record["token_address"])
                                 == (trigger.chain, trigger.network, trigger.token_address),
                                 "EVIDENCE_DECISION_HISTORY_ANCESTOR")
                        if origin["position"] not in seen:
                            verify_source_ancestry(origin, trigger_parent, trigger)
                            seen.add(origin["position"])

                def trigger_source(trigger):
                    source = bridge.execute(
                        """SELECT p.rowid AS position,p.* FROM decision_intake_source_trigger_v1 s
                           JOIN decision_intake_processed_source_v1 p USING(source_name,source_row_id)
                           WHERE s.trigger_id=?""", (trigger.trigger_id,),
                    ).fetchmany(2)
                    _require(len(source) == 1 and source[0]["source_digest"] == trigger.source_digest
                             and source[0]["available_at_utc"] == trigger.evaluated_at_utc, "EVIDENCE_TRIGGER_PARENT")
                    return source[0]

                def source_candidate(source, key):
                    if source == "FUSED_SNAPSHOTS":
                        parent = _at(market, TABLES["market"][0], "snapshot_id", key)
                        _require(parent is not None, "EVIDENCE_SOURCE_PARENT")
                        candidate = DurableDecisionIntakeBridgeV1.fused_candidate_for_scope(
                            chain, "mainnet", key, parent["snapshot_json"], parent["quality_json"],
                        )
                    else:
                        _require(source == "SOURCE_HISTORY", "EVIDENCE_SOURCE_KIND")
                        parent = _at(acquired, TABLES["acquired"][0], "record_id", key)
                        _require(parent is not None, "EVIDENCE_SOURCE_PARENT")
                        candidate = DurableDecisionIntakeBridgeV1._history_candidate(parent)
                    return candidate, parent["position"]

                def processed_row(row):
                    source, key = row["source_name"], row["source_row_id"]
                    candidate, position = source_candidate(source, key)
                    available = row["available_at_utc"]
                    _require(candidate.chain == chain and row["source_digest"] == candidate.source_digest
                             and available >= canonical_utc(candidate.ready_at)
                             and row["source_event_at_utc"] == canonical_utc(candidate.event_at_utc),
                             "EVIDENCE_SOURCE_RECEIPT")
                    parent_times = []
                    if source == "SOURCE_HISTORY":
                        final, market_parent = acquisition_parents(candidate.history[0].record)
                        parent_times.append(final["evaluated_at_utc"])
                        if market_parent is not None:
                            parent_times.append(market_parent["available_at_utc"])
                        _require(max(parent_times) <= available, "EVIDENCE_ACQUISITION_ANCESTOR")
                    if candidate.producer_available_at is not None:
                        receipt = bridge.execute(
                            """SELECT source_rowid,source_highwater,read_at_utc FROM decision_intake_source_read_v1
                               WHERE source_name=? AND source_row_id=?""", (source, key),
                        ).fetchone()
                        source_db = market if source == "FUSED_SNAPSHOTS" else acquired
                        source_table = TABLES["market" if source == "FUSED_SNAPSHOTS" else "acquired"][0]
                        source_top = source_db.execute(f"SELECT MAX(rowid) FROM {source_table}").fetchone()[0]
                        _require(receipt is not None and receipt["source_rowid"] == position
                                 and position <= receipt["source_highwater"] <= source_top
                                 and max((receipt["read_at_utc"], *parent_times)) == available,
                                 "EVIDENCE_SOURCE_READ_CUT")
                    _require(history is not None, "EVIDENCE_DEPENDENCY_STORE")
                    try:
                        metadata = json.loads(row["metadata_json"])
                        captured = candidate if admitted(row) else replace(candidate, history=())
                        _captured_history(history, captured, available, metadata.pop("history_record_ids"))
                    except ValueError as error:
                        raise EvidenceIntegrityErrorV1(str(error)) from error
                    _require(metadata == candidate.metadata, "EVIDENCE_SOURCE_METADATA")
                    return True

                def history_row(row):
                    record = _history(row)
                    origin = history_origin(record.record_id)
                    if origin is None:
                        _require(close_cuts is None, "EVIDENCE_HISTORY_ORIGIN")
                        return False
                    _require(record.record_id in json.loads(origin["metadata_json"])["history_record_ids"],
                             "EVIDENCE_HISTORY_ORIGIN")
                    return True

                def interrupted_capture():
                    if bridge is None:
                        return None, None
                    reservation = _at(bridge, "dib_history_capture_v1", "singleton", 1)
                    if reservation is None:
                        return None, None
                    capture = json.loads(reservation["payload_json"])
                    source, key = capture["source_name"], capture["source_row_id"]
                    candidate, position = source_candidate(source, key)
                    available = capture["available_at_utc"]
                    frontier = _at(bridge, "decision_intake_publication_frontier_v1", "singleton", 1)
                    _require(candidate.chain == chain and candidate.network == "mainnet"
                             and candidate.source_digest == capture["source_digest"]
                             and capture["source_rowid"] in (None, position)
                             and frontier is not None and canonical_utc(candidate.ready_at) <= available
                             and canonical_utc(available) == available <= frontier["producer_closed_at_utc"]
                             and processed_source(source, key) is None, "EVIDENCE_HISTORY_CAPTURE_SOURCE")
                    return capture, candidate

                def history_admitted(row):
                    if history_origin(row["record_id"]) is not None:
                        return True
                    record = _history(row)
                    write = next((item for item in capture_candidate.history if item.component == record.component), None)
                    available = capture["available_at_utc"]
                    _require(write is not None, "EVIDENCE_HISTORY_CAPTURE_ROW")
                    persisted = (write.record.persisted_at_utc if write.record is not None
                                 and capture_candidate.producer_available_at is None else available)
                    _require(record.persisted_at_utc == persisted, "EVIDENCE_HISTORY_CAPTURE_ROW")
                    try:
                        _captured_history(history, replace(capture_candidate, history=(write,)), available,
                                          [record.record_id])
                    except ValueError as error:
                        raise EvidenceIntegrityErrorV1("EVIDENCE_HISTORY_CAPTURE_ROW") from error
                    return False

                def intake_row(row):
                    trigger = ShadowDecisionTriggerV1.from_dict(json.loads(row["trigger_json"]))
                    _require(trigger.trigger_id == row["trigger_id"] and trigger.chain == chain
                             and trigger.history_cut is not None, "EVIDENCE_TRIGGER_SCOPE")
                    parent = trigger_source(trigger)
                    verify_source_ancestry(parent, parent, trigger)
                    candidate, _ = source_candidate(parent["source_name"], parent["source_row_id"])
                    if candidate.fused_snapshot is not None:
                        _require(trigger.market_snapshot_id == candidate.row_id, "EVIDENCE_TRIGGER_MARKET_PARENT")
                    _require(trigger.trigger_kind in candidate.trigger_kinds and trigger == intake_trigger_v1(
                        source=candidate.source.value, row_id=candidate.row_id, identity=candidate.trigger_identity,
                        chain=chain, network=candidate.network, token=candidate.token_address,
                        kind=trigger.trigger_kind, available=parent["available_at_utc"],
                        source_digest=candidate.source_digest, history_cut=trigger.history_cut,
                        market_snapshot_id=trigger.market_snapshot_id,
                    ), "EVIDENCE_TRIGGER_ID")
                    _require(history_reader is not None and trigger.history_cut <= history_reader.input_cut(),
                             "EVIDENCE_TRIGGER_HISTORY_CUT")
                    try:
                        references = _verify_risk_cut(
                            bridge, history_reader, trigger, trigger.market_snapshot_id, versioned=True,
                        )
                    except ValueError as error:
                        raise EvidenceIntegrityErrorV1(str(error)) from error
                    verify_history_ancestry((item["record_id"] for item in references.values()), parent, trigger)
                    target = _at(runtime, "shadow_decision_trigger_v1", "trigger_id", trigger.trigger_id)
                    if target is None:
                        return False
                    _require(json.loads(target["trigger_json"]) == trigger.to_dict(), "EVIDENCE_RUNTIME_TRIGGER")
                    return _at(runtime, TABLES["runtime"][0], "trigger_id", trigger.trigger_id) is not None

                def runtime_row(row):
                    parent = _at(bridge, TABLES["intake"][0], "trigger_id", row["trigger_id"])
                    _require(parent is not None, "EVIDENCE_RUNTIME_PARENT")
                    trigger = ShadowDecisionTriggerV1.from_dict(json.loads(parent["trigger_json"]))
                    _require(row["policy_fingerprint"] == protocol["runtime_policy_fingerprint"]
                             and row["evaluation_id"] == shadow_decision_evaluation_id_v1(
                        trigger, policy_fingerprint=row["policy_fingerprint"],
                    ), "EVIDENCE_EVALUATION_ID")
                    state = row["state"]
                    _require(state in TERMINAL | WAITING, "EVIDENCE_RUNTIME_STATE")
                    if state in WAITING:
                        return False
                    if state == "LEDGER_COMMITTED":
                        child = _at(ledger, TABLES["ledger"][0], "ledger_entry_id", row["ledger_entry_id"])
                        _require(child is not None and child["evaluation_id"] == row["evaluation_id"],
                                 "EVIDENCE_RUNTIME_LEDGER_LINK")
                    else:
                        _require(_at(ledger, TABLES["ledger"][0], "evaluation_id", row["evaluation_id"]) is None,
                                 "EVIDENCE_DISPOSITION_LEDGER")
                    return True

                def ledger_row(row):
                    try:
                        entry = ShadowDecisionLedgerReaderV1._entry(row)
                    except ValueError as error:
                        raise EvidenceIntegrityErrorV1("EVIDENCE_LEDGER_BYTES") from error
                    prior_entry = None if entry.sequence == 1 else _at(
                        ledger, TABLES["ledger"][0], "sequence", entry.sequence - 1,
                    )
                    _require(entry.previous_entry_hash == (GENESIS_HASH_V1 if entry.sequence == 1 else
                             None if prior_entry is None else prior_entry["entry_hash"]), "EVIDENCE_LEDGER_SEQUENCE")
                    _require(entry.ledger_entry_id == row["ledger_entry_id"] and all(
                        getattr(entry.content, key) == row[key] for key in (
                            "evaluation_id", "chain", "network", "token_address", "evaluated_at_utc",
                        )
                    ), "EVIDENCE_LEDGER_SCOPE")
                    parent = _at(runtime, TABLES["runtime"][0], "evaluation_id", row["evaluation_id"])
                    _require(parent is not None, "EVIDENCE_LEDGER_PARENT")
                    if parent["state"] in WAITING:
                        return False
                    _require(parent["state"] == "LEDGER_COMMITTED" and parent["ledger_entry_id"] == entry.ledger_entry_id
                             and parent["expected_content_digest"] == canonical_digest(entry.content.to_dict()),
                             "EVIDENCE_LEDGER_LINK")
                    raw_trigger = _at(bridge, TABLES["intake"][0], "trigger_id", parent["trigger_id"])
                    _require(raw_trigger is not None, "EVIDENCE_LEDGER_TRIGGER")
                    trigger = ShadowDecisionTriggerV1.from_dict(json.loads(raw_trigger["trigger_json"]))
                    selected = materialize_signal_sources_v1(
                        identity=SignalEvaluationIdentityV1(trigger.chain, trigger.network, trigger.token_address),
                        evaluated_at_utc=trigger.evaluated_at_utc, **trigger.history_selection,
                        repositories=SignalMaterializationRepositoriesV1(history=history_reader),
                    )
                    _require(entry.content.evidence_manifest == decision_evidence_manifest_v1(trigger, selected),
                             "EVIDENCE_DECISION_MANIFEST")
                    source = trigger_source(trigger)
                    verify_source_ancestry(source, source, trigger)
                    verify_history_ancestry((outcome.source_record_id for outcome in selected.outcomes.values()
                                             if outcome.source_record_id is not None), source, trigger)
                    return True

                def outcome_row(row):
                    outcome = OutcomeObservationStoreV1._observation(row)
                    parent = _at(ledger, TABLES["ledger"][0], "ledger_entry_id", outcome.ledger_entry_id)
                    _require(parent is not None and (
                        outcome.evaluation_id, outcome.chain, outcome.network, outcome.token_address
                    ) == (parent["evaluation_id"], parent["chain"], parent["network"], parent["token_address"]),
                        "EVIDENCE_OUTCOME_PARENT")
                    content = ShadowDecisionLedgerReaderV1._entry(parent).content
                    _require((outcome.ledger_entry_hash, outcome.decision_digest, outcome.risk_digest) == (
                        parent["entry_hash"], content.decision_digest, content.risk_decision_digest,
                    ), "EVIDENCE_OUTCOME_LEDGER_DIGEST")
                    if outcome.supersedes_observation_id is not None:
                        older = _at(outcomes, TABLES["outcomes"][0], "observation_id", outcome.supersedes_observation_id)
                        _require(older is not None and older["position"] < row["position"]
                                 and (older["ledger_entry_id"], older["horizon_seconds"]) ==
                                 (outcome.ledger_entry_id, outcome.horizon_seconds),
                                 "EVIDENCE_OUTCOME_PREDECESSOR")
                    scope = {"chain": outcome.chain, "network": outcome.network, "token_address": outcome.token_address}
                    for point in (outcome.reference, outcome.target):
                        if point is None:
                            continue
                        if point.source_name == CANONICAL_FUSED_SOURCE_V1:
                            snapshot = _at(market, TABLES["market"][0], "snapshot_id", point.evidence_id)
                            _require(snapshot is not None, "EVIDENCE_OUTCOME_PRICE_PARENT")
                            if not admitted_source(chain, "FUSED_SNAPSHOTS", point.evidence_id):
                                market_row(snapshot)
                            expected = FusedMarketEvidenceReaderV1._point(snapshot, **scope)
                            _require(expected.available_at_utc is not None
                                     and expected.available_at_utc <= outcome.evaluation_boundary_utc,
                                     "EVIDENCE_OUTCOME_PRICE_CUT")
                        else:
                            _require(point.source_name == WATCH_SOURCE_V1 and watch is not None,
                                     "EVIDENCE_OUTCOME_PRICE_SOURCE")
                            expected = watch.first_at_or_after(
                                **scope, at_utc=point.observed_at_utc, tolerance_seconds=0,
                                available_through_utc=outcome.evaluation_boundary_utc,
                            )
                            if expected is not None:
                                # Compare with the stored V1 decimal representation. The source
                                # digest still binds the full-precision watch price and its clocks.
                                expected = OutcomeEvidencePointV1.from_dict(expected.to_dict())
                        _require(point == expected, "EVIDENCE_OUTCOME_PRICE_DIGEST")
                    return True

                # The only unreceipted history eligible for disposition at close
                # comes from the bridge's durable capture reservation.
                history_key = f"{chain}.history"
                capture, capture_candidate = interrupted_capture() if close_cuts is not None else (None, None)
                if (previous or {}).get("close_cuts") is not None:
                    _require(capture == prior[history_key]["cursor"].get("capture"), "EVIDENCE_HISTORY_CAPTURE_CHANGED")
                scan(history_key, "history", history, history_row,
                     admitted=history_admitted if capture is not None else None)
                if capture is not None:
                    streams[history_key]["cursor"]["capture"] = capture
                for role, db, validate in (
                    ("processed", bridge, processed_row),
                    ("intake", bridge, intake_row), ("runtime", runtime, runtime_row),
                    ("ledger", ledger, ledger_row), ("outcomes", outcomes, outcome_row),
                ):
                    scan(f"{chain}.{role}", role, db, validate)
                return sum(streams[f"{chain}.{role}"]["status"] != "MATCH"
                           for role in ("history", "processed", "intake", "runtime", "ledger", "outcomes"))

            summary[chain] = {"failures": run_chain(chain)}
    statuses = {stream["status"] for stream in streams.values()}
    return {
        "status": "MISMATCH" if "MISMATCH" in statuses else "PENDING" if "PENDING" in statuses else "MATCH",
        "failures": sum(max(1, stream["remaining"] or 0) for stream in streams.values() if stream["status"] != "MATCH"),
        "chains": summary, "streams": streams,
        **({"close_cuts": close_cuts} if close_cuts is not None else {}),
    }


def sealed_evidence_heads_v1(proof):
    _require(proof.get("status") == "MATCH" and bool(proof.get("streams"))
             and all(value.get("status") == "MATCH" and value["cut"] == value["cursor"]["position"]
                     for value in proof["streams"].values()), "EVIDENCE_PREFIX_UNCERTIFIED")
    heads = {
        "records": {key: {field: value["cursor"][field] for field in ("position", "digest")}
                    for key, value in proof["streams"].items()},
        "graph": proof["graph_heads"],
    }
    if "close_cuts" in proof:
        heads["close_cuts"] = proof["close_cuts"]
        heads["producer_disposition"] = {}
        for role, stream in proof["streams"].items():
            cursor = stream["cursor"]
            if role not in {"market", "acquired"} and "capture" not in cursor:
                continue
            rows = cursor["not_admitted"]
            heads["records"][role]["position"] = cursor["admitted_through"]
            heads["producer_disposition"][role] = {
                "code": "NOT_ADMITTED_AT_CUT", "admitted_through": cursor["admitted_through"],
                "count": len(rows), "rows": rows,
                **({"capture": cursor["capture"]} if "capture" in cursor else {}),
            }
    return heads


def checkpoint_graph_v1(paths, chains, clock, *, source_cuts, minimum_free_disk_bytes, check_budget=None,
                        should_yield=None, anchors=None, market_excluded=()):
    if any(cut is None for cut in source_cuts.values()):
        return {"status": "ERROR", "failure": {"id": None, "code": "EVIDENCE_GRAPH_SOURCE_UNAVAILABLE"}}, {}
    try:
        report = compare_campaign_v1(
            paths.feature_root / "feature-evidence.sqlite3", paths.market_db,
            {chain: paths.intake_root(chain) / "bridge-state.sqlite3" for chain in chains}, clock,
            strict=True, minimum_free_disk_bytes=minimum_free_disk_bytes, check_budget=check_budget, anchors=anchors,
            should_yield=should_yield, source_cuts=source_cuts, market_excluded=market_excluded,
        )
    except TimeoutError:
        raise
    except EvidenceIntegrityErrorV1 as error:
        return {"status": "MISMATCH", "failure": {"id": getattr(error, "record_id", None), "code": str(error)}}, {}
    except (OSError, ValueError, sqlite3.Error) as error:
        return {"status": "ERROR", "failure": {"id": None, "code": str(error)}}, {}
    bridges = report["bridge"]
    if set(bridges) != set(chains) or any(bridges[chain]["status"] != "MATCH" for chain in chains):
        statuses = {row["status"] for row in bridges.values()}
        report["status"] = (
            "MISMATCH" if "FAILED" in statuses else
            "PENDING" if set(bridges) == set(chains) and statuses <= {"MATCH", "PENDING"} else "ERROR"
        )
        return report, {}
    report["status"] = "MATCH"
    heads = {
        f"{stream.store}:{stream.stream}": report["producers"][stream.store]
        for stream in (MARKET_STREAM, FEATURE_STREAM)
    }
    for chain in chains:
        heads[f"bridge:{chain}-mainnet"] = bridges[chain]["proofs"]["intake"]["head"]
    return report, heads


def graph_owner_paths_v1(paths, chains):
    return {
        MARKET_STREAM: paths.market_db,
        FEATURE_STREAM: paths.feature_root / "feature-evidence.sqlite3",
        **{EvidenceStreamV1("bridge", f"{chain}-mainnet"): paths.intake_root(chain) / "bridge-state.sqlite3"
           for chain in chains},
    }


def graph_artifacts_v1(paths, chains):
    return tuple(evidence_journal_path_v1(path, strict=True) for path in graph_owner_paths_v1(paths, chains).values())


def verify_graph_heads_v1(paths, chains, streams, *, sealed_heads=None, check_budget=None):
    """Rebuild the graph offline, or check the sealed heads during close recovery."""
    with ExitStack() as stack:
        journals = {
            stream: stack.enter_context(open_comparison_journal_v1(path, stream, readonly=True, strict=True))
            for stream, path in graph_owner_paths_v1(paths, chains).items()
        }
        heads = {}
        audited_sources = {}
        producers = (MARKET_STREAM, FEATURE_STREAM)
        for stream in (*producers, *(stream for stream in journals if stream not in producers)):
            journal = journals[stream]
            if check_budget is not None:
                check_budget()
            head = journal.head()
            key = f"{stream.store}:{stream.stream}"
            if sealed_heads is None:
                # All journals share the same pinned read transactions for the
                # duration of this audit. Verify producer semantics once, then
                # independently check every bridge receipt against those rows.
                report = full_audit_v1(journal, head, journals, audited_sources=audited_sources)
                if report["status"] != "MATCH":
                    failure = report["failure"] or report["first_issue"]
                    raise EvidenceIntegrityErrorV1(
                        f"EVIDENCE_GRAPH_AUDIT_FAILED:{stream.store}:{failure['id']}:{failure['code']}",
                    )
                if stream in producers:
                    audited_sources[journal] = head.sequence
            else:
                _require(asdict(head) == sealed_heads.get(key), "CLOSE_SEALED_EVIDENCE_GRAPH_CHANGED")
                journal.anchor(head)
            heads[key] = asdict(head)
            if stream == MARKET_STREAM:
                _require(journal.state("legacy_rowid", 0) == streams["market"]["cut"], "EVIDENCE_MARKET_GRAPH_CUT")
            elif stream == FEATURE_STREAM:
                _require(journal.state("feature_binding_rowid", 0) == streams["feature"]["cut"],
                         "EVIDENCE_FEATURE_GRAPH_CUT")
            else:
                _require(all(journal.state(f"intake:{source.store}", {"sequence": 0, "digest": "0" * 64})
                             == heads[f"{source.store}:{source.stream}"] for source in producers),
                         "EVIDENCE_INTAKE_GRAPH_CUT")
        return heads
