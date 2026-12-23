from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import sqlite3

import pytest

from m3m3.campaign.calibration_dataset_builder_v1 import (
    CalibrationDatasetBuildConfigV1, CalibrationDatasetCrashInjectionV1,
    build_calibration_dataset_v1, validate_calibration_dataset_root_v1,
)
import m3m3.campaign.calibration_dataset_builder_v1 as dataset_builder_module
from m3m3.decision.calibration_dataset_contract_v1 import (
    CALIBRATION_DATASET_ROW_SCHEMA_V1, CalibrationDatasetBuildPolicyV1,
    CalibrationDatasetContradictionCodeV1, CalibrationDatasetContradictionV1,
    CalibrationDatasetRowV1,
)
from m3m3.decision.calibration_dataset_v1 import (
    OUTCOME_FEATURE_KEYS_V1, audit_calibration_dataset_v1,
    build_calibration_dataset_row_v1, calibration_dataset_quality_report_v1,
    resolve_non_superseded_outcome_v1, validate_decision_outcome_join_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import (
    CANONICAL_FUSED_SOURCE_V1, OutcomeEvidencePointV1,
    OutcomeObservationPolicyV1, OutcomeObservationStatusV1,
    OutcomeObservationV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    SHADOW_DECISION_LEDGER_SCHEMA_V1, ShadowDecisionLedgerContentV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.calibration_dataset_v1 import (
    CalibrationDatasetReaderV1, CalibrationDatasetStoreV1,
)
from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1


T0 = datetime(2026, 10, 15, 12, tzinfo=timezone.utc)
TOKEN_A = "So11111111111111111111111111111111111111112"
TOKEN_B = "TokenB1111111111111111111111111111111111111"
HEAD = "7" * 40


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha(label: str) -> str:
    return canonical_digest({"fixture": label})


def _content(index: int, *, token: str = TOKEN_A, offset: int = 0,
             coverage: float = 0.75) -> ShadowDecisionLedgerContentV1:
    evaluated = _utc(T0 + timedelta(seconds=offset))
    evaluation = f"evaluation-{index}-{token}"
    decision_digest = _sha(f"decision-{index}-{token}")
    risk_digest = _sha(f"risk-{index}-{token}")
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation,
        "identity": {"chain": "solana", "network": "mainnet", "token_address": token},
        "decision_digest": decision_digest,
        "risk_decision_digest": risk_digest,
    })
    return ShadowDecisionLedgerContentV1(
        entry_id, "solana", "mainnet", token, evaluation, evaluated,
        _sha(f"materialization-{index}"), _sha(f"fusion-input-{index}"),
        _sha(f"fusion-result-{index}"), decision_digest, _sha(f"risk-input-{index}"),
        _sha("risk-policy"), risk_digest, "WATCH", "DEFER", None, 0.4,
        0.5, coverage, ("EXECUTION_DISABLED",), (), ("SOURCE_DECISION_WATCH",),
        ("LOW_COVERAGE",), (), ("market", "security"),
        ("developer", "holder", "lineage", "migration", "wallet"),
        "materializer/v1", "fusion/v1", "decision/v1", "risk/v1",
        {"source:activity:trades": "trade/v1"},
        {"adapter:activity": "adapter/v1"}, (),
    )


def _point(entry, *, at: datetime, suffix: str, price: str,
           market_cap: str = "1000", liquidity: str = "100"):
    return OutcomeEvidencePointV1(
        f"evidence-{suffix}", CANONICAL_FUSED_SOURCE_V1,
        "canonical-fused/v1", _sha(f"evidence-{suffix}"),
        entry.content.chain, entry.content.network, entry.content.token_address,
        _utc(at), Decimal(price), Decimal(market_cap), Decimal(liquidity),
    )


def _outcome(
    entry, *, horizon: int = 300,
    status: OutcomeObservationStatusV1 = OutcomeObservationStatusV1.MISSING_INPUT,
    supersedes: str | None = None, price_ratio: str = "0.2",
) -> OutcomeObservationV1:
    evaluated = datetime.fromisoformat(
        entry.content.evaluated_at_utc.replace("Z", "+00:00")
    )
    target_at = evaluated + timedelta(seconds=horizon)
    if status is OutcomeObservationStatusV1.MISSING_INPUT:
        reference = target = None
        ratios = (None, None, None, None, None)
        reasons = ("REFERENCE_EVIDENCE_MISSING", "TARGET_EVIDENCE_MISSING")
        points = 0
    else:
        reference = _point(
            entry, at=evaluated, suffix=f"r-{entry.ledger_entry_id}-{horizon}",
            price="10",
        )
        target = _point(
            entry, at=target_at, suffix=f"t-{entry.ledger_entry_id}-{horizon}",
            price="12", market_cap="1200", liquidity="110",
        )
        ratios = (price_ratio, "0.2", "0.1", "0.3", "-0.05")
        reasons = ()
        points = 3
    policy = OutcomeObservationPolicyV1()
    return OutcomeObservationV1(
        "", entry.ledger_entry_id, entry.content.evaluation_id,
        entry.content.chain, entry.content.network, entry.content.token_address,
        entry.content.analytical_decision, entry.content.risk_decision,
        entry.content.decision_digest, entry.content.risk_decision_digest,
        entry.entry_hash, entry.content.evaluated_at_utc, horizon, _utc(target_at),
        _utc(target_at + timedelta(seconds=120)),
        _utc(target_at + timedelta(seconds=120)), status, reasons,
        reference, target, *ratios, points, policy.policy_version,
        policy.policy_digest, policy.source_priority, supersedes,
    )


def _policy_metadata() -> dict:
    return {
        "policy_versions": {
            "materialization": "materializer/v1", "fusion": "fusion/v1",
            "decision": "decision/v1", "risk": "risk/v1",
        },
        "policy_digests": {
            "fusion": _sha("fusion-policy"), "decision": _sha("decision-policy"),
            "risk": _sha("risk-policy"), "combined_fingerprint": _sha("combined"),
        },
    }


def _source_tree(tmp_path, *, entries=2, horizons=(300, 600),
                 status=OutcomeObservationStatusV1.MISSING_INPUT):
    decision_root = tmp_path / "decision"
    outcome_root = tmp_path / "outcomes"
    ledger_path = decision_root / "ledger" / "shadow-decisions.sqlite3"
    outcome_path = outcome_root / "state" / "outcomes.sqlite3"
    policy_path = decision_root / "process" / "start.json"
    policy_path.parent.mkdir(parents=True)
    policy_path.write_text(json.dumps(_policy_metadata()), encoding="utf-8")
    ledger_entries = []
    with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
        for index in range(entries):
            ledger_entries.append(ledger.append(
                _content(index + 1, token=TOKEN_A if index % 2 == 0 else TOKEN_B,
                         offset=index),
                created_at_utc=_utc(T0 + timedelta(seconds=index)),
            ))
    with OutcomeObservationStoreV1(outcome_path) as store:
        policy = OutcomeObservationPolicyV1()
        for entry in ledger_entries:
            evaluated = datetime.fromisoformat(
                entry.content.evaluated_at_utc.replace("Z", "+00:00")
            )
            for horizon in horizons:
                task = store.schedule(
                    ledger_entry_id=entry.ledger_entry_id,
                    evaluation_id=entry.content.evaluation_id,
                    chain=entry.content.chain, network=entry.content.network,
                    token_address=entry.content.token_address,
                    horizon_seconds=horizon,
                    target_at_utc=_utc(evaluated + timedelta(seconds=horizon)),
                    policy=policy,
                    now_utc=_utc(evaluated + timedelta(seconds=horizon + 120)),
                )
                store.record(task.task_id, _outcome(entry, horizon=horizon, status=status))
    return decision_root, outcome_root, ledger_entries


def _config(decision_root, outcome_root, output_root, *, policy=None):
    return CalibrationDatasetBuildConfigV1(
        decision_root, outcome_root, output_root, HEAD,
        "2026-10-15T13:00:00Z", policy or CalibrationDatasetBuildPolicyV1(),
    )


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_policy_is_versioned_explicit_and_has_six_supported_horizons():
    policy = CalibrationDatasetBuildPolicyV1()
    assert policy.included_horizons == (300, 600, 1800, 3600, 21600, 86400)
    assert policy.include_missing_outcomes
    assert policy.minimum_coverage_ratio is None
    assert len(policy.policy_digest) == 64
    with pytest.raises(ValueError, match="sorted"):
        CalibrationDatasetBuildPolicyV1(included_horizons=(600, 300))
    with pytest.raises(ValueError, match="ordering"):
        CalibrationDatasetBuildPolicyV1(ordering=("ledger_entry_id",))


def test_row_separates_features_from_outcome_and_has_deterministic_identity(tmp_path):
    decision_root, outcome_root, entries = _source_tree(tmp_path, entries=1, horizons=(300,))
    with OutcomeObservationStoreV1(outcome_root / "state" / "outcomes.sqlite3") as store:
        outcome = store.list_by_ledger_entry(entries[0].ledger_entry_id)[0]
    row = build_calibration_dataset_row_v1(
        entries[0], outcome, build_policy=CalibrationDatasetBuildPolicyV1(),
        frozen_policy_metadata=_policy_metadata(),
    )
    assert row == CalibrationDatasetRowV1.from_dict(row.to_dict())
    assert row.dataset_row_id == row.calculated_dataset_row_id
    assert not (set(row.features_at_t) & OUTCOME_FEATURE_KEYS_V1)
    assert row.outcome_status == "MISSING_INPUT"
    assert row.outcome_after_t["price_return_ratio"] is None
    assert row.features_at_t["decision"]["stale_ratio"] is None


def test_source_coverage_is_only_durable_evidence(tmp_path):
    decision_root, outcome_root, entries = _source_tree(tmp_path, entries=1, horizons=(300,))
    with OutcomeObservationStoreV1(outcome_root / "state" / "outcomes.sqlite3") as store:
        outcome = store.list_by_ledger_entry(entries[0].ledger_entry_id)[0]
    row = build_calibration_dataset_row_v1(
        entries[0], outcome, build_policy=CalibrationDatasetBuildPolicyV1(),
        frozen_policy_metadata=_policy_metadata(),
    )
    coverage = row.features_at_t["source_coverage"]
    assert coverage["activity"] == "AVAILABLE"
    assert coverage["market"] == "MISSING"
    assert coverage["security"] == "MISSING"
    assert set(coverage) == {
        "wallet", "holder", "developer", "lineage", "migration", "market",
        "liquidity", "activity", "security",
    }


@pytest.mark.parametrize("field", [
    "evaluation_id", "token_address", "chain", "network",
])
def test_join_identity_mismatch_fails_closed(tmp_path, field):
    _, outcome_root, entries = _source_tree(tmp_path, entries=1, horizons=(300,))
    with OutcomeObservationStoreV1(outcome_root / "state" / "outcomes.sqlite3") as store:
        outcome = store.list_by_ledger_entry(entries[0].ledger_entry_id)[0]
    changed = replace(outcome, **{field: "different"}, observation_hash="")
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        validate_decision_outcome_join_v1(entries[0], changed)
    assert failure.value.code is CalibrationDatasetContradictionCodeV1.JOIN_IDENTITY_MISMATCH


@pytest.mark.parametrize("field", ["decision_digest", "risk_digest", "ledger_entry_hash"])
def test_join_digest_mismatch_fails_closed(tmp_path, field):
    _, outcome_root, entries = _source_tree(tmp_path, entries=1, horizons=(300,))
    with OutcomeObservationStoreV1(outcome_root / "state" / "outcomes.sqlite3") as store:
        outcome = store.list_by_ledger_entry(entries[0].ledger_entry_id)[0]
    changed = replace(
        outcome, **{field: _sha(f"different-{field}")}, observation_hash="",
    )
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        validate_decision_outcome_join_v1(entries[0], changed)
    assert failure.value.code is CalibrationDatasetContradictionCodeV1.JOIN_DIGEST_MISMATCH


def test_temporal_horizon_and_evidence_leakage_fail_closed(tmp_path):
    _, outcome_root, entries = _source_tree(
        tmp_path, entries=1, horizons=(300,), status=OutcomeObservationStatusV1.COMPLETE,
    )
    with OutcomeObservationStoreV1(outcome_root / "state" / "outcomes.sqlite3") as store:
        outcome = store.list_by_ledger_entry(entries[0].ledger_entry_id)[0]
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        validate_decision_outcome_join_v1(
            entries[0], replace(
                outcome, target_at_utc=_utc(T0 + timedelta(seconds=301)),
                observation_hash="",
            ),
        )
    assert failure.value.code is (
        CalibrationDatasetContradictionCodeV1.TEMPORAL_SEMANTICS_INVALID
    )
    future_reference = replace(
        outcome.reference, observed_at_utc=_utc(T0 + timedelta(seconds=301)),
    )
    with pytest.raises(CalibrationDatasetContradictionV1):
        validate_decision_outcome_join_v1(
            entries[0], replace(outcome, reference=future_reference, observation_hash=""),
        )


def test_supersedes_chain_selects_tip_not_latest_timestamp(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=1, horizons=())
    missing = _outcome(entries[0], status=OutcomeObservationStatusV1.MISSING_INPUT)
    complete = _outcome(
        entries[0], status=OutcomeObservationStatusV1.COMPLETE,
        supersedes=missing.observation_id,
    )
    # Reversing physical order and recorded chronology must not change the explicit tip.
    assert resolve_non_superseded_outcome_v1((complete, missing)) == complete
    base_unrelated = _outcome(entries[0], status=OutcomeObservationStatusV1.PARTIAL)
    unrelated_target = replace(
        base_unrelated.target, evidence_id="evidence-unrelated",
        source_digest=_sha("evidence-unrelated"),
    )
    unrelated = replace(
        base_unrelated, observation_id="", observation_hash="",
        target=unrelated_target,
    )
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        resolve_non_superseded_outcome_v1((missing, unrelated))
    assert failure.value.code is (
        CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_AMBIGUOUS
    )


def test_missing_and_partial_rows_preserve_null_and_continuous_facts(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=1, horizons=())
    policy = CalibrationDatasetBuildPolicyV1()
    missing = build_calibration_dataset_row_v1(
        entries[0], _outcome(entries[0]), build_policy=policy,
        frozen_policy_metadata=_policy_metadata(),
    )
    partial = build_calibration_dataset_row_v1(
        entries[0], _outcome(entries[0], status=OutcomeObservationStatusV1.PARTIAL),
        build_policy=policy, frozen_policy_metadata=_policy_metadata(),
    )
    assert missing.outcome_after_t["observed_price"] is None
    assert partial.outcome_after_t["price_return_ratio"] == "0.2"
    serialized = missing.to_json() + partial.to_json()
    for forbidden in ("SUCCESS", "FAILURE", "WIN", "LOSS", "RUG", "GOOD_CALL", "BAD_CALL"):
        assert forbidden not in serialized


def test_store_idempotency_queries_and_append_only(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=1, horizons=())
    policy = CalibrationDatasetBuildPolicyV1()
    outcome = _outcome(entries[0])
    row = build_calibration_dataset_row_v1(
        entries[0], outcome, build_policy=policy,
        frozen_policy_metadata=_policy_metadata(),
    )
    path = tmp_path / "dataset.sqlite3"
    with CalibrationDatasetStoreV1(
        path, build_id=_sha("build"), policy=policy,
        ledger_source_digest=_sha("ledger"), policy_metadata_digest=_sha("policies"),
        outcome_source_digest=_sha("outcome"),
    ) as store:
        assert store.append(row) == row
        assert store.append(row) == row
        assert store.row_count == 1
        assert store.list_by_token(
            chain="solana", network="mainnet", token_address=TOKEN_A,
        ) == (row,)
        assert store.list_by_decision("WATCH") == (row,)
        assert store.list_by_risk_decision("DEFER") == (row,)
        assert store.list_by_horizon(300) == (row,)
        assert store.list_missing_outcomes() == (row,)
        assert store.list_complete_outcomes() == ()
        assert store.list_by_evaluation_time_range(
            start_utc=_utc(T0), end_utc=_utc(T0),
        ) == (row,)
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            store._connection.execute("DELETE FROM calibration_dataset_row_v1")


def test_same_row_id_changed_payload_is_contradiction(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=1, horizons=())
    policy = CalibrationDatasetBuildPolicyV1()
    row = build_calibration_dataset_row_v1(
        entries[0], _outcome(entries[0]), build_policy=policy,
        frozen_policy_metadata=_policy_metadata(),
    )
    changed_features = json.loads(json.dumps(dict(row.features_at_t)))
    changed_features["decision"]["decision_confidence"] = 0.9
    changed = replace(row, features_at_t=changed_features, row_hash="")
    with CalibrationDatasetStoreV1(
        tmp_path / "dataset.sqlite3", build_id=_sha("build"), policy=policy,
        ledger_source_digest=_sha("ledger"), policy_metadata_digest=_sha("policies"),
        outcome_source_digest=_sha("outcome"),
    ) as store:
        store.append(row)
        with pytest.raises(CalibrationDatasetContradictionV1):
            store.append(changed)


def test_builder_manifest_quality_audit_and_source_immutability(tmp_path):
    decision_root, outcome_root, _ = _source_tree(tmp_path, entries=2)
    ledger = decision_root / "ledger" / "shadow-decisions.sqlite3"
    outcomes = outcome_root / "state" / "outcomes.sqlite3"
    before = (_hash(ledger), _hash(outcomes))
    output = tmp_path / "dataset"
    result = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, output), allow_test_root=True,
    )
    assert result["status"] == "COMPLETE"
    assert result["stored_rows"] == 4
    assert result["audit_status"] == "VALID"
    assert before == (_hash(ledger), _hash(outcomes))
    assert {path.name for path in output.iterdir()} >= {
        "dataset.sqlite3", "dataset.jsonl", "manifest.json",
        "quality-report.json", "audit-report.json",
    }
    manifest = json.loads((output / "manifest.json").read_text())
    quality = json.loads((output / "quality-report.json").read_text())
    audit = json.loads((output / "audit-report.json").read_text())
    assert manifest["row_count"] == 4
    assert manifest["counts_by_outcome_status"] == {"MISSING_INPUT": 4}
    assert quality["outcome_availability_ratio"] == 0
    assert quality["continuous_price_return_distribution"]["p50"] is None
    assert audit["status"] == "VALID"
    assert not manifest["execution_enabled"] and manifest["shadow_only"]


def test_rebuild_and_physical_source_order_are_deterministic(tmp_path):
    decision_root, outcome_root, _ = _source_tree(tmp_path, entries=3)
    outputs = (tmp_path / "one", tmp_path / "two")
    results = [
        build_calibration_dataset_v1(
            _config(decision_root, outcome_root, output), allow_test_root=True,
        )
        for output in outputs
    ]
    assert results[0]["dataset_digest"] == results[1]["dataset_digest"]
    assert (outputs[0] / "dataset.jsonl").read_bytes() == (
        outputs[1] / "dataset.jsonl"
    ).read_bytes()
    with CalibrationDatasetReaderV1(outputs[0] / "dataset.sqlite3") as first, \
            CalibrationDatasetReaderV1(outputs[1] / "dataset.sqlite3") as second:
        assert [row.dataset_row_id for row in first.rows()] == [
            row.dataset_row_id for row in second.rows()
        ]


def test_future_source_insert_does_not_mutate_historical_rows(tmp_path):
    decision_root, outcome_root, original_entries = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    before_root = tmp_path / "before-future"
    build_calibration_dataset_v1(
        _config(decision_root, outcome_root, before_root), allow_test_root=True,
    )
    ledger_path = decision_root / "ledger" / "shadow-decisions.sqlite3"
    with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
        future = ledger.append(
            _content(99, token=TOKEN_B, offset=86_400),
            created_at_utc=_utc(T0 + timedelta(seconds=86_400)),
        )
    policy = OutcomeObservationPolicyV1()
    with OutcomeObservationStoreV1(
        outcome_root / "state" / "outcomes.sqlite3"
    ) as outcomes:
        evaluated = datetime.fromisoformat(
            future.content.evaluated_at_utc.replace("Z", "+00:00")
        )
        task = outcomes.schedule(
            ledger_entry_id=future.ledger_entry_id,
            evaluation_id=future.content.evaluation_id,
            chain=future.content.chain, network=future.content.network,
            token_address=future.content.token_address, horizon_seconds=300,
            target_at_utc=_utc(evaluated + timedelta(seconds=300)), policy=policy,
            now_utc=_utc(evaluated + timedelta(seconds=420)),
        )
        outcomes.record(task.task_id, _outcome(future, horizon=300))
    after_root = tmp_path / "after-future"
    build_calibration_dataset_v1(
        _config(decision_root, outcome_root, after_root), allow_test_root=True,
    )
    with CalibrationDatasetReaderV1(before_root / "dataset.sqlite3") as before, \
            CalibrationDatasetReaderV1(after_root / "dataset.sqlite3") as after:
        historical_before = before.list_by_token(
            chain="solana", network="mainnet",
            token_address=original_entries[0].content.token_address,
        )
        historical_after = after.list_by_token(
            chain="solana", network="mainnet",
            token_address=original_entries[0].content.token_address,
        )
        assert [row.to_json() for row in historical_after] == [
            row.to_json() for row in historical_before
        ]


def test_live_growth_build_freezes_logical_cutoffs_while_36_rows_append(
    tmp_path, monkeypatch,
):
    decision_root, outcome_root, _ = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    control_root = tmp_path / "control"
    control = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, control_root), allow_test_root=True,
    )
    original_export = dataset_builder_module._export_jsonl
    appended = []

    def append_during_export(path, rows, *, failpoint=None):
        if not appended:
            ledger_path = decision_root / "ledger" / "shadow-decisions.sqlite3"
            with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
                for index in range(36):
                    appended.append(ledger.append(
                        _content(100 + index, token=TOKEN_B, offset=100 + index),
                        created_at_utc=_utc(T0 + timedelta(seconds=100 + index)),
                    ))
            policy = OutcomeObservationPolicyV1()
            with OutcomeObservationStoreV1(
                outcome_root / "state" / "outcomes.sqlite3"
            ) as outcomes:
                for entry in appended:
                    evaluated = datetime.fromisoformat(
                        entry.content.evaluated_at_utc.replace("Z", "+00:00")
                    )
                    task = outcomes.schedule(
                        ledger_entry_id=entry.ledger_entry_id,
                        evaluation_id=entry.content.evaluation_id,
                        chain=entry.content.chain, network=entry.content.network,
                        token_address=entry.content.token_address,
                        horizon_seconds=300,
                        target_at_utc=_utc(evaluated + timedelta(seconds=300)),
                        policy=policy,
                        now_utc=_utc(evaluated + timedelta(seconds=420)),
                    )
                    outcomes.record(task.task_id, _outcome(entry, horizon=300))
        return original_export(path, rows, failpoint=failpoint)

    monkeypatch.setattr(
        dataset_builder_module, "_export_jsonl", append_during_export,
    )
    live_config = replace(
        _config(decision_root, outcome_root, tmp_path / "live"),
        allow_source_growth=True,
    )
    result = build_calibration_dataset_v1(live_config, allow_test_root=True)
    snapshot = result["logical_source_snapshot"]
    assert result["status"] == "COMPLETE"
    assert result["stored_rows"] == 1
    assert snapshot["decision"]["cutoff_sequence"] == 1
    assert snapshot["outcome"]["cutoff_sequence"] == 1
    assert result["dataset_digest"] == control["dataset_digest"]
    assert (tmp_path / "live" / "dataset.jsonl").read_bytes() == (
        control_root / "dataset.jsonl"
    ).read_bytes()

    monkeypatch.setattr(dataset_builder_module, "_export_jsonl", original_export)
    later = build_calibration_dataset_v1(
        replace(live_config, output_root=tmp_path / "later"),
        allow_test_root=True,
    )
    assert later["stored_rows"] == 37
    assert later["logical_source_snapshot"]["decision"]["cutoff_sequence"] == 37


def test_live_growth_still_rejects_historical_prefix_mutation(tmp_path, monkeypatch):
    decision_root, outcome_root, _ = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    original_export = dataset_builder_module._export_jsonl

    def mutate_during_export(path, rows, *, failpoint=None):
        ledger_path = decision_root / "ledger" / "shadow-decisions.sqlite3"
        connection = sqlite3.connect(ledger_path)
        try:
            connection.execute("DROP TRIGGER sdl_no_update")
            connection.execute(
                "UPDATE shadow_decision_ledger_v1 SET evaluated_at_utc=? WHERE sequence=1",
                (_utc(T0 + timedelta(seconds=1)),),
            )
            connection.commit()
        finally:
            connection.close()
        return original_export(path, rows, failpoint=failpoint)

    monkeypatch.setattr(
        dataset_builder_module, "_export_jsonl", mutate_during_export,
    )
    with pytest.raises(CalibrationDatasetContradictionV1):
        build_calibration_dataset_v1(
            replace(
                _config(decision_root, outcome_root, tmp_path / "mutated"),
                allow_source_growth=True,
            ),
            allow_test_root=True,
        )


@pytest.mark.parametrize("operational_change", [
    {"updated_at_utc": "2026-10-20T11:39:09Z"},
    {"drain_started_at_utc": "2026-10-20T11:39:09Z"},
    {"drain_deadline_utc": "2026-10-20T11:44:09Z"},
    {"session_id": "restart-2", "pid": 18268},
])
def test_lifecycle_changes_during_build_do_not_mutate_policy_source(
    tmp_path, monkeypatch, operational_change,
):
    decision_root, outcome_root, _ = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    lifecycle = decision_root / "process" / "lifecycle.json"
    lifecycle.write_text(json.dumps({
        "schema_version": "m3m3-shadow-decision-runtime-lifecycle/v1",
        "run_id": "build-000280", "lifecycle_state": "RUNNING",
    }), encoding="utf-8")
    policy_before = (decision_root / "process" / "start.json").read_bytes()
    original_export = dataset_builder_module._export_jsonl

    def enter_drain_during_export(path, rows, *, failpoint=None):
        value = json.loads(lifecycle.read_text(encoding="utf-8"))
        value.update(operational_change)
        value["lifecycle_state"] = "DRAINING"
        lifecycle.write_text(json.dumps(value), encoding="utf-8")
        return original_export(path, rows, failpoint=failpoint)

    monkeypatch.setattr(
        dataset_builder_module, "_export_jsonl", enter_drain_during_export,
    )
    result = build_calibration_dataset_v1(
        replace(
            _config(decision_root, outcome_root, tmp_path / "build-000280"),
            allow_source_growth=True,
        ),
        allow_test_root=True,
    )
    assert result["status"] == "COMPLETE"
    assert (decision_root / "process" / "start.json").read_bytes() == policy_before


@pytest.mark.parametrize("semantic_change", ["policy_digest", "schema_contract"])
def test_semantic_policy_metadata_change_during_build_fails_closed(
    tmp_path, monkeypatch, semantic_change,
):
    decision_root, outcome_root, _ = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    policy_path = decision_root / "process" / "start.json"
    original_export = dataset_builder_module._export_jsonl

    def mutate_semantics(path, rows, *, failpoint=None):
        value = json.loads(policy_path.read_text(encoding="utf-8"))
        if semantic_change == "policy_digest":
            value["policy_digests"]["risk"] = _sha("changed-risk-policy")
        else:
            value["policy_versions"]["materialization"] = "materializer/v2"
        policy_path.write_text(json.dumps(value), encoding="utf-8")
        return original_export(path, rows, failpoint=failpoint)

    monkeypatch.setattr(dataset_builder_module, "_export_jsonl", mutate_semantics)
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        build_calibration_dataset_v1(
            replace(
                _config(decision_root, outcome_root, tmp_path / semantic_change),
                allow_source_growth=True,
            ),
            allow_test_root=True,
        )
    assert failure.value.code is (
        CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD
    )


@pytest.mark.parametrize(("field", "changed"), [
    ("chain_scopes", ("ethereum",)),
    ("included_horizons", (300,)),
])
def test_feature_or_label_build_policy_change_during_build_fails_closed(
    tmp_path, monkeypatch, field, changed,
):
    decision_root, outcome_root, _ = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    policy = CalibrationDatasetBuildPolicyV1()
    original_export = dataset_builder_module._export_jsonl

    def mutate_build_policy(path, rows, *, failpoint=None):
        object.__setattr__(policy, field, changed)
        return original_export(path, rows, failpoint=failpoint)

    monkeypatch.setattr(dataset_builder_module, "_export_jsonl", mutate_build_policy)
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        build_calibration_dataset_v1(
            _config(
                decision_root, outcome_root, tmp_path / field, policy=policy,
            ),
            allow_test_root=True,
        )
    assert failure.value.code is (
        CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD
    )


def test_strict_build_still_rejects_append_only_growth(tmp_path, monkeypatch):
    decision_root, outcome_root, _ = _source_tree(
        tmp_path, entries=1, horizons=(300,),
    )
    original_export = dataset_builder_module._export_jsonl

    def append_during_export(path, rows, *, failpoint=None):
        with ShadowDecisionLedgerStoreV1(
            decision_root / "ledger" / "shadow-decisions.sqlite3"
        ) as ledger:
            ledger.append(
                _content(99, token=TOKEN_B, offset=99),
                created_at_utc=_utc(T0 + timedelta(seconds=99)),
            )
        return original_export(path, rows, failpoint=failpoint)

    monkeypatch.setattr(
        dataset_builder_module, "_export_jsonl", append_during_export,
    )
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        build_calibration_dataset_v1(
            _config(decision_root, outcome_root, tmp_path / "strict"),
            allow_test_root=True,
        )
    assert failure.value.code is (
        CalibrationDatasetContradictionCodeV1.SOURCE_CHANGED_DURING_BUILD
    )


def test_partial_restart_converges_to_clean_build(tmp_path):
    decision_root, outcome_root, _ = _source_tree(tmp_path, entries=3)
    restarted = tmp_path / "restarted"
    partial = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, restarted), allow_test_root=True,
        max_rows=2,
    )
    assert partial["status"] == "PARTIAL" and partial["stored_rows"] == 2
    resumed = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, restarted), allow_test_root=True,
    )
    clean_root = tmp_path / "clean"
    clean = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, clean_root), allow_test_root=True,
    )
    assert resumed["dataset_digest"] == clean["dataset_digest"]
    assert (restarted / "dataset.jsonl").read_bytes() == (
        clean_root / "dataset.jsonl"
    ).read_bytes()


@pytest.mark.parametrize("failpoint", [
    "BEFORE_ROW_BUILD", "AFTER_JOIN", "AFTER_ROW_INSERT",
    "BEFORE_MANIFEST_UPDATE", "DURING_EXPORT",
])
def test_crash_checkpoints_restart_to_same_dataset(tmp_path, failpoint):
    decision_root, outcome_root, _ = _source_tree(tmp_path, entries=2)
    output = tmp_path / failpoint
    with pytest.raises(CalibrationDatasetCrashInjectionV1):
        build_calibration_dataset_v1(
            _config(decision_root, outcome_root, output), allow_test_root=True,
            _failpoint=failpoint,
        )
    resumed = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, output), allow_test_root=True,
    )
    clean_root = tmp_path / f"clean-{failpoint}"
    clean = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, clean_root), allow_test_root=True,
    )
    assert resumed["dataset_digest"] == clean["dataset_digest"]
    assert (output / "dataset.jsonl").read_bytes() == (
        clean_root / "dataset.jsonl"
    ).read_bytes()


def test_auditor_rejects_future_feature_and_outcome_in_feature_namespace(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=1, horizons=())
    policy = CalibrationDatasetBuildPolicyV1()
    row = build_calibration_dataset_row_v1(
        entries[0], _outcome(entries[0]), build_policy=policy,
        frozen_policy_metadata=_policy_metadata(),
    )
    features = json.loads(json.dumps(dict(row.features_at_t)))
    features["feature_timestamps"]["leaked"] = _utc(T0 + timedelta(seconds=1))
    features["observed_price"] = "999"
    bad = replace(row, features_at_t=features, row_hash="")
    audit = audit_calibration_dataset_v1(
        (bad,), ledger_entries=entries, build_policy=policy,
    )
    assert audit["status"] == "INVALID"
    assert {error["code"] for error in audit["errors"]} >= {
        "FEATURE_FUTURE_LEAKAGE", "OUTCOME_FIELD_IN_FEATURES",
    }


def test_frozen_policy_mismatch_is_not_recomputed(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=1, horizons=())
    metadata = _policy_metadata()
    metadata["policy_digests"]["risk"] = _sha("wrong-risk")
    with pytest.raises(CalibrationDatasetContradictionV1) as failure:
        build_calibration_dataset_row_v1(
            entries[0], _outcome(entries[0]),
            build_policy=CalibrationDatasetBuildPolicyV1(),
            frozen_policy_metadata=metadata,
        )
    assert failure.value.code is (
        CalibrationDatasetContradictionCodeV1.POLICY_METADATA_MISMATCH
    )


def test_scope_coverage_and_missing_filters_are_explicit(tmp_path):
    decision_root, outcome_root, _ = _source_tree(tmp_path, entries=2)
    policy = CalibrationDatasetBuildPolicyV1(
        chain_scopes=("solana",), network_scopes=("mainnet",),
        minimum_coverage_ratio=0.8, include_missing_outcomes=True,
    )
    result = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, tmp_path / "filtered", policy=policy),
        allow_test_root=True,
    )
    assert result["stored_rows"] == 0
    no_missing = replace(
        CalibrationDatasetBuildPolicyV1(), include_missing_outcomes=False,
    )
    result = build_calibration_dataset_v1(
        _config(decision_root, outcome_root, tmp_path / "no-missing", policy=no_missing),
        allow_test_root=True,
    )
    assert result["stored_rows"] == 0


def test_quality_report_continuous_returns_without_classes(tmp_path):
    _, _, entries = _source_tree(tmp_path, entries=2, horizons=())
    policy = CalibrationDatasetBuildPolicyV1()
    rows = tuple(
        build_calibration_dataset_row_v1(
            entry, _outcome(
                entry, status=OutcomeObservationStatusV1.COMPLETE,
                price_ratio=str(index / 10),
            ), build_policy=policy, frozen_policy_metadata=_policy_metadata(),
        )
        for index, entry in enumerate(entries, 1)
    )
    report = calibration_dataset_quality_report_v1(rows)
    assert report["continuous_price_return_distribution"]["min"] == "0.1"
    assert report["continuous_price_return_distribution"]["max"] == "0.2"
    assert "class" not in json.dumps(report).lower()


def test_output_root_is_strict_and_test_root_is_explicit(tmp_path):
    with pytest.raises(ValueError, match="v6_8_3"):
        validate_calibration_dataset_root_v1(tmp_path / "external")
    assert validate_calibration_dataset_root_v1(
        tmp_path / "fixture", allow_test_root=True,
    ) == (tmp_path / "fixture").resolve()
