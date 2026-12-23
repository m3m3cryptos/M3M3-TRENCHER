from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import sqlite3

import pytest

from m3m3.campaign.shadow_outcome_observer_v1 import (
    ShadowOutcomeObserverConfigV1, ShadowOutcomeObserverV1,
    validate_outcome_root_v1,
)
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.outcome_observation_contract_v1 import (
    CANONICAL_FUSED_SOURCE_V1, OutcomeObservationContradictionV1,
    OutcomeObservationPolicyV1, OutcomeObservationStatusV1,
    OutcomeReplayStatusV1, OutcomeSchedulerStateV1,
)
from m3m3.decision.outcome_observation_v1 import (
    FusedMarketEvidenceReaderV1, MissingMarketEvidenceReaderV1,
    OutcomeObservationEvaluationCrashV1, observe_decision_outcome_v1,
    replay_decision_outcome_v1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    SHADOW_DECISION_LEDGER_SCHEMA_V1, ShadowDecisionLedgerContentV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.fusion.v1 import TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.outcome_observation_v1 import (
    OutcomeObservationCrashInjectionV1, OutcomeObservationStoreV1,
)
from m3m3.storage.shadow_decision_ledger_v1 import (
    ShadowDecisionLedgerReaderV1, ShadowDecisionLedgerStoreV1,
)


T0 = "2026-10-15T12:00:00Z"
TOKEN_A = "So11111111111111111111111111111111111111112"
TOKEN_B = "TokenB1111111111111111111111111111111111111"


def _at(seconds: int) -> str:
    return (datetime(2026, 10, 15, 12, tzinfo=timezone.utc)
            + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def _sha(label: str) -> str:
    return canonical_digest({"fixture": label})


def _content(index: int = 1, *, token: str = TOKEN_A, evaluated_at: str = T0):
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
        entry_id, "solana", "mainnet", token, evaluation, evaluated_at,
        _sha(f"materialization-{index}"), _sha(f"fusion-input-{index}"),
        _sha(f"fusion-{index}"), decision_digest, _sha(f"risk-input-{index}"),
        _sha(f"risk-policy-{index}"), risk_digest, "WATCH", "DEFER", 0.5,
        0.5, 0.5, 0.5, (), (), ("INCOMPLETE_RISK_CONTEXT",),
        ("WATCH_POLICY",), (), ("market",), (), "materializer/v1", "fusion/v1",
        "decision/v1", "risk/v1", {"market": "v1"}, {"market": "v1"}, (),
    )


def _ledger(path, *, token=TOKEN_A, index=1):
    with ShadowDecisionLedgerStoreV1(path) as store:
        return store.append(_content(index, token=token), created_at_utc=T0)


def _snapshot(connection, *, seconds, price, market_cap="1000", liquidity="100"):
    observed = _at(seconds)

    def value(item, path):
        return ObservationValue.observed(
            float(item), unit="USD", source_path=path, observed_at=observed,
        )

    features = {
        "price_usd": value(price, "$.price"),
        "market_cap_usd": value(market_cap, "$.market_cap"),
    }
    if liquidity is not None:
        features["liquidity_usd"] = value(liquidity, "$.liquidity")
    source = SourceObservation(
        f"source-{TOKEN_A}-{seconds}", "sol", TOKEN_A, observed,
        TOKEN_INFO_SOURCE_IDENTIFIER,
        features,
    )
    append_fused_snapshot(
        connection, fuse_observations((source,), fused_at_utc=observed),
    )
    connection.commit()


def _evidence_db(path, rows=((0, "10", "1000", "100"),
                             (150, "15", "1200", "110"),
                             (300, "20", "2000", "150"))):
    connection = open_fused_v1(path)
    for seconds, price, market_cap, liquidity in rows:
        _snapshot(
            connection, seconds=seconds, price=price,
            market_cap=market_cap, liquidity=liquidity,
        )
    connection.close()
    return path


def _observation(ledger_entry, evidence_path, *, boundary=_at(500), horizon=300,
                 policy=OutcomeObservationPolicyV1(), supersedes=None):
    with FusedMarketEvidenceReaderV1(evidence_path) as evidence:
        return observe_decision_outcome_v1(
            ledger_entry, horizon_seconds=horizon, evidence=evidence,
            evaluation_boundary_utc=boundary, recorded_at_utc=boundary,
            policy=policy, supersedes_observation_id=supersedes,
        )


def _schedule(store, entry, *, boundary=_at(500), policy=OutcomeObservationPolicyV1()):
    return store.schedule(
        ledger_entry_id=entry.ledger_entry_id,
        evaluation_id=entry.content.evaluation_id,
        chain=entry.content.chain, network=entry.content.network,
        token_address=entry.content.token_address, horizon_seconds=300,
        target_at_utc=_at(300), policy=policy, now_utc=boundary,
    )


def test_inclusive_tolerance_uses_contract_precision(tmp_path):
    path = _evidence_db(tmp_path / "fused.sqlite3", rows=((120.000001, "10", "1000", "100"),))
    window = dict(chain="solana", network="mainnet", token_address=TOKEN_A, at_utc=T0, tolerance_seconds=120)
    with FusedMarketEvidenceReaderV1(path) as evidence:
        point = evidence.first_at_or_after(**window, available_through_utc=_at(120))
        assert point.observed_at_utc == _at(120.000001)
    with FusedMarketEvidenceReaderV1(path, strict_evidence=True) as evidence:
        assert evidence.first_at_or_after(**window) is None


def test_contract_is_descriptive_decimal_and_versioned(tmp_path):
    ledger = _ledger(tmp_path / "ledger.sqlite3")
    evidence = _evidence_db(tmp_path / "fused.sqlite3")
    value = _observation(ledger, evidence)
    assert value.status is OutcomeObservationStatusV1.COMPLETE
    assert value.price_return_ratio == Decimal("1")
    assert value.price_return_pct == Decimal("100")
    assert value.market_cap_return_ratio == Decimal("1")
    assert value.liquidity_change_ratio == Decimal("0.5")
    assert value.maximum_upside_ratio == Decimal("1")
    assert value.maximum_drawdown_ratio == Decimal("0")
    assert value.reference.source_name == CANONICAL_FUSED_SOURCE_V1
    assert value.ledger_entry_hash == ledger.entry_hash
    assert value.outcome_observation_id == value.observation_id
    assert value.reference_delta_seconds == 0
    assert value.target_observation_delay_seconds == 0
    assert value.to_dict()["identity"]["target_observed_at_utc"] == _at(300).replace(
        "Z", ".000000Z"
    )
    serialized = json.dumps(value.to_dict(), sort_keys=True)
    assert not any(label in serialized for label in ("SUCCESS", "FAILURE", "RUG"))
    with pytest.raises(ValueError, match="binary float"):
        replace(value, price_ratio=1.2)


def test_exact_or_nearest_after_never_uses_older_or_future_evidence(tmp_path):
    ledger = _ledger(tmp_path / "ledger.sqlite3")
    evidence_path = _evidence_db(
        tmp_path / "fused.sqlite3",
        ((-1, "9", "900", "90"), (10, "10", "1000", "100"),
         (200, "12", "1100", "105"), (310, "15", "1500", "120")),
    )
    value = _observation(ledger, evidence_path, boundary=_at(320))
    assert value.reference.observed_at_utc == _at(10).replace("Z", ".000000Z")
    assert value.target.observed_at_utc == _at(310).replace("Z", ".000000Z")
    before_target = _observation(ledger, evidence_path, boundary=_at(305))
    assert before_target.status is OutcomeObservationStatusV1.MISSING_INPUT
    assert before_target.target is None
    assert "TARGET_EVIDENCE_MISSING" in before_target.reason_codes


def test_missing_partial_invalid_and_no_interpolation(tmp_path):
    ledger = _ledger(tmp_path / "ledger.sqlite3")
    missing_db = _evidence_db(tmp_path / "missing.sqlite3", ((0, "10", "1000", "100"),))
    missing = _observation(ledger, missing_db)
    assert missing.status is OutcomeObservationStatusV1.MISSING_INPUT
    assert missing.price_ratio is None

    partial_db = _evidence_db(
        tmp_path / "partial.sqlite3",
        ((0, "10", "1000", None), (300, "12", "1200", None)),
    )
    partial = _observation(ledger, partial_db)
    assert partial.status is OutcomeObservationStatusV1.PARTIAL
    assert partial.maximum_upside_ratio is None
    assert partial.liquidity_ratio is None
    assert partial.series_point_count == 2

    invalid_db = _evidence_db(
        tmp_path / "invalid.sqlite3",
        ((0, "0", "1000", "100"), (300, "12", "1200", "110")),
    )
    invalid = _observation(ledger, invalid_db)
    assert invalid.status is OutcomeObservationStatusV1.INVALID

    outside_db = _evidence_db(
        tmp_path / "outside.sqlite3",
        ((0, "10", "1000", "100"), (421, "12", "1200", "110")),
    )
    outside = _observation(ledger, outside_db, boundary=_at(500))
    assert outside.status is OutcomeObservationStatusV1.MISSING_INPUT
    assert outside.target is None


def test_horizons_and_source_policy_are_explicit():
    policy = OutcomeObservationPolicyV1()
    assert policy.horizons_seconds == (300, 600, 1800, 3600)
    assert policy.source_priority == (CANONICAL_FUSED_SOURCE_V1,)
    extended = OutcomeObservationPolicyV1(
        horizons_seconds=(300, 600, 1800, 3600, 21600, 86400),
    )
    assert extended.horizons_seconds[-2:] == (21600, 86400)
    with pytest.raises(ValueError, match="exclusively"):
        OutcomeObservationPolicyV1(source_priority=("legacy",))
    with pytest.raises(ValueError, match="sorted"):
        OutcomeObservationPolicyV1(horizons_seconds=(600, 300))


def test_append_only_store_idempotency_queries_and_contradiction(tmp_path):
    entry = _ledger(tmp_path / "ledger.sqlite3")
    evidence = _evidence_db(tmp_path / "fused.sqlite3")
    observation = _observation(entry, evidence)
    path = tmp_path / "outcomes.sqlite3"
    with OutcomeObservationStoreV1(path) as store:
        task = _schedule(store, entry)
        assert store.record(task.task_id, observation) == observation
        assert store.record(task.task_id, observation) == observation
        assert store.get(observation.observation_id) == observation
        assert store.get_by_outcome_id(observation.observation_id) == observation
        assert store.list_by_ledger_entry(entry.ledger_entry_id) == (observation,)
        assert store.list_by_evaluation(entry.content.evaluation_id) == (observation,)
        assert store.list_by_token(
            chain="solana", network="mainnet", token_address=TOKEN_A,
        ) == (observation,)
        assert store.list_by_horizon(300) == (observation,)
        assert store.list_by_decision("WATCH") == (observation,)
        assert store.list_by_risk_decision("DEFER") == (observation,)
        assert store.latest_outcome_for_entry(
            entry.ledger_entry_id, horizon_seconds=300,
        ) == observation
        assert store.list_missing() == ()
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            store._connection.execute(
                "UPDATE outcome_observation_v1 SET status='INVALID'"
            )
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            store._connection.execute("DELETE FROM outcome_observation_v1")
        changed = replace(observation, recorded_at_utc=_at(501))
        with pytest.raises(OutcomeObservationContradictionV1):
            store.record(task.task_id, changed)


def test_late_arrival_appends_new_version_without_mutating_missing(tmp_path):
    entry = _ledger(tmp_path / "ledger.sqlite3")
    evidence_path = _evidence_db(tmp_path / "fused.sqlite3", ((0, "10", "1000", "100"),))
    missing = _observation(entry, evidence_path, boundary=_at(400))
    store_path = tmp_path / "outcomes.sqlite3"
    with OutcomeObservationStoreV1(store_path) as store:
        task = _schedule(store, entry, boundary=_at(400))
        store.record(task.task_id, missing)
        connection = open_fused_v1(evidence_path)
        _snapshot(connection, seconds=150, price="11", market_cap="1100", liquidity="110")
        _snapshot(connection, seconds=300, price="12", market_cap="1200", liquidity="120")
        connection.close()
        assert store.requeue_missing(task_id=task.task_id, boundary_utc=_at(500))
        complete = _observation(
            entry, evidence_path, boundary=_at(500),
            supersedes=missing.observation_id,
        )
        store.record(task.task_id, complete)
        versions = store.list_by_ledger_entry(entry.ledger_entry_id)
        assert len(versions) == 2
        assert versions[0] == missing
        assert versions[1].supersedes_observation_id == missing.observation_id
        assert versions[1].status is OutcomeObservationStatusV1.COMPLETE


def test_scheduler_horizon_states_and_round_robin_fairness(tmp_path):
    ledger_path = tmp_path / "ledger.sqlite3"
    first = _ledger(ledger_path, token=TOKEN_A, index=1)
    with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
        second = ledger.append(_content(2, token=TOKEN_B), created_at_utc=T0)
    policy = OutcomeObservationPolicyV1(horizons_seconds=(300, 600))
    with OutcomeObservationStoreV1(tmp_path / "outcomes.sqlite3") as store:
        for entry in (first, second):
            for horizon in policy.horizons_seconds:
                store.schedule(
                    ledger_entry_id=entry.ledger_entry_id,
                    evaluation_id=entry.content.evaluation_id,
                    chain="solana", network="mainnet",
                    token_address=entry.content.token_address,
                    horizon_seconds=horizon, target_at_utc=_at(horizon),
                    policy=policy, now_utc=_at(100),
                )
        assert {task.state for task in store.tasks()} == {
            OutcomeSchedulerStateV1.WAITING_HORIZON
        }
        assert store.advance_horizons(boundary_utc=_at(400)) == 2
        ready = store.ready_tasks(limit=2)
        assert {task.token_address for task in ready} == {TOKEN_A, TOKEN_B}
        assert all(task.horizon_seconds == 300 for task in ready)


@pytest.mark.parametrize("failpoint", [
    "BEFORE_OBSERVATION_INSERT", "AFTER_OBSERVATION_INSERT",
    "AFTER_TASK_UPDATE", "BEFORE_COMMIT", "AFTER_COMMIT",
])
def test_crash_points_converge_exactly_after_restart(tmp_path, failpoint):
    entry = _ledger(tmp_path / "ledger.sqlite3")
    evidence = _evidence_db(tmp_path / "fused.sqlite3")
    observation = _observation(entry, evidence)
    path = tmp_path / f"{failpoint}.sqlite3"
    with OutcomeObservationStoreV1(path) as store:
        task = _schedule(store, entry)
        with pytest.raises(OutcomeObservationCrashInjectionV1):
            store.record(task.task_id, observation, _failpoint=failpoint)
    with OutcomeObservationStoreV1(path) as reopened:
        task = reopened.tasks()[0]
        if failpoint == "AFTER_COMMIT":
            assert reopened.get(observation.observation_id) == observation
            assert task.state is OutcomeSchedulerStateV1.RECORDED
        else:
            assert reopened.get(observation.observation_id) is None
            assert task.state is OutcomeSchedulerStateV1.OBSERVABLE
        assert reopened.record(task.task_id, observation) == observation
        assert len(reopened.list_by_ledger_entry(entry.ledger_entry_id)) == 1


def test_replay_match_diverged_and_missing_input(tmp_path):
    entry = _ledger(tmp_path / "ledger.sqlite3")
    evidence_path = _evidence_db(tmp_path / "fused.sqlite3")
    recorded = _observation(entry, evidence_path)
    with FusedMarketEvidenceReaderV1(evidence_path) as evidence:
        assert replay_decision_outcome_v1(
            recorded, entry, evidence=evidence,
        ).status is OutcomeReplayStatusV1.MATCH
    connection = open_fused_v1(evidence_path)
    _snapshot(connection, seconds=299, price="17", market_cap="1700", liquidity="130")
    connection.close()
    with FusedMarketEvidenceReaderV1(evidence_path) as evidence:
        assert replay_decision_outcome_v1(
            recorded, entry, evidence=evidence,
        ).status is OutcomeReplayStatusV1.DIVERGED
    missing = observe_decision_outcome_v1(
        entry, horizon_seconds=300, evidence=MissingMarketEvidenceReaderV1(),
        evaluation_boundary_utc=_at(500), recorded_at_utc=_at(500),
    )
    report = replay_decision_outcome_v1(
        missing, entry, evidence=MissingMarketEvidenceReaderV1(),
    )
    assert report.status is OutcomeReplayStatusV1.MISSING_INPUT


def test_runtime_is_restart_safe_bounded_and_never_mutates_ledger(tmp_path):
    ledger_path = tmp_path / "ledger.sqlite3"
    _ledger(ledger_path)
    evidence_path = _evidence_db(tmp_path / "fused.sqlite3")
    before = hashlib.sha256(ledger_path.read_bytes()).hexdigest()
    with ShadowDecisionLedgerReaderV1(ledger_path) as ledger_reader:
        ledger_before = ledger_reader.entries()[0]
        count_before = ledger_reader.entries_total
    root = tmp_path / "outcome-run"
    config = ShadowOutcomeObserverConfigV1(ledger_path, evidence_path, _at(500))
    with ShadowOutcomeObserverV1(
        root=root, config=config, allow_test_root=True,
        clock=lambda: _at(500),
    ) as observer:
        report = observer.run(max_cycles=1)
        assert report["execution_enabled"] is False
        assert report["decision_feedback_writes"] == 0
        assert observer.paths.telemetry_jsonl.is_file()
    with ShadowOutcomeObserverV1(
        root=root, config=config, allow_test_root=True,
        clock=lambda: _at(500),
    ) as restarted:
        result = restarted.run(max_cycles=1)
        assert result["stats"]["observations_total"] == 1
        states = {task.horizon_seconds: task.state for task in restarted.store.tasks()}
        assert states[300] is OutcomeSchedulerStateV1.RECORDED
        assert all(
            states[horizon] is OutcomeSchedulerStateV1.WAITING_HORIZON
            for horizon in (600, 1800, 3600)
        )
    assert hashlib.sha256(ledger_path.read_bytes()).hexdigest() == before
    with ShadowDecisionLedgerReaderV1(ledger_path) as ledger_reader:
        ledger_after = ledger_reader.entries()[0]
        assert ledger_reader.entries_total == count_before
        assert ledger_after.entry_hash == ledger_before.entry_hash
        assert ledger_after.content.decision_digest == ledger_before.content.decision_digest
        assert ledger_after.content.risk_decision_digest == ledger_before.content.risk_decision_digest
    assert not (root / "process" / "observer.lock").exists()


def test_runtime_without_market_source_records_honest_missing_input(tmp_path):
    ledger_path = tmp_path / "ledger.sqlite3"
    _ledger(ledger_path)
    config = ShadowOutcomeObserverConfigV1(ledger_path, None, _at(4000))
    with ShadowOutcomeObserverV1(
        root=tmp_path / "missing-run", config=config,
        allow_test_root=True, clock=lambda: _at(4000),
    ) as observer:
        observer.run(max_cycles=1)
        assert observer.store.stats()["counts_by_status"] == {"MISSING_INPUT": 4}
        assert len(observer.store.list_missing()) == 4
        assert all(
            summary == {
                "scheduled": 1, "observable": 1, "COMPLETE": 0,
                "PARTIAL": 0, "MISSING_INPUT": 1, "INVALID": 0,
                "NOT_APPLICABLE": 0,
            }
            for summary in observer.store.stats()["by_horizon"].values()
        )
        assert all(
            item.state is OutcomeSchedulerStateV1.MISSING_INPUT
            for item in observer.store.tasks()
        )


@pytest.mark.parametrize("failpoint", [
    "BEFORE_EVIDENCE_SELECTION", "AFTER_REFERENCE_SELECTION",
    "AFTER_TARGET_SELECTION_AND_DERIVATION", "AFTER_OUTCOME_APPEND",
    "BEFORE_SCHEDULER_STATE_COMMIT",
])
def test_runtime_phase_crashes_restart_to_one_logical_observation(tmp_path, failpoint):
    ledger_path = tmp_path / "ledger.sqlite3"
    _ledger(ledger_path)
    evidence_path = _evidence_db(tmp_path / "fused.sqlite3")
    root = tmp_path / failpoint
    config = ShadowOutcomeObserverConfigV1(
        ledger_path, evidence_path, _at(500),
        policy=OutcomeObservationPolicyV1(horizons_seconds=(300,)),
    )
    error = (
        OutcomeObservationEvaluationCrashV1
        if failpoint.startswith(("BEFORE", "AFTER_REFERENCE", "AFTER_TARGET"))
        and failpoint != "BEFORE_SCHEDULER_STATE_COMMIT"
        else OutcomeObservationCrashInjectionV1
    )
    with pytest.raises(error):
        with ShadowOutcomeObserverV1(
            root=root, config=config, allow_test_root=True,
            clock=lambda: _at(500),
        ) as observer:
            observer.cycle(_failpoint=failpoint)
    with ShadowOutcomeObserverV1(
        root=root, config=config, allow_test_root=True,
        clock=lambda: _at(500),
    ) as restarted:
        restarted.run(max_cycles=1)
        assert restarted.store.stats()["observations_total"] == 1
        assert restarted.store.tasks()[0].state is OutcomeSchedulerStateV1.RECORDED


def test_plus_and_minus_fifty_percent_fixtures(tmp_path):
    entry = _ledger(tmp_path / "ledger.sqlite3")
    positive_db = _evidence_db(
        tmp_path / "positive.sqlite3",
        ((0, "1", "100", "10"), (150, "1.2", "110", "11"),
         (300, "1.5", "120", "12")),
    )
    positive = _observation(entry, positive_db)
    assert positive.price_return_ratio == Decimal("0.5")
    assert positive.price_return_pct == Decimal("50")
    negative_db = _evidence_db(
        tmp_path / "negative.sqlite3",
        ((0, "1", "100", "10"), (150, "0.75", "90", "9"),
         (300, "0.5", "80", "8")),
    )
    negative = _observation(entry, negative_db)
    assert negative.price_return_ratio == Decimal("-0.5")
    assert negative.price_return_pct == Decimal("-50")


def test_wrong_token_payload_and_chronology_fail_closed(tmp_path):
    entry = _ledger(tmp_path / "ledger.sqlite3")
    evidence_path = _evidence_db(tmp_path / "fused.sqlite3")
    connection = sqlite3.connect(evidence_path)
    row = connection.execute(
        "SELECT snapshot_id,snapshot_json FROM fused_v1_snapshots ORDER BY fused_at_utc LIMIT 1"
    ).fetchone()
    payload = json.loads(row[1])
    payload["identity"]["address"] = TOKEN_B
    connection.execute(
        "UPDATE fused_v1_snapshots SET snapshot_json=? WHERE snapshot_id=?",
        (json.dumps(payload, sort_keys=True, separators=(",", ":")), row[0]),
    )
    connection.commit()
    connection.close()
    value = _observation(entry, evidence_path)
    assert value.status is OutcomeObservationStatusV1.INVALID
    assert value.reason_codes == ("SOURCE_EVIDENCE_INVALID",)


def test_outcome_layer_is_not_imported_by_decision_or_risk_hot_path():
    root = __import__(
        "m3m3.campaign.shadow_outcome_observer_v1", fromlist=["_repo_root"]
    )._repo_root()
    for relative in (
        "src/m3m3/decision/fast_decision_gate_v1.py",
        "src/m3m3/decision/reflex_risk_gate_v1.py",
        "src/m3m3/decision/signal_fusion_v1.py",
        "src/m3m3/campaign/shadow_decision_runtime_v1.py",
    ):
        assert "outcome_observation" not in (root / relative).read_text(encoding="utf-8")


def test_root_and_cli_safety_contract(tmp_path):
    with pytest.raises(ValueError, match="v6_8_2"):
        validate_outcome_root_v1(tmp_path / "external")
    allowed = (
        __import__("m3m3.campaign.shadow_outcome_observer_v1", fromlist=["_repo_root"])
        ._repo_root() / "data" / "shadow" / "outcome_observation" / "v6_8_2" / "run"
    )
    assert validate_outcome_root_v1(allowed) == allowed.resolve()
