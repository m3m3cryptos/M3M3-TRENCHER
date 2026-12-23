from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
import ast
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from m3m3.campaign.prospective_evidence_capture_v1 import (
    ProspectiveCaptureConfigV1,
    ProspectiveEvidenceCaptureV1,
    main,
    validate_prospective_capture_root_v1,
)
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.calibration_dataset_v1 import audit_calibration_dataset_v1
from m3m3.decision.outcome_observation_contract_v1 import (
    OutcomeObservationStatusV1,
    OutcomeReplayStatusV1,
)
from m3m3.decision.outcome_observation_v1 import (
    FusedMarketEvidenceReaderV1,
    replay_decision_outcome_v1,
)
from m3m3.decision.prospective_evidence_contract_v1 import (
    CalibrationReadinessPolicyV1,
    ProspectiveCapturePolicyV1,
    ProspectiveCaptureStateV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    SHADOW_DECISION_LEDGER_SCHEMA_V1,
    ShadowDecisionLedgerContentV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER,
    SourceObservation,
    fuse_observations,
)
from m3m3.storage.calibration_dataset_v1 import CalibrationDatasetReaderV1
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.outcome_observation_v1 import OutcomeObservationReaderV1
from m3m3.storage.prospective_evidence_v1 import (
    ProspectiveCaptureCrashInjectionV1,
)
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1


T0 = datetime(2026, 10, 15, 12, tzinfo=timezone.utc)
HEAD = "7" * 40
TOKENS = tuple(f"Token{index}111111111111111111111111111111111111" for index in range(5))


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _at(seconds: int) -> str:
    return _utc(T0 + timedelta(seconds=seconds))


def _sha(label: str) -> str:
    return canonical_digest({"fixture": label})


def _content(index: int, *, token: str, offset: int = 0, chain: str = "solana"):
    evaluation = f"prospective-evaluation-{index}-{token}"
    decision_digest = _sha(f"decision-{index}-{token}")
    risk_digest = _sha(f"risk-{index}-{token}")
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation,
        "identity": {
            "chain": chain, "network": "mainnet", "token_address": token,
        },
        "decision_digest": decision_digest,
        "risk_decision_digest": risk_digest,
    })
    return ShadowDecisionLedgerContentV1(
        entry_id, chain, "mainnet", token, evaluation, _at(offset),
        _sha(f"materialization-{index}"), _sha(f"fusion-input-{index}"),
        _sha(f"fusion-result-{index}"), decision_digest,
        _sha(f"risk-input-{index}"), _sha("risk-policy"), risk_digest,
        ("ENTER", "WATCH", "REJECT")[index % 3],
        ("ALLOW", "DEFER", "BLOCK")[index % 3],
        None, 0.4, 0.5, 0.75, ("EXECUTION_DISABLED",), (),
        ("SOURCE_DECISION",), ("RISK_REASON",), (), ("market", "liquidity"),
        ("developer",), "materializer/v1", "fusion/v1", "decision/v1",
        "risk/v1", {"market": "v1"}, {"market": "v1"}, (),
    )


def _policy_metadata() -> dict:
    return {
        "policy_versions": {
            "materialization": "materializer/v1", "fusion": "fusion/v1",
            "decision": "decision/v1", "risk": "risk/v1",
        },
        "policy_digests": {
            "fusion": _sha("fusion-policy"),
            "decision": _sha("decision-policy"),
            "risk": _sha("risk-policy"),
            "combined_fingerprint": _sha("combined"),
        },
    }


def _sources(tmp_path, *, tokens=(TOKENS[0],), decisions: int | None = None):
    decision_root = tmp_path / "decision"
    ledger_path = decision_root / "ledger" / "shadow-decisions.sqlite3"
    metadata = decision_root / "process" / "start.json"
    metadata.parent.mkdir(parents=True)
    metadata.write_text(json.dumps(_policy_metadata()), encoding="utf-8")
    values = tuple(tokens)
    count = len(values) if decisions is None else decisions
    entries = []
    with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
        for index in range(count):
            entries.append(ledger.append(
                _content(index + 1, token=values[index % len(values)]),
                created_at_utc=_at(index),
            ))
    fused = tmp_path / "fused.sqlite3"
    connection = open_fused_v1(fused)
    connection.close()
    return decision_root, ledger_path, fused, tuple(entries)


def _snapshot(
    fused, *, token: str, seconds: int, price: int,
    include_market_cap: bool = True, include_liquidity: bool = True,
    chain: str = "sol",
) -> None:
    observed = _at(seconds)

    def value(item: int, path: str):
        return ObservationValue.observed(
            float(item), unit="USD", source_path=path, observed_at=observed,
        )

    features = {"price_usd": value(price, "$.price")}
    if include_market_cap:
        features["market_cap_usd"] = value(price * 1000, "$.market_cap")
    if include_liquidity:
        features["liquidity_usd"] = value(price * 100, "$.liquidity")
    source = SourceObservation(
        f"prospective-{token}-{seconds}", chain, token, observed,
        TOKEN_INFO_SOURCE_IDENTIFIER, features,
    )
    connection = open_fused_v1(fused)
    append_fused_snapshot(
        connection, fuse_observations((source,), fused_at_utc=observed),
    )
    connection.commit()
    connection.close()


def _complete_series(fused, token, horizons=(300,)):
    points = sorted(set((0, 150, *horizons)))
    for index, seconds in enumerate(points, 1):
        _snapshot(fused, token=token, seconds=seconds, price=10 + index)


def test_incremental_cycle_matches_full_summary_and_defers_missing_retries(tmp_path, monkeypatch):
    decision, _, fused, _ = _sources(tmp_path)
    config = replace(_config(decision, fused, immutable=False, horizons=(300, 600)), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        def cycle(at):
            payload = capture.cycle(boundary_utc=_at(at))
            full_stats = capture.state.stats(boundary_utc=_at(at))
            assert {key: payload[key] for key in full_stats} == full_stats
            per_horizon, totals = capture._full_sufficiency_counts(_at(at))
            report = json.loads(capture.paths.sufficiency_report.read_text())
            assert (report["by_horizon"], report["global"]) == (per_horizon, totals)
            assert payload["outcome_counts_by_status"] == capture.outcomes.stats()["counts_by_status"]
            assert {"record", "decode", "sufficiency", "discovery", "reconcile", "missing_reexamination"} <= payload["phase_latency_ms"].keys()
            return payload

        cycle(0)
        cycle(720)
        selected = capture._selected_points
        retries = []

        def count(task, boundary):
            retries.append(task.horizon_seconds)
            return selected(task, boundary)

        monkeypatch.setattr(capture, "_selected_points", count)
        cycle(721)  # Settles the just-recorded missing tasks.
        retries.clear()
        cycle(722)
        assert retries == []
        _snapshot(fused, token=TOKENS[0], seconds=120, price=10)
        cycle(723)
        assert retries == [300, 600]
        retries.clear()
        _snapshot(fused, token=TOKENS[0], seconds=420, price=20)
        assert cycle(724)["late_outcomes_requeued_this_cycle"] == 1
        assert retries == [300]
        _snapshot(fused, token=TOKENS[0], seconds=720, price=30)
        assert cycle(725)["late_outcomes_requeued_this_cycle"] == 1
        assert cycle(726)["reconciled_this_cycle"] == 0


def test_capture_yield_preserves_durable_ready_remainder(tmp_path, monkeypatch):
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:3])
    for token in TOKENS[:3]:
        _complete_series(fused, token)
    config = replace(_config(decision, fused, max_observations=2), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        record = capture.outcomes.record
        committed = []

        def observe(*args, **kwargs):
            result = record(*args, **kwargs)
            committed.append(result.observation_id)
            return result

        monkeypatch.setattr(capture.outcomes, "record", observe)
        assert capture.cycle(boundary_utc=_at(300), should_yield=lambda: len(committed) == 1) == {"deadline_reached": True}
        assert len(capture.outcomes.observations()) == 1
        cycle_id = capture.state.cycle
        completed = capture.cycle(boundary_utc=_at(300))
        assert completed["cycle"] == cycle_id
        assert completed["outcomes_recorded_this_cycle"] == 2
        assert completed["capture_limits"]["attempts_this_cycle"] == 2
        assert completed["capture_limits"]["attempt_limit_reached"] is True
        assert completed["capture_limits"]["scheduler_pending_at_cycle_end"] == 1
        assert len(capture.outcomes.observations()) == 2
        following = capture.cycle(boundary_utc=_at(300))
        assert following["cycle"] == cycle_id + 1
        assert following["capture_limits"]["attempts_this_cycle"] == 1
        assert following["capture_limits"]["attempt_limit_reached"] is False
        assert [item.observation_id for item in capture.outcomes.observations()] == committed
        assert len(set(committed)) == 3


def _config(
    decision_root, fused, *, horizons=(300,), immutable=True,
    max_pending=100, max_observations=100, max_decisions=100,
    warning_repeat=3, warning_cooldown=3,
):
    return ProspectiveCaptureConfigV1(
        decision_root, fused, HEAD,
        ProspectiveCapturePolicyV1(
            horizons_seconds=tuple(horizons),
            max_scheduled_pending=max_pending,
            max_observations_per_cycle=max_observations,
            max_decisions_discovered_per_cycle=max_decisions,
            warning_repeat_cycles=warning_repeat,
            warning_cooldown_cycles=warning_cooldown,
        ),
        require_source_immutability=immutable,
    )


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_policy_and_readiness_hook_are_versioned_and_non_calibrating():
    policy = ProspectiveCapturePolicyV1()
    assert policy.horizons_seconds == (300, 600, 1800, 3600)
    assert len(policy.policy_digest) == 64
    readiness = CalibrationReadinessPolicyV1()
    assert readiness.to_dict()["enabled"] is False
    with pytest.raises(ValueError, match="not active"):
        CalibrationReadinessPolicyV1(enabled=True)
    with pytest.raises(ValueError, match="sorted"):
        ProspectiveCapturePolicyV1(horizons_seconds=(600, 300))


def test_root_isolation_accepts_only_versioned_run_child(tmp_path):
    assert validate_prospective_capture_root_v1(
        tmp_path / "run", allow_test_root=True,
    ) == (tmp_path / "run").resolve()
    with pytest.raises(ValueError):
        validate_prospective_capture_root_v1(Path(Path.cwd().anchor), allow_test_root=True)
    for value in (
        Path("data/shadow/prospective_evidence/v6_8_3/run"),
        Path("data/shadow/prospective_evidence/v6_8_3a/../escape"),
        tmp_path / "external",
    ):
        with pytest.raises(ValueError):
            validate_prospective_capture_root_v1(value)


def test_complete_capture_replay_dataset_audit_and_source_immutability(tmp_path):
    decision_root, ledger, fused, entries = _sources(tmp_path)
    _complete_series(fused, TOKENS[0])
    before = (_digest(ledger), _digest(fused))
    root = tmp_path / "capture"
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(500),
    ) as capture:
        telemetry = capture.cycle(boundary_utc=_at(500))
        assert telemetry["outcomes_recorded_total"] == 1
        observation = capture.outcomes.observations()[0]
        assert observation.status is OutcomeObservationStatusV1.COMPLETE
        replay = replay_decision_outcome_v1(
            observation, entries[0], evidence=capture.evidence,
            policy=capture.config.outcome_policy,
        )
        assert replay.status is OutcomeReplayStatusV1.MATCH
        dataset = capture.state.dataset_builds()[0]
        transitions = capture.state._connection.execute(
            "SELECT from_state,to_state FROM prospective_capture_transition_v1 ORDER BY transition_sequence"
        ).fetchall()
        assert ("OUTCOME_RECORDED", "DATASET_RECORDED") in {
            tuple(value) for value in transitions
        }
        with CalibrationDatasetReaderV1(Path(dataset["root"]) / "dataset.sqlite3") as reader:
            rows = reader.rows()
        assert audit_calibration_dataset_v1(
            rows, ledger_entries=entries,
            build_policy=capture.config.dataset_policy,
            ledger_verification_status="VALID",
        )["status"] == "VALID"
    assert before == (_digest(ledger), _digest(fused))
    final = json.loads((root / "reports" / "final-report.json").read_text())
    assert final["sources_unchanged"] is True
    assert final["decision_feedback_writes"] == 0
    assert final["execution_enabled"] is False


def test_horizon_waits_and_missing_is_not_observed_early(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    root = tmp_path / "capture"
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused), allow_test_root=True,
        clock=lambda: _at(100),
    ) as capture:
        first = capture.cycle(boundary_utc=_at(100))
        assert first["outcomes_recorded_total"] == 0
        assert capture.state.tasks()[0].state is ProspectiveCaptureStateV1.WAITING_HORIZON
        second = capture.cycle(boundary_utc=_at(421))
        assert second["outcomes_recorded_total"] == 1
        assert capture.outcomes.observations()[0].status is OutcomeObservationStatusV1.MISSING_INPUT


def test_reference_waiting_state_is_explicit(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(30),
    ) as capture:
        capture.cycle(boundary_utc=_at(30))
        assert capture.state.tasks()[0].state is ProspectiveCaptureStateV1.WAITING_REFERENCE


def test_late_snapshot_appends_superseding_outcome_and_new_dataset(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    root = tmp_path / "capture"
    capture = ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused, immutable=False),
        allow_test_root=True, clock=lambda: _at(500),
    )
    capture.start()
    capture.cycle(boundary_utc=_at(421))
    first = capture.outcomes.observations()[0]
    first_dataset = Path(capture.state.dataset_builds()[0]["root"]) / "dataset.jsonl"
    first_hash = _digest(first_dataset)
    _snapshot(fused, token=TOKENS[0], seconds=150, price=11)
    _snapshot(fused, token=TOKENS[0], seconds=300, price=12)
    capture.cycle(boundary_utc=_at(500))
    values = capture.outcomes.observations()
    assert len(values) == 2
    assert values[1].supersedes_observation_id == first.observation_id
    assert values[1].status is OutcomeObservationStatusV1.COMPLETE
    assert len(capture.state.dataset_builds()) == 2
    assert _digest(first_dataset) == first_hash
    capture.close()


def test_close_keeps_late_evidence_before_cutoff_and_verifies_terminal_links(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    config = replace(_config(decision_root, fused, immutable=False), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config, allow_test_root=True, clock=lambda: _at(500),
    ) as capture:
        capture.cycle(boundary_utc=_at(421))
        (missing,) = capture.outcomes.observations()
        assert missing.status is OutcomeObservationStatusV1.MISSING_INPUT
        _snapshot(fused, token=TOKENS[0], seconds=150, price=11)
        _snapshot(fused, token=TOKENS[0], seconds=300, price=12)
        report = capture.cycle(boundary_utc=_at(500), closing=True)
        original, terminal = capture.outcomes.observations()
        assert original == missing
        assert terminal.status is OutcomeObservationStatusV1.COMPLETE
        assert terminal.supersedes_observation_id == missing.observation_id
        assert report["close_work"]["terminal"] == 1
        assert report["close_work"]["due"] == 0

        capture.cycle(boundary_utc=_at(500), closing=True)
        (task,) = capture.state.tasks()
        capture.state.set_state(
            task.task_id, ProspectiveCaptureStateV1.OUTCOME_RECORDED,
            now_utc=_at(500), reason_code="SYNTHETIC_CONTRADICTION", observation_id=missing.observation_id,
        )
        with pytest.raises(ValueError, match="CLOSE_CAPTURE_TERMINAL_PROOF_INVALID"):
            capture.cycle(boundary_utc=_at(500), closing=True)


def test_close_leaves_evidence_window_open_at_exact_target_when_evidence_is_later(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    _snapshot(fused, token=TOKENS[0], seconds=320, price=12)
    config = replace(_config(decision_root, fused, immutable=False), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config, allow_test_root=True, clock=lambda: _at(300),
    ) as capture:
        report = capture.cycle(boundary_utc=_at(300), closing=True)
        assert report["close_work"]["open_evidence_windows"] == 1
        assert report["close_work"]["due"] == 0
        assert capture.outcomes.observations() == ()


def test_dataset_build_interval_spaces_rebuilds_and_force_builds_current(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    config = replace(
        _config(decision_root, fused, immutable=False),
        dataset_build_interval_seconds=3600,
    )
    capture = ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config,
        allow_test_root=True, clock=lambda: _at(500),
    )
    capture.start()
    assert capture.cycle(boundary_utc=_at(421))["dataset_rebuilt"] is True
    _snapshot(fused, token=TOKENS[0], seconds=150, price=11)
    _snapshot(fused, token=TOKENS[0], seconds=300, price=12)
    spaced = capture.cycle(boundary_utc=_at(500))
    assert spaced["outcomes_recorded_total"] == 2
    assert spaced["dataset_rebuilt"] is False
    assert len(capture.state.dataset_builds()) == 1
    forced = capture.cycle(boundary_utc=_at(510), force_dataset=True)
    assert forced["dataset_rebuilt"] is True
    builds = capture.state.dataset_builds()
    assert len(builds) == 2 and builds[-1]["observation_count"] == 2
    assert capture.cycle(boundary_utc=_at(421 + 3600))["dataset_rebuilt"] is False
    capture.close()


@pytest.mark.parametrize("value", [0, -1, True, "3600"])
def test_dataset_build_interval_rejects_invalid_values(tmp_path, value):
    decision_root, _, fused, _ = _sources(tmp_path)
    with pytest.raises(ValueError, match="dataset_build_interval_seconds"):
        replace(_config(decision_root, fused), dataset_build_interval_seconds=value)


def test_multiple_horizons_are_independent_and_exactly_once(tmp_path):
    horizons = (300, 600, 1800, 3600)
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0], horizons)
    root = tmp_path / "capture"
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused, horizons=horizons),
        allow_test_root=True, clock=lambda: _at(4000),
    ) as capture:
        capture.cycle(boundary_utc=_at(4000))
        ids = {value.observation_id for value in capture.outcomes.observations()}
        assert len(ids) == 4
        capture.cycle(boundary_utc=_at(4000))
        assert {value.observation_id for value in capture.outcomes.observations()} == ids
        assert len(capture.state.dataset_builds()) == 1


def test_capture_limits_leave_replay_outcome_identity_intact(tmp_path):
    horizons = (300, 600, 1800, 3600)
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0], horizons)
    baseline = replace(
        _config(decision_root, fused, horizons=horizons, max_pending=10_000),
        dataset_builds_enabled=False,
    )
    bounded = replace(baseline, capture_policy=replace(
        baseline.capture_policy, max_observations_per_cycle=2, max_scheduled_pending=5,
    ))
    observations = []
    task_ids = []
    for config, name in ((baseline, "default"), (bounded, "bounded")):
        with ProspectiveEvidenceCaptureV1(
            root=tmp_path / name, config=config, allow_test_root=True,
        ) as capture:
            for _ in range(2):
                capture.cycle(boundary_utc=_at(4000))
            observations.append(capture.outcomes.observations())
            task_ids.append({task.task_id for task in capture.state.tasks()})
    assert task_ids[0].isdisjoint(task_ids[1])
    assert len(observations[0]) == 4
    assert observations[0] == observations[1]


@pytest.mark.parametrize("failpoint", (
    "AFTER_DECISION_DISCOVERY", "AFTER_SCHEDULE_INSERT",
    "AFTER_OUTCOME_APPEND", "BEFORE_CAPTURE_STATE_COMMIT",
    "AFTER_DATASET_BUILD", "BEFORE_FINAL_STATE_COMMIT",
))
def test_crash_points_restart_converge_without_loss_or_duplicate(tmp_path, failpoint):
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0])
    root = tmp_path / failpoint.lower()
    capture = ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(500),
    )
    capture.start()
    with pytest.raises(ProspectiveCaptureCrashInjectionV1, match=failpoint):
        capture.cycle(boundary_utc=_at(500), _failpoint=failpoint)
    capture.close(clean_shutdown=False, verify_sources=False)
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(500),
    ) as restarted:
        restarted.cycle(boundary_utc=_at(500))
        assert len(restarted.outcomes.observations()) == 1
        assert len(restarted.state.tasks()) == 1
        assert restarted.state.cursor_sequence == 1
        assert restarted.state.tasks()[0].state is ProspectiveCaptureStateV1.DATASET_RECORDED


def test_restart_preserves_cursor_and_dataset_identity(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0])
    root = tmp_path / "capture"
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused), allow_test_root=True,
        clock=lambda: _at(500),
    ) as first:
        first.cycle(boundary_utc=_at(500))
        identity = first.outcomes.observations()[0].observation_id
        dataset = first.state.dataset_builds()[0]["dataset_digest"]
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused), allow_test_root=True,
        clock=lambda: _at(500),
    ) as second:
        second.cycle(boundary_utc=_at(500))
        assert second.outcomes.observations()[0].observation_id == identity
        assert second.state.dataset_builds()[0]["dataset_digest"] == dataset
        assert len(second.state.dataset_builds()) == 1


def test_restart_rejects_corrupt_scheduler_identity(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    root = tmp_path / "capture"
    capture = ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused), allow_test_root=True,
        clock=lambda: _at(1),
    )
    capture.start()
    capture.cycle(boundary_utc=_at(1))
    capture.close()
    with sqlite3.connect(root / "capture-state.sqlite3") as connection:
        connection.execute(
            "UPDATE prospective_capture_task_v1 SET ledger_entry_id='corrupt'"
        )
    with pytest.raises(ValueError, match="identity/state verification"):
        ProspectiveEvidenceCaptureV1(
            root=root, config=_config(decision_root, fused), allow_test_root=True,
        ).start()


def test_backpressure_pauses_discovery_without_losing_cursor(tmp_path):
    horizons = (300, 600, 1800, 3600)
    decision_root, _, fused, entries = _sources(
        tmp_path, tokens=TOKENS[:3], decisions=3,
    )
    for token in TOKENS[:3]:
        _complete_series(fused, token, horizons)
    config = replace(
        _config(decision_root, fused, horizons=horizons, max_pending=5, max_observations=2),
        dataset_builds_enabled=False,
    )
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config, allow_test_root=True,
    ) as capture:
        reports = [capture.cycle(boundary_utc=_at(seconds)) for seconds in (1, *range(4000, 4006))]
        assert [report["cursor_sequence"] for report in reports] == [1, 1, 1, 2, 2, 3, 3]
        assert [report["horizons_scheduled_this_cycle"] for report in reports] == [4, 0, 0, 4, 0, 4, 0]
        assert [report["capture_limits"]["scheduler_pending_at_cycle_end"] for report in reports] == [4, 2, 0, 2, 0, 2, 0]
        assert [report["capture_limits"]["discovery_blocked_by_pending_limit"] for report in reports] == [
            True, True, True, True, True, False, False,
        ]
        assert [report["capture_limits"]["scheduler_pending_when_discovery_blocked"] for report in reports] == [
            4, 4, 2, 4, 2, None, None,
        ]
        assert [report["capture_limits"]["attempts_this_cycle"] for report in reports] == [0, 2, 2, 2, 2, 2, 2]
        expected = {(entry.ledger_entry_id, horizon) for entry in entries for horizon in horizons}
        observations = capture.outcomes.observations()
        assert len(observations) == len(expected)
        assert {(item.ledger_entry_id, item.horizon_seconds) for item in observations} == expected
        assert all(item.status is OutcomeObservationStatusV1.COMPLETE for item in observations)


def test_missing_attempts_and_late_retries_share_quota_above_discovery_threshold(tmp_path):
    horizons = (300, 600, 1800, 3600)
    decision_root, ledger_path, fused, (first,) = _sources(tmp_path)
    config = replace(
        _config(decision_root, fused, horizons=horizons, max_pending=4, max_observations=1, immutable=False),
        dataset_builds_enabled=False,
    )
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config, allow_test_root=True,
    ) as capture:
        for seconds in range(4000, 4004):
            report = capture.cycle(boundary_utc=_at(seconds))
            assert report["capture_limits"]["attempts_this_cycle"] == 1
            assert report["outcome_counts_by_status"]["MISSING_INPUT"] == seconds - 3999
        missing = {item.observation_id for item in capture.outcomes.observations()}
        assert capture.state.scheduler_pending_count == 0

        with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
            second, third = (
                ledger.append(_content(index + 1, token=TOKENS[index]), created_at_utc=_at(4004))
                for index in (1, 2)
            )
        _complete_series(fused, TOKENS[0], horizons)
        reactivation = capture.cycle(boundary_utc=_at(4004))
        assert reactivation["cursor_sequence"] == 2
        assert reactivation["late_outcomes_requeued_this_cycle"] == 4
        assert reactivation["capture_limits"] == {
            "max_observations_per_cycle": 1, "attempts_this_cycle": 1, "attempt_limit_reached": True,
            "max_scheduled_pending": 4, "scheduler_pending_at_cycle_end": 7,
            "discovery_blocked_by_pending_limit": True, "scheduler_pending_when_discovery_blocked": 4,
        }
        assert capture.state.scheduler_pending_count == 7
        assert capture.outcomes.observations()[-1].ledger_entry_id == second.ledger_entry_id

        for seconds in range(4005, 4016):
            report = capture.cycle(boundary_utc=_at(seconds))
            assert report["capture_limits"]["attempts_this_cycle"] == 1
        assert capture.state.cursor_entry_id == third.ledger_entry_id
        observations = capture.outcomes.observations()
        assert len(observations) == len({item.observation_id for item in observations}) == 16
        completed = [item for item in observations if item.status is OutcomeObservationStatusV1.COMPLETE]
        assert len(completed) == 4
        assert {item.ledger_entry_id for item in completed} == {first.ledger_entry_id}
        assert {item.supersedes_observation_id for item in completed} == missing
        assert capture.state.scheduler_pending_count == 0


def test_round_robin_fairness_processes_quiet_token(tmp_path):
    tokens = (TOKENS[0], TOKENS[0], TOKENS[0], TOKENS[1])
    decision_root, _, fused, _ = _sources(tmp_path, tokens=tokens, decisions=4)
    for token in set(tokens):
        _complete_series(fused, token)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture",
        config=_config(decision_root, fused, max_observations=2),
        allow_test_root=True, clock=lambda: _at(500),
    ) as capture:
        capture.cycle(boundary_utc=_at(500))
        assert {value.token_address for value in capture.outcomes.observations()} == set(tokens)


def test_source_mutation_detection_fails_closed(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    capture = ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(500),
    )
    capture.start()
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    with pytest.raises(ValueError, match="SOURCE_MUTATED"):
        capture.final_report(clean_shutdown=False)
    assert capture.state.warnings()[-1]["code"] == "SOURCE_MUTATED"
    capture.close(clean_shutdown=False, verify_sources=False)


def test_warning_cooldown_prevents_no_progress_amplification(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture",
        config=_config(
            decision_root, fused, warning_repeat=2, warning_cooldown=3,
        ),
        allow_test_root=True, clock=lambda: _at(1),
    ) as capture:
        for second in range(1, 6):
            capture.cycle(boundary_utc=_at(second))
        warnings = [item for item in capture.state.warnings()
                    if item["code"] == "CAPTURE_NO_PROGRESS"]
        assert [item["cycle"] for item in warnings] == [2, 5]


def test_mini_simulation_10_decisions_5_tokens_40_schedules_mixed_outcomes(tmp_path):
    horizons = (300, 600, 1800, 3600)
    decision_root, _, fused, entries = _sources(
        tmp_path, tokens=TOKENS, decisions=10,
    )
    for token in TOKENS[:2]:
        _complete_series(fused, token, horizons)
    for token in TOKENS[2:4]:
        for seconds in (0, 300, 600, 1800, 3600):
            _snapshot(
                fused, token=token, seconds=seconds, price=10 + seconds // 300,
                include_market_cap=False, include_liquidity=False,
            )
    root = tmp_path / "capture"
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused, horizons=horizons),
        allow_test_root=True, clock=lambda: _at(4000),
    ) as capture:
        telemetry = capture.cycle(boundary_utc=_at(4000))
        assert telemetry["horizons_scheduled"] == 40
        assert telemetry["outcomes_recorded_total"] == 40
        counts = Counter(value.status.value for value in capture.outcomes.observations())
        assert counts["COMPLETE"] > 0
        assert counts["PARTIAL"] > 0
        assert counts["MISSING_INPUT"] > 0
        dataset = capture.state.dataset_builds()[0]
        with CalibrationDatasetReaderV1(Path(dataset["root"]) / "dataset.sqlite3") as reader:
            assert reader.row_count == 40
        report = json.loads(capture.paths.sufficiency_report.read_text())
        assert report["global"]["unique_decisions"] == 10
        assert report["global"]["unique_tokens"] == 5
        assert report["calibration_readiness"]["verdict"] is None
        assert len(entries) == 10


def test_deterministic_rebuild_has_same_rows_digest_and_jsonl(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0])
    artifacts = []
    for name in ("one", "two"):
        root = tmp_path / name
        with ProspectiveEvidenceCaptureV1(
            root=root, config=_config(decision_root, fused), allow_test_root=True,
            clock=lambda: _at(500),
        ) as capture:
            capture.cycle(boundary_utc=_at(500))
            build = capture.state.dataset_builds()[0]
            jsonl = Path(build["root"]) / "dataset.jsonl"
            artifacts.append((build["dataset_digest"], jsonl.read_bytes()))
    assert artifacts[0] == artifacts[1]


def test_cli_is_bounded_shadow_only_and_writes_process_metadata(tmp_path, monkeypatch):
    import m3m3.campaign.prospective_evidence_capture_v1 as capture_module

    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0])
    monkeypatch.setattr(capture_module, "_repo_root", lambda: tmp_path)
    root = tmp_path / "data" / "shadow" / "prospective_evidence" / "v6_8_3a" / "capture"
    assert main([
        "--shadow", "--execution-disabled", "--root", str(root),
        "--decision-root", str(decision_root),
        "--fused-snapshots-db", str(fused), "--code-head", HEAD,
        "--max-cycles", "1", "--horizon", "300",
    ]) == 0
    start = json.loads((root / "process" / "start.json").read_text())
    assert start["execution_enabled"] is False
    assert start["sources_opened_read_only"] is True
    with pytest.raises(SystemExit):
        main([
            "--root", str(tmp_path / "bad"), "--decision-root", str(decision_root),
            "--fused-snapshots-db", str(fused), "--code-head", HEAD,
            "--max-cycles", "1",
        ])


def test_duration_auto_stop_is_independent_and_bounded(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    timer = {"value": 0.0}

    def monotonic():
        return timer["value"]

    def sleep(seconds):
        timer["value"] += seconds

    capture = ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(1),
        monotonic=monotonic, sleep=sleep,
    )
    capture.start()
    report = capture.run(duration_seconds=2, cycle_interval_seconds=1)
    assert capture.state.cycle == 2
    assert report["clean_shutdown"] is True
    capture.close()


def test_execution_capability_preflight_fails_before_root_creation(tmp_path, monkeypatch):
    import m3m3.campaign.prospective_evidence_capture_v1 as capture_module

    decision_root, _, fused, _ = _sources(tmp_path)
    root = tmp_path / "capture"
    monkeypatch.setattr(capture_module, "EXECUTION_ENABLED", True)
    capture = ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused), allow_test_root=True,
    )
    with pytest.raises(RuntimeError, match="FORBIDDEN_EXECUTION_CAPABILITY"):
        capture.start()
    assert not root.exists()


def test_capture_module_has_no_feedback_or_execution_imports():
    source = Path(
        "src/m3m3/campaign/prospective_evidence_capture_v1.py"
    ).read_text(encoding="utf-8")
    imports = {
        node.module or ""
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.ImportFrom)
    }
    forbidden = {
        "m3m3.decision.signal_fusion_v1", "m3m3.decision.decision_policy_v1",
        "m3m3.decision.risk_policy_v1", "m3m3.campaign.wallet_rpc_admission_v1",
    }
    assert imports.isdisjoint(forbidden)
    lowered = source.lower()
    assert "sendtransaction" not in lowered
    assert "private_key" not in lowered
    assert "transaction submit" not in lowered


def test_outcome_reader_exposes_append_order_without_mutation(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0])
    root = tmp_path / "capture"
    with ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused), allow_test_root=True,
        clock=lambda: _at(500),
    ) as capture:
        capture.cycle(boundary_utc=_at(500))
    with OutcomeObservationReaderV1(root / "outcomes" / "state" / "outcomes.sqlite3") as reader:
        values = reader.observations()
        assert len(values) == 1
        assert values[0].status is OutcomeObservationStatusV1.COMPLETE


def test_disabled_dataset_builds_never_build_even_when_forced(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    _snapshot(fused, token=TOKENS[0], seconds=300, price=12)
    config = replace(
        _config(decision_root, fused, immutable=False), dataset_builds_enabled=False,
    )
    capture = ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config,
        allow_test_root=True, clock=lambda: _at(500),
    )
    capture.start()
    try:
        assert capture.cycle(boundary_utc=_at(421))["dataset_rebuilt"] is False
        assert capture.cycle(boundary_utc=_at(510), force_dataset=True)["dataset_rebuilt"] is False
        assert capture.state.dataset_builds() == ()
    finally:
        capture.close()


def _count_decoded_ledger_rows(monkeypatch):
    """Count ledger rows decoded through the shared query surface."""
    from m3m3.storage import shadow_decision_ledger_v1 as ledger_module

    decoded = []
    real_entry = ledger_module._ShadowDecisionLedgerQueriesV1._entry

    def counting_entry(row):
        decoded.append(int(row["sequence"]))
        return real_entry(row)

    monkeypatch.setattr(
        ledger_module._ShadowDecisionLedgerQueriesV1, "_entry",
        staticmethod(counting_entry),
    )
    return decoded


def test_discovery_continues_after_outcomes_recorded_exhaust_old_pending_count(tmp_path):
    # 8 pending slots / 4 horizons = 2 decisions of scheduler capacity.  With
    # dataset builds disabled (as in campaigns) tasks stay OUTCOME_RECORDED, so
    # counting them as pending used to stop discovery forever after 2 decisions.
    horizons = (300, 600, 1800, 3600)
    decision_root, _, fused, _ = _sources(tmp_path, decisions=6)
    _complete_series(fused, TOKENS[0], horizons)
    config = replace(
        _config(decision_root, fused, horizons=horizons, max_pending=8),
        dataset_builds_enabled=False,
    )
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config,
        allow_test_root=True, clock=lambda: _at(4000),
    ) as capture:
        cursors = []
        for _ in range(3):
            capture.cycle(boundary_utc=_at(4000))
            cursors.append(capture.state.cursor_sequence)
        assert cursors == [2, 4, 6]
        counts = Counter(task.state for task in capture.state.tasks())
        assert counts == {ProspectiveCaptureStateV1.OUTCOME_RECORDED: 24}
        # The shared property keeps counting recorded outcomes; the scheduler
        # capacity view does not.
        assert capture.state.pending_count == 24
        assert capture.state.scheduler_pending_count == 0
        assert capture.state.stats(boundary_utc=_at(4000))["scheduler_backlog"] == 24


def test_scheduler_pending_count_excludes_only_outcome_recorded(tmp_path):
    decision_root, _, fused, _ = _sources(tmp_path, decisions=1)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture",
        config=_config(decision_root, fused, horizons=(300, 600)),
        allow_test_root=True, clock=lambda: _at(1),
    ) as capture:
        capture.cycle(boundary_utc=_at(1))
        first, second = capture.state.tasks()
        assert capture.state.scheduler_pending_count == 2
        capture.state.set_state(
            first.task_id, ProspectiveCaptureStateV1.OUTCOME_RECORDED,
            now_utc=_at(2), reason_code="TEST",
        )
        assert capture.state.pending_count == 2
        assert capture.state.scheduler_pending_count == 1


def test_discover_reads_only_a_bounded_page_and_never_the_full_ledger(
    tmp_path, monkeypatch,
):
    from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1

    decision_root, _, fused, _ = _sources(tmp_path, decisions=12)
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture",
        config=_config(decision_root, fused, max_decisions=3),
        allow_test_root=True, clock=lambda: _at(1),
    ) as capture:
        def forbidden(self):
            raise AssertionError("_discover must not load the whole ledger")

        monkeypatch.setattr(ShadowDecisionLedgerReaderV1, "entries", forbidden)
        decoded = _count_decoded_ledger_rows(monkeypatch)
        seen = []
        for expected_cursor in (3, 6, 9, 12, 12):
            decoded.clear()
            decisions, _ = capture._discover(_at(1))
            seen.append((len(decoded), decisions))
            assert capture.state.cursor_sequence == expected_cursor
        assert [rows for rows, _ in seen] == [3, 3, 3, 3, 0]
        assert [count for _, count in seen] == [3, 3, 3, 3, 0]


def test_discover_rows_read_per_cycle_do_not_grow_with_ledger_size(
    tmp_path, monkeypatch,
):
    from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1

    fresh_rows = 4
    measured = {}
    for prior in (50, 1000):
        base = tmp_path / f"prior-{prior}"
        base.mkdir()
        decision_root, ledger_path, fused, _ = _sources(
            base, decisions=prior + fresh_rows,
        )
        config = _config(
            decision_root, fused, max_pending=100_000, max_decisions=fresh_rows,
        )
        with ProspectiveEvidenceCaptureV1(
            root=base / "capture", config=config,
            allow_test_root=True, clock=lambda: _at(1),
        ) as capture:
            with ShadowDecisionLedgerReaderV1(ledger_path) as reader:
                for entry in reader.entries_page_after(0, prior):
                    capture.state.discover_entry(
                        entry, policy=config.capture_policy, now_utc=_at(1),
                    )
            assert capture.state.cursor_sequence == prior
            decoded = _count_decoded_ledger_rows(monkeypatch)
            decisions, _ = capture._discover(_at(2))
            measured[prior] = (len(decoded), decisions)
            monkeypatch.undo()
    assert measured[50] == measured[1000] == (fresh_rows, fresh_rows)


# --- E2 items 2-3: bounded start-up checks, full validation at close ---
from m3m3.storage.outcome_observation_v1 import (
    BOUNDED_CONSISTENCY_TAIL_V1,
    OutcomeObservationStoreV1,
)

_HORIZONS_E2 = (300, 600, 1800, 3600)


def _capture_with_observations(tmp_path):
    decision_root, ledger_path, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0], _HORIZONS_E2)
    root = tmp_path / "capture"
    config = _config(decision_root, fused, horizons=_HORIZONS_E2)
    with ProspectiveEvidenceCaptureV1(
        root=root, config=config, allow_test_root=True, clock=lambda: _at(4000),
    ) as capture:
        capture.cycle(boundary_utc=_at(4000))
        assert len(capture.outcomes.observations()) == 4
        outcome_db = capture.paths.outcome_db
    return root, config, outcome_db, ledger_path


def _mutate_outcomes(outcome_db, *statements):
    connection = sqlite3.connect(outcome_db)
    connection.execute("DROP TRIGGER IF EXISTS outcome_observation_no_update")
    connection.execute("DROP TRIGGER IF EXISTS outcome_observation_no_delete")
    for sql in statements:
        connection.execute(sql)
    connection.commit()
    connection.close()


def _restart(root, config):
    return ProspectiveEvidenceCaptureV1(
        root=root, config=config, allow_test_root=True, clock=lambda: _at(4000),
    )


def test_bounded_tail_constant_is_256():
    assert BOUNDED_CONSISTENCY_TAIL_V1 == 256


def test_start_never_deserializes_every_observation(tmp_path, monkeypatch):
    root, config, _db, _ledger = _capture_with_observations(tmp_path)
    full = []
    real = OutcomeObservationStoreV1.observations
    monkeypatch.setattr(
        OutcomeObservationStoreV1, "observations",
        lambda self: full.append(1) or real(self),
    )
    capture = _restart(root, config)
    capture.start()
    capture.close(clean_shutdown=True, verify_sources=False)
    assert full == []


def test_start_rejects_a_corrupt_last_observation(tmp_path):
    root, config, outcome_db, _ledger = _capture_with_observations(tmp_path)
    _mutate_outcomes(
        outcome_db,
        "UPDATE outcome_observation_v1 SET observation_hash='bad' "
        "WHERE sequence=(SELECT MAX(sequence) FROM outcome_observation_v1)",
    )
    with pytest.raises(ValueError, match="row/payload mismatch"):
        _restart(root, config).start()


@pytest.mark.parametrize("statement", [
    "DELETE FROM outcome_observation_v1 WHERE sequence=2",   # interior gap
    "DELETE FROM outcome_observation_v1 WHERE sequence=1",   # first row gone
])
def test_start_rejects_a_sequence_gap(tmp_path, statement):
    root, config, outcome_db, _ledger = _capture_with_observations(tmp_path)
    _mutate_outcomes(outcome_db, statement)
    with pytest.raises(ValueError, match="not contiguous"):
        _restart(root, config).start()


def test_corrupt_early_row_is_missed_at_start_but_caught_by_the_close_path(
    tmp_path, monkeypatch,
):
    root, config, outcome_db, _ledger = _capture_with_observations(tmp_path)
    _mutate_outcomes(
        outcome_db,
        "UPDATE outcome_observation_v1 SET observation_hash='bad' WHERE sequence=1",
    )
    real = OutcomeObservationStoreV1.verify_bounded_consistency
    # A tail smaller than the store models a long run with an old corrupt row.
    monkeypatch.setattr(
        OutcomeObservationStoreV1, "verify_bounded_consistency",
        lambda self: real(self, tail=2),
    )
    capture = _restart(root, config)
    capture.start()  # accepted limitation: not detected here
    with pytest.raises(ValueError, match="row/payload mismatch"):
        capture.final_report(clean_shutdown=True)  # full validation at close
    capture.close(clean_shutdown=False, verify_sources=False)


def test_capture_start_uses_the_persisted_ledger_anchor(tmp_path, monkeypatch):
    from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1

    decision_root, _ledger_path, fused, _ = _sources(tmp_path)
    calls = []
    real = ShadowDecisionLedgerReaderV1.verify_from_persisted_anchor
    monkeypatch.setattr(
        ShadowDecisionLedgerReaderV1, "verify_from_persisted_anchor",
        lambda self: calls.append(1) or real(self),
    )
    capture = ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=_config(decision_root, fused),
        allow_test_root=True, clock=lambda: _at(1),
    )
    capture.start()
    capture.close(clean_shutdown=True, verify_sources=False)
    assert calls == [1]


def test_capture_start_rejects_a_tampered_ledger_row_after_the_anchor(tmp_path):
    decision_root, ledger_path, fused, _ = _sources(tmp_path, decisions=3)
    connection = sqlite3.connect(ledger_path)
    connection.execute("DROP TRIGGER sdl_no_update")
    anchor = connection.execute(
        "SELECT ledger_entry_id,entry_hash FROM shadow_decision_ledger_v1 WHERE sequence=2"
    ).fetchone()
    connection.execute("DELETE FROM shadow_decision_ledger_verified_v1")
    connection.execute(
        "INSERT INTO shadow_decision_ledger_verified_v1 VALUES(1,2,?,?,'2026-01-01T00:00:00Z')",
        anchor)
    connection.execute(
        "UPDATE shadow_decision_ledger_v1 SET evaluation_id='tampered' WHERE sequence=3")
    connection.commit(); connection.close()
    with pytest.raises(ValueError, match="DECISION_LEDGER_INVALID"):
        ProspectiveEvidenceCaptureV1(
            root=tmp_path / "capture", config=_config(decision_root, fused),
            allow_test_root=True,
        ).start()


@pytest.mark.parametrize("abort_after_checks", range(1, 9))
def test_cycle_should_abort_stops_between_phases_without_payload(
    tmp_path, monkeypatch, abort_after_checks,
):
    """The real capture checks ``should_abort`` between phases and stops there."""
    decision_root, _, fused, _ = _sources(tmp_path)
    _complete_series(fused, TOKENS[0], _HORIZONS_E2)
    config = _config(decision_root, fused, horizons=_HORIZONS_E2)
    phases: list[str] = []
    with ProspectiveEvidenceCaptureV1(
        root=tmp_path / "capture", config=config, allow_test_root=True,
        clock=lambda: _at(4000),
    ) as capture:
        for name in ("_discover", "_reconcile_committed_outcomes",
                     "_refresh_waiting_states", "_requeue_late_evidence",
                     "_process_ready", "_build_dataset"):
            original = getattr(capture, name)

            def spy(*args, _name=name, _original=original, **kwargs):
                phases.append(_name)
                return _original(*args, **kwargs)

            monkeypatch.setattr(capture, name, spy)
        checks = {"n": 0}

        def should_abort() -> bool:
            checks["n"] += 1
            return checks["n"] >= abort_after_checks

        with pytest.raises(RuntimeError, match="CAPTURE_CYCLE_ABORTED"):
            capture.cycle(boundary_utc=_at(4000), should_abort=should_abort)
        # One phase runs per check that said "continue"; none after the abort.
        # Checks 7 and 8 follow the last spied phase (_build_dataset).
        assert len(phases) == min(abort_after_checks - 1, 6)
