"""Fixture-only requests through the real campaign, capture and replay paths."""

from contextlib import closing
from decimal import Decimal
import socket

import pytest

from m3m3.campaign import durable_decision_intake_bridge_v1 as intake
from m3m3.campaign import campaign_reassessment_v2 as reassessment
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import prospective_evidence_capture_v1 as capture
from m3m3.campaign import shadow_decision_runtime_v1 as runtime
from m3m3.campaign.calibration_dataset_builder_v1 import (
    CalibrationDatasetBuildConfigV1, build_calibration_dataset_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import WATCH_SOURCE_V1, OutcomeReplayStatusV1
from m3m3.decision.outcome_observation_v1 import FusedMarketEvidenceReaderV1, replay_decision_outcome_v1
from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionTriggerV1
from m3m3.market_watch.admitted_v1 import (
    FIXTURE_PROVIDER, AdmittedTokenWatchPolicyV1, WatchedPriceV1,
)
from m3m3.storage.admitted_watch_price_v1 import AdmittedWatchPriceReaderV1
from m3m3.storage.outcome_observation_v1 import OutcomeObservationReaderV1
from tests.unit.test_prospective_evidence_capture_v1 import HEAD, _at, _snapshot
from tests.unit.test_signal_expiry_v1 import _record


SOL = "1" * 31 + "2"
EVM = "0x" + "a" * 40


class FixturePrices:
    provider_id = FIXTURE_PROVIDER

    def __init__(self, read_clock):
        self.read_clock = read_clock
        self.calls = []
        self.before_return = lambda: None

    def fetch_prices(self, *, tokens):
        self.calls.append(tokens)
        source_time = self.read_clock()
        self.before_return()
        return tuple(WatchedPriceV1(token, source_time, Decimal("12.5"), "b" * 64) for token in tokens)


def test_campaign_watches_admitted_tokens_without_new_decisions(tmp_path, monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("live network access in fixture test")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    for module in (campaign, intake, capture, runtime):
        monkeypatch.setattr(module, "_repo_root", lambda: tmp_path)
    clock = [_at(0)]
    monkeypatch.setattr(campaign, "utc_now", lambda: clock[0])
    policy = campaign.CampaignPolicyV1(
        duration_seconds=3600, gmgn_mode="disabled",
        signal_validity_seconds=10, max_runtime_queued_triggers=2,
        admitted_token_watch=AdmittedTokenWatchPolicyV1(60, 10, 10, 2, 6, 60),
    )
    paths = campaign.create_campaign_v1("admitted-watch", policy, repository_root=tmp_path,
                                        created_at_utc=_at(0), code_head=HEAD)
    assert "admitted_token_watch" not in campaign.CampaignPolicyV1().to_dict()
    assert campaign._policy_from_contract(campaign._read_json(paths.contract)) == policy
    with pytest.raises(ValueError, match="FIXTURE_PROVIDER_REQUIRED"):
        campaign.ProspectiveCalibrationCampaignV1(paths).run()
    with pytest.raises(ValueError, match="excluded from calibration builds"):
        campaign.CampaignPolicyV1(in_campaign_dataset_builds=True, admitted_token_watch=policy.admitted_token_watch)
    paths.market_root.mkdir(parents=True)
    for chain, token in zip(campaign.CHAINS, (SOL, EVM), strict=True):
        _snapshot(paths.market_db, token=token, seconds=0, price=10, chain=chain)

    class IdleEvidence:
        def __init__(self, **kwargs):
            pass

        def acquire(self, candidates):
            return []

    monkeypatch.setattr(campaign, "LiveFeatureEvidenceAcquirerV1", IdleEvidence)
    monkeypatch.setattr(campaign, "SolanaTokenEvidenceClientV1", lambda **kwargs: None)
    provider = FixturePrices(lambda: clock[0])
    manager = campaign.ProspectiveCalibrationCampaignV1(paths, watch_provider=provider)
    monkeypatch.setattr(manager, "_write_evidence_report", lambda **kwargs: None)
    open_capture = manager._open_capture_worker
    monkeypatch.setattr(manager, "_open_capture_worker",
                        lambda chain, **_: open_capture(chain, periodic=False, timeout_seconds=10))
    try:
        manager._open_pipeline()
        assert {chain: machine.ledger.entries_total for chain, machine in manager.runtimes.items()} == {
            "solana": 2, "robinhood": 2,
        }
        for worker in manager.capture_workers.values():
            worker.hold(timeout_seconds=10)
            worker.sync(boundary_utc=clock[0], timeout_seconds=10)

        for index in range(3):
            trigger = ShadowDecisionTriggerV1.create(
                chain="robinhood", network="mainnet", token_address=f"0x{index + 1:040x}",
                trigger_kind="MARKET_SNAPSHOT", trigger_identity=f"filtered-{index}",
                evaluated_at_utc=_at(20), durable_order=index + 3, source_digest="c" * 64,
            )
            _record(manager.bridges["robinhood"].state, trigger)
        clock[0] = _at(299)
        cycle = manager._pipeline_cycle()
        assert cycle["admitted_token_watch"]["due_tokens"] == 0
        assert cycle["runtimes"]["robinhood"]["states"] == {
            "LEDGER_COMMITTED": 2, "EXPIRED": 2, "NOT_ADMITTED_LOAD": 1,
        }
        clock[0] = _at(300)
        first = manager._pipeline_cycle()["admitted_token_watch"]
        assert first["due_tokens"] == 2 and first["budget_unserved_tokens"] == 1
        assert first["covered_horizons_60s"] == 2
        assert first["requested_tokens"] == 1
        clock[0] = _at(307)
        assert manager._pipeline_cycle()["admitted_token_watch"]["selection_blocked_by"] == "PACING"
        clock[0] = _at(308)
        assert manager._pipeline_cycle()["admitted_token_watch"]["covered_horizons_60s"] == 4
        assert [(batch[0].chain, batch[0].address) for batch in provider.calls] == [
            ("robinhood", EVM), ("solana", SOL),
        ]

        for chain, worker in manager.capture_workers.items():
            captured = worker.sync(boundary_utc=clock[0], timeout_seconds=10)
            assert captured["outcomes_recorded_this_cycle"] == 2
            outcome_path = capture.ProspectiveCapturePathsV1.from_root(paths.prospective_root(chain)).outcome_db
            with closing(OutcomeObservationReaderV1(outcome_path)) as outcomes:
                observed = outcomes.observations()
            assert len(observed) == 2 and len({outcome.target.evidence_id for outcome in observed}) == 1
            ledger = manager.runtimes[chain].ledger
            assert ledger.entries_total == 2
            with FusedMarketEvidenceReaderV1(paths.market_db) as evidence, AdmittedWatchPriceReaderV1(
                paths.feature_root / "feature-evidence.sqlite3",
            ) as prices:
                assert evidence.snapshot_head == 2
                for outcome in observed:
                    assert outcome.status.value == "PARTIAL"
                    assert outcome.target.source_name == WATCH_SOURCE_V1
                    assert outcome.target.price_usd == Decimal("12.5") and outcome.price_ratio == Decimal("0.25")
                    assert outcome.reference.observed_at_utc == _at(0)
                    replay = replay_decision_outcome_v1(
                        outcome, ledger.get_by_entry_id(outcome.ledger_entry_id),
                        evidence=evidence, watch_evidence=prices,
                        policy=capture.ProspectiveCaptureConfigV1(
                            paths.runtime_root(chain), paths.market_db, HEAD, policy.capture_policy,
                            dataset_builds_enabled=False, watch_price_db=prices.path,
                        ).outcome_policy,
                    )
                    assert replay.status is OutcomeReplayStatusV1.MATCH

        clock[0] = _at(600)
        provider.before_return = lambda: campaign._atomic_json(paths.stop_request, {})
        discarded = manager._pipeline_cycle()["admitted_token_watch"]
        assert discarded["last_request"]["status"] == "DISCARDED"
        assert discarded["covered_horizons_120s"] == 4
        assert discarded["last_request"]["details"] is None
        frozen = manager._write_admitted_watch_report(freeze=True)
        assert frozen["selection_blocked_by"] == "FROZEN"
        assert frozen["outstanding_horizons"] == 4
        assert frozen["budget_unserved_horizons"] == 2
        assert len(provider.calls) == 3
        assert campaign._read_json(paths.admitted_watch_report) == frozen
    finally:
        manager._close_pipeline(clean=False)
    with pytest.raises(ValueError, match="fixture watch outcomes are excluded"):
        build_calibration_dataset_v1(CalibrationDatasetBuildConfigV1(
            paths.runtime_root("solana"), paths.prospective_root("solana") / "outcomes",
            tmp_path / "fixture-dataset", HEAD, clock[0],
        ), allow_test_root=True)
    monkeypatch.setattr(reassessment, "campaign_status_v1", lambda paths: {"state": "CLOSED"})
    with pytest.raises(ValueError, match="excluded from calibration reassessment"):
        reassessment.reassess_campaign_v2(paths)
