"""B2: the per-cycle evidence report.json never replays the evidence store."""
from __future__ import annotations

import json

import pytest

import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, ProspectiveCalibrationCampaignV1,
)
from m3m3.events.feature_evidence_v1 import COMPONENTS, FeatureEvidenceSnapshotV1
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1

T0, T1 = "2026-11-01T00:00:00Z", "2026-11-01T00:01:00Z"


def _snapshot(acquisition: int, component: str, availability: str, tag: str = "a"):
    return FeatureEvidenceSnapshotV1(
        component_name=component, chain="solana", network="mainnet",
        token_address=f"TOKEN{acquisition}", evaluated_at_utc=T1, observed_at_utc=T0,
        materialized_at_utc=T1, source_cutoff_utc=T0, source="fixture",
        provider="fixture", source_identity=f"source:{acquisition}:{tag}",
        availability=availability, quality=0.5,
        normalized_feature_values={"n": acquisition}, raw_evidence_references=("raw:1",),
        reason_codes=("X",), acquisition_id=f"acq:{acquisition}",
    )


def _populate(store: FeatureEvidenceStoreV1) -> None:
    for acquisition in range(4):
        store.append_plan(
            acquisition_id=f"acq:{acquisition}", created_at_utc=T0, trigger_reason="t",
            queue_ordinal=acquisition, policy_digest="p", plan={"n": acquisition},
        )
        for index, component in enumerate(sorted(COMPONENTS)):
            if acquisition == 3 and index == 0:
                store.append(_snapshot(acquisition, component, "PENDING"))  # unresolved
                continue
            store.append(_snapshot(acquisition, component, "AVAILABLE" if index % 2 else "PARTIAL"))
    store.append_provider_health("gecko", T0, {"provider": "gecko", "health": {"failures": 1}})
    store.append_provider_health("gecko", T1, {"provider": "gecko", "health": {"failures": 2}})
    store.append_provider_health("rpc", T0, {"provider": "rpc", "health": {"failures": 0}})


@pytest.fixture
def store(tmp_path):
    with FeatureEvidenceStoreV1(tmp_path / "feature-evidence.sqlite3") as value:
        _populate(value)
        yield value


def test_light_summary_and_plan_count_equal_the_full_values(store):
    full = store.summary()
    light = store.summary_light()
    assert light == {"counts": full["counts"], "providers": full["providers"]}
    assert full["acquisition"]["status"] == "MISMATCH"  # pinned: store is non-trivial
    assert store.plan_count() == len(store.plans()) == 4
    assert list(full) == ["counts", "providers", "acquisition"]  # key order unchanged
    assert [p["health"]["failures"] for p in light["providers"]] == [2, 0]


def test_light_summary_never_decodes_snapshots(store, monkeypatch):
    def forbidden(*_a, **_k):
        raise AssertionError("replay/snapshots/plans called on the per-cycle path")

    monkeypatch.setattr(store, "replay", forbidden)
    monkeypatch.setattr(store, "snapshots", forbidden)
    monkeypatch.setattr(store, "plans", forbidden)
    assert store.summary_light()["counts"]
    assert store.plan_count() == 4


def test_light_summary_only_scans_new_rows_and_rebuilds_on_reopen(store):
    before = store.summary_light()
    assert store.plan_count() == 4
    first_head = store._summary_snapshot_head
    first_health = store._summary_health_head
    queries = []
    store._connection.set_trace_callback(queries.append)
    snapshot = _snapshot(9, "holder", "AVAILABLE")
    store.append(snapshot)
    store.append(snapshot)
    # Latest means insertion order even when the new sample is backdated.
    store.append_provider_health("gecko", T0, {"provider": "gecko", "health": {"failures": 3}})
    store.append_plan(acquisition_id="acq:9", created_at_utc=T1, trigger_reason="t",
                      queue_ordinal=9, policy_digest="p", plan={"n": 9})
    after = store.summary_light()
    assert store.plan_count() == 5
    assert after["counts"]["holder"]["AVAILABLE"] == before["counts"]["holder"].get("AVAILABLE", 0) + 1
    assert after["providers"][0]["health"]["failures"] == 3
    assert any(f"WHERE rowid>{first_head}" in query for query in queries)
    assert any(f"WHERE sequence>{first_health}" in query for query in queries)
    with FeatureEvidenceStoreV1(store.path) as reopened:
        assert reopened.plan_count() == 5
        assert reopened.summary_light() == after


class _Acquirer:
    gate = type("Gate", (), {"policy_digest": "gate"})()
    scheduler_stats = {"queued": 1}
    solana_rpc = gmgn = None

    def acquire(self, candidates):
        return ()


class _Bridge:
    def process_cycle(self, *, evaluated_at_utc, receipt_clock=None):
        return {}


def _campaign(tmp_path, evidence):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.feature_root.mkdir(parents=True)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.runtimes, instance.capture_workers = {}, {}
    instance._fused_loader = type("Loader", (), {"load": lambda self: ()})()
    instance.acquirer, instance.evidence_store = _Acquirer(), evidence
    instance.bridges = {"solana": _Bridge(), "robinhood": _Bridge()}
    return instance


def _report(campaign):
    return json.loads((campaign.paths.feature_root / "report.json").read_text(encoding="utf-8"))


def test_per_cycle_report_equals_full_fields_and_carries_acquisition(tmp_path, store, monkeypatch):
    campaign = _campaign(tmp_path, store)
    campaign._pipeline_cycle(full_report=True)  # as _open_pipeline does
    first = _report(campaign)
    assert first["acquisition_report_mode"] == "FULL"
    full = store.summary()
    assert first["processed_source_identities"] == 4
    assert first["counts"] == full["counts"] and first["providers"] == full["providers"]
    assert first["acquisition"] == full["acquisition"]

    # A new snapshot arrives; the per-cycle report must not replay.
    store.append_plan(acquisition_id="acq:9", created_at_utc=T1, trigger_reason="t",
                      queue_ordinal=9, policy_digest="p", plan={"n": 9})
    store.append(_snapshot(9, "holder", "AVAILABLE"))

    def forbidden(*_a, **_k):
        raise AssertionError("per-cycle path replayed the store")

    monkeypatch.setattr(store, "replay", forbidden)
    monkeypatch.setattr(store, "snapshots", forbidden)
    monkeypatch.setattr(store, "plans", forbidden)
    campaign._pipeline_cycle()
    light = _report(campaign)
    assert light["acquisition_report_mode"] == "CARRIED_FROM_LAST_FULL"
    assert light["acquisition"] == first["acquisition"]
    assert light["acquisition_as_of_utc"] == first["acquisition_as_of_utc"]
    assert light["processed_source_identities"] == 5          # live, exact
    assert light["counts"]["holder"] != first["counts"]["holder"]  # live, exact
    assert set(light) == set(first)  # identical field set

    monkeypatch.undo()
    campaign._refresh_full_evidence_report()  # checkpoint / finalization path
    refreshed = _report(campaign)
    assert refreshed["acquisition_report_mode"] == "FULL"
    assert refreshed["acquisition"] == store.summary()["acquisition"]
    assert refreshed["acquisition"]["acquisition_count"] == 5
    assert refreshed["acquisition_as_of_utc"] >= first["acquisition_as_of_utc"]


def test_checkpoint_refresh_runs_the_full_summary(tmp_path, store, monkeypatch):
    campaign = _campaign(tmp_path, store)
    calls = []
    real = store.summary
    monkeypatch.setattr(store, "summary", lambda: calls.append("full") or real())
    campaign._pipeline_cycle(full_report=True)
    campaign._pipeline_cycle()
    campaign._pipeline_cycle()
    assert calls == ["full"]
    campaign._refresh_full_evidence_report()
    assert calls == ["full", "full"]


def test_a_cycle_without_a_cache_computes_the_full_report_once(tmp_path, store):
    campaign = _campaign(tmp_path, store)
    campaign._pipeline_cycle()
    assert _report(campaign)["acquisition_report_mode"] == "FULL"
    campaign._pipeline_cycle()
    assert _report(campaign)["acquisition_report_mode"] == "CARRIED_FROM_LAST_FULL"


def test_refresh_without_an_open_store_is_a_no_op(tmp_path):
    campaign = _campaign(tmp_path, None)
    campaign._refresh_full_evidence_report()
    assert not (campaign.paths.feature_root / "report.json").exists()
    assert campaign_module  # module import used for patch parity


def test_finalization_refreshes_the_full_report_after_the_final_checkpoint(tmp_path):
    from test_prospective_calibration_campaign_v1 import _finalization_campaign

    campaign, _paths = _finalization_campaign(tmp_path)
    order: list[str] = []
    final = {
        "durable_counts": {"feature_snapshots_pending": "UNKNOWN"},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
    }
    campaign._drain_pipeline = lambda **_: order.append("drain") or {}
    campaign._checkpoint = lambda **_: order.append("checkpoint") or final
    campaign._refresh_full_evidence_report = lambda: order.append("refresh")
    with pytest.raises(RuntimeError, match="PENDING_EVIDENCE_UNMEASURABLE"):
        campaign._run_finalization([])
    assert order == ["drain", "checkpoint", "refresh"]
