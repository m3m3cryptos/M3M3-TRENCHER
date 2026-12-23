from dataclasses import replace
from decimal import Decimal, localcontext
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from m3m3.campaign.offline_replay_v1 import offline_replay_campaign_v1
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1,
    CampaignPolicyV1,
    ProspectiveCalibrationCampaignV1,
    _policy_from_contract,
    campaign_contract_v1,
    create_campaign_v1,
)
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1, UnknownRunIdError
from m3m3.decision.evidence_provenance_contract_v1 import (
    EVIDENCE_PROVENANCE_KEY,
    EVIDENCE_PROVENANCE_VERSION_V1,
    DecisionInputManifestV1,
    DecisionInputSelectionV1,
    EvidenceBoundaryV1,
    EvidenceContentSchemaV1,
    EvidenceHistoryV1,
    EvidenceKindV1,
    EvidenceObservationV1,
    EvidenceQuantityV1,
    EvidenceStreamPositionV1,
    EvidenceStreamV1,
    EvidenceTimeV1,
    SourceKeyV1,
    evidence_provenance_version_v1,
    source_read_id_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest


T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-01T00:00:01.000000Z"
T2 = "2026-01-01T00:00:02.000000Z"
PRICE = EvidenceContentSchemaV1(EvidenceKindV1.STATE, "price", 1, frozenset({"price", "sequence", "missing"}))
SOURCE = SourceKeyV1("SOLANA:mainnet", " Mainnet ", "token", "MintAbC", "rpc", "getMint", "price", 1)
STREAM = EvidenceStreamV1("features", "price")


def _boundary(at, sequence, basis="publication"):
    return EvidenceBoundaryV1(EvidenceTimeV1(at, basis), (EvidenceStreamPositionV1(STREAM, sequence),))


def _golden():
    payload = {"sequence": [10, True, None, "1"], "price": EvidenceQuantityV1(Decimal("1.2500"), "USD")}
    observed = EvidenceTimeV1("2026-01-01T01:00:00+01:00", "response_capture")
    observation = EvidenceObservationV1(
        SOURCE, "read:4", PRICE.digest(payload), observed, source_position=42, commitment="finalized",
    )
    available = _boundary(T1, 7)
    history = EvidenceHistoryV1(STREAM, observation, available)
    manifest = DecisionInputManifestV1(
        "evaluation:8", available, (DecisionInputSelectionV1("price", (history.reference("price"),)),),
    )
    return [
        PRICE.encode(payload).decode("ascii"), PRICE.digest(payload), SOURCE.source_key,
        observation.observation_id, history.history_id, manifest.manifest_digest,
    ]


def test_provenance_goldens_across_process_restarts():
    golden = [
        '{"content":{"price":{"$quantity":[125e-2,"USD"]},"sequence":[1e1,true,null,"1"]},'
        '"fact":"price","fact_version":1,"kind":"state","version":"m3m3-evidence-provenance/v1"}',
        "cbb55f6a06437351931a96309d4e4efedae5693c3b2879b134f9743e23cd9ca6",
        "9f89daba14db95758ebac5483165d2d34338407d50f12d5c99926d668540f67a",
        "d539f112f4d5a3e68e5231626979eb88b7ed760b7df3fac97e358552f818bc5d",
        "3b68bd28bd1dfafb03d7b8ec055eeecdd2daf2f060199431a15f360017040c36",
        "6237ac06dcf896b6893b550aad7bd84fdfbf50d95b668ee5bb86263990b88f44",
    ]
    test_file = Path(__file__).resolve()
    for seed in ("17", "91"):
        result = subprocess.check_output(
            [sys.executable, "-c",
             "import json, runpy, sys; print(json.dumps(runpy.run_path(sys.argv[1])['_golden']()))",
             str(test_file)],
            env={**os.environ, "PYTHONHASHSEED": seed, "PYTHONPATH": str(test_file.parents[2] / "src")},
            timeout=20,
        )
        assert json.loads(result) == golden


def test_source_key_isolates_scope_and_preserves_chain_address_rules():
    assert SOURCE == replace(SOURCE, chain="sol")
    for change in (
        {"entity_id": "Mintabc"}, {"network": "devnet"}, {"entity_scope": "creator"},
        {"authority": "another-rpc"}, {"dataset": "getSupply"}, {"fact": "supply"}, {"fact_version": 2},
    ):
        assert SOURCE.source_key != replace(SOURCE, **change).source_key
    evm = replace(SOURCE, chain="robinhood", entity_id="0x" + "aB" * 20)
    assert evm == replace(evm, chain="ROBINHOOD:mainnet", entity_id="0X" + "AB" * 20)
    assert evm == replace(evm, entity_scope="TOKEN", entity_id="0X" + "AB" * 20)
    assert evm != replace(evm, chain="eth")
    assert evm.source_key != replace(evm, chain="sol").source_key
    with pytest.raises(ValueError, match="20-byte hex"):
        replace(evm, entity_id="0x1234")
    with pytest.raises(ValueError, match="conflicts with network"):
        replace(SOURCE, chain="solana:devnet")
    for name in ("authority", "dataset"):
        for url in ("https://secret@rpc.example/getMint", "rpc.example"):
            with pytest.raises(ValueError, match="logical identifier"):
                replace(SOURCE, **{name: url})


def test_unicode_scalar_policy_for_values_and_keys():
    assert PRICE.digest({"price": "\u00e9"}) != PRICE.digest({"price": "e\u0301"})
    assert PRICE.encode({"price": {"\U00010000": 1, "\ue000": 2}}).index(b"\\ue000") < (
        PRICE.encode({"price": {"\U00010000": 1, "\ue000": 2}}).index(b"\\ud800")
    )
    for surrogate in ("\ud800", "\ud800\udc00"):
        for value in (surrogate, {surrogate: 1, "\U00010000": 2}):
            with pytest.raises(ValueError, match="Unicode scalar"):
                PRICE.digest({"price": value})


def test_canonical_numbers_units_null_and_array_order():
    def price(value, unit="USD"):
        return PRICE.digest({"price": EvidenceQuantityV1(value, unit)})

    assert price(1) == price(1.0) == price(Decimal("100e-2"))
    assert price(0) == price(-0.0) == price(Decimal("-0E+20"))
    precise = Decimal("-1234567890123456789.10000")
    with localcontext() as ctx:
        ctx.prec = 2
        assert price(precise) == price(Decimal("-1234567890123456789.1"))
        assert price(precise) != price(Decimal("-1234567890123456789.2"))
    assert price(1.25) != price(1.25, "EUR")
    assert price(1) != PRICE.digest({"price": 1})
    assert PRICE.digest({"price": 1}) != PRICE.digest({"price": "1"})
    assert PRICE.digest({"price": 1}) != PRICE.digest({"price": True})
    assert PRICE.digest({}) != PRICE.digest({"missing": None})
    assert PRICE.digest({"sequence": [1, 2]}) != PRICE.digest({"sequence": [2, 1]})
    assert PRICE.digest({"sequence": [1], "missing": None}) == PRICE.digest({"missing": None, "sequence": (1,)})
    assert replace(PRICE, fact_version=2).digest({}) != PRICE.digest({})
    assert replace(PRICE, kind=EvidenceKindV1.PROJECTION).digest({}) != PRICE.digest({})
    with pytest.raises(ValueError, match="finite"):
        price(Decimal("NaN"))
    with pytest.raises(ValueError, match="reserve"):
        PRICE.encode({"price": {"$quantity": [1, "USD"]}})
    with pytest.raises(ValueError, match="outside the evidence schema"):
        PRICE.encode({"price": 1, "candidate_id": "other"})


def test_equal_price_events_include_distinct_immutable_source_identity():
    event = replace(PRICE, kind=EvidenceKindV1.EVENT)
    payload = {"price": EvidenceQuantityV1(1, "USD")}
    assert event.digest(payload, event_id="trade-a") != event.digest(payload, event_id="trade-b")
    assert event.digest(payload, event_id="trade-a") != PRICE.digest(payload)
    with pytest.raises(ValueError, match="event_id"):
        event.digest(payload)
    with pytest.raises(ValueError, match="only valid for event content"):
        PRICE.digest(payload, event_id="trade-a")


def test_return_to_a_is_a_new_version_and_retries_resolve_by_read_identity():
    a = EvidenceObservationV1(SOURCE, "read-a", PRICE.digest({"price": 1}), EvidenceTimeV1(T0, "response_capture"))
    b = EvidenceObservationV1(
        SOURCE, "read-b", PRICE.digest({"price": 2}), EvidenceTimeV1(T1, "response_capture"),
        predecessor_id=a.observation_id,
    )
    later_a = replace(a, source_identity="read-later-a", observed_at=EvidenceTimeV1(T2, "response_capture"),
                      predecessor_id=b.observation_id)
    assert a.content_digest == later_a.content_digest
    assert len({a.observation_id, b.observation_id, later_a.observation_id}) == 3
    first_history = EvidenceHistoryV1(STREAM, a, _boundary(T0, 1))
    middle_history = EvidenceHistoryV1(STREAM, b, _boundary(T1, 2), predecessor_id=first_history.history_id)
    later_history = EvidenceHistoryV1(STREAM, later_a, _boundary(T2, 3), predecessor_id=middle_history.history_id)
    assert len({first_history.history_id, middle_history.history_id, later_history.history_id}) == 3
    # A durable receipt indexed by read ID can find the original row after the head has advanced.
    receipts = {a.read_id: first_history, later_a.read_id: later_history}
    original = receipts[source_read_id_v1(SOURCE, "read-a")]
    assert original.history_id == first_history.history_id and original.available_at == _boundary(T0, 1)
    assert original.observation.observed_at.at_utc == T0
    assert source_read_id_v1(replace(SOURCE, entity_id="another"), "read-a") not in receipts
    changed_basis = replace(a, observed_at=EvidenceTimeV1(T0, "source_event"))
    assert changed_basis.read_id == a.read_id and changed_basis.observation_id != a.observation_id


def test_manifest_binds_prefix_and_exact_inputs_and_records_unavailability():
    observed = EvidenceTimeV1(T0, "source_event")
    obs = EvidenceObservationV1(SOURCE, "read", PRICE.digest({"price": 1}), observed, source_position=8)
    first = EvidenceHistoryV1(STREAM, obs, _boundary(T0, 1))
    copied_stream = EvidenceStreamV1("bridge", "price")
    copied_at = EvidenceBoundaryV1(EvidenceTimeV1(T1, "intake"), (EvidenceStreamPositionV1(copied_stream, 3),))
    history = EvidenceHistoryV1(
        copied_stream, obs, copied_at, producer_available_at=first.available_at,
        inputs=(first.reference("producer"),), encoded_payload_digest="f" * 64,
    )
    ref = history.reference("selected_price")
    assert ref.stream == copied_stream and ref.expected_digest == obs.content_digest
    assert ref.record_id == history.history_id
    cut = EvidenceBoundaryV1(EvidenceTimeV1(T2, "decision"), first.available_at.prefix + copied_at.prefix)
    price = DecisionInputSelectionV1("market.price", (ref,))
    missing = DecisionInputSelectionV1("holder", unavailable_reason="NO_HISTORY")
    manifest = DecisionInputManifestV1("decision-5", cut, (price, missing))
    assert manifest.to_dict()[EVIDENCE_PROVENANCE_KEY] == EVIDENCE_PROVENANCE_VERSION_V1
    assert manifest.manifest_digest == replace(
        manifest, selections=(missing, price), evaluated_at=replace(cut, prefix=tuple(reversed(cut.prefix))),
    ).manifest_digest
    assert manifest.manifest_digest != replace(manifest, evaluated_at=replace(cut, prefix=cut.prefix[1:])).manifest_digest
    assert manifest.manifest_digest != replace(
        manifest, selections=(price, replace(missing, unavailable_reason="STALE")),
    ).manifest_digest
    for changed in (
        replace(ref, stream=STREAM), replace(ref, role="other"),
        replace(ref, record_id=first.history_id), replace(ref, expected_digest="a" * 64),
    ):
        assert manifest.manifest_digest != replace(
            manifest, selections=(replace(price, inputs=(changed,)), missing),
        ).manifest_digest
    with pytest.raises(ValueError, match="duplicate decision input binding"):
        replace(manifest, selections=(price, price))
    with pytest.raises(ValueError, match="one sequence per stream"):
        replace(cut, prefix=cut.prefix + cut.prefix)
    with pytest.raises(ValueError, match="out of order"):
        replace(history, evaluated_at=cut)
    with pytest.raises(ValueError, match="requires input references"):
        DecisionInputSelectionV1("holder")


def test_campaign_opt_in_is_frozen_and_cannot_fall_back_to_legacy(tmp_path, monkeypatch):
    policy = CampaignPolicyV1()
    args = {"repository_root": tmp_path, "created_at_utc": T0, "code_head": "a" * 40}
    legacy = create_campaign_v1("legacy", policy, **args)
    assert evidence_provenance_version_v1(json.loads(legacy.contract.read_bytes())) is None
    assert ProspectiveCalibrationCampaignV1(legacy).policy == policy
    active = {"evidence_provenance_version": EVIDENCE_PROVENANCE_VERSION_V1}
    with pytest.raises(ValueError, match="IMMUTABLE_CAMPAIGN_CONTRACT_MISMATCH"):
        create_campaign_v1("legacy", policy, **args, **active)
    versioned = create_campaign_v1("versioned", policy, **args, **active)
    reader = DashboardReadModelV1(tmp_path, "legacy")
    assert reader.runs()["selected_run_id"] == "legacy"
    contract = campaign_contract_v1(versioned, policy, created_at_utc=T0, code_head="a" * 40, **active)
    assert json.loads(versioned.contract.read_bytes()) == contract
    assert evidence_provenance_version_v1(contract) == EVIDENCE_PROVENANCE_VERSION_V1
    assert _policy_from_contract(contract) == policy
    with pytest.raises(ValueError, match="IMMUTABLE_CAMPAIGN_CONTRACT_MISMATCH"):
        create_campaign_v1("versioned", policy, **args)
    # The dashboard reads V1 provenance campaigns read-only; opting in never
    # turns the legacy run into a versioned one or the reverse.
    assert sorted(record["run_id"] for record in DashboardReadModelV1(tmp_path).runs()["runs"]) == ["legacy", "versioned"]
    assert DashboardReadModelV1(tmp_path, "versioned").runs()["selected_run_id"] == "versioned"
    # Chain sub-run ids follow the legacy rule: a direct chain view is allowed,
    # but they are not selectable runs of their own.
    for run_id in ("legacy-solana", "versioned-solana"):
        with pytest.raises(UnknownRunIdError):
            reader.select_run(run_id)
    from m3m3.campaign import prospective_calibration_campaign_v1 as campaign

    monkeypatch.setattr(campaign, "_git_head", lambda: "b" * 40)
    with pytest.raises(ValueError, match="EVIDENCE_PROVENANCE_CODE_HEAD_MISMATCH"):
        ProspectiveCalibrationCampaignV1(versioned)
    monkeypatch.setattr(campaign, "_git_head", lambda: args["code_head"])
    assert ProspectiveCalibrationCampaignV1(versioned).strict_evidence
    versioned.lifecycle.write_bytes(legacy.lifecycle.read_bytes())
    with pytest.raises(ValueError, match="not CLOSED"):
        offline_replay_campaign_v1(versioned, work_dir=tmp_path / "replay", allow_not_closed=True)
    assert not (tmp_path / "replay").exists()
    with pytest.raises(ValueError, match="CAMPAIGN_CONTRACT_DIGEST_MISMATCH"):
        _policy_from_contract({key: value for key, value in contract.items() if key != EVIDENCE_PROVENANCE_KEY})
    for invalid in (None, False, 1, "m3m3-evidence-provenance/v2"):
        fields = {**contract, EVIDENCE_PROVENANCE_KEY: invalid}
        del fields["contract_digest"]
        with pytest.raises(ValueError, match="UNSUPPORTED_EVIDENCE_PROVENANCE_VERSION"):
            _policy_from_contract({**fields, "contract_digest": canonical_digest(fields)})
    read_text = Path.read_text

    def locked(path, *args, **kwargs):
        if path == versioned.contract:
            raise PermissionError("sharing violation")
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", locked)
    assert [record["run_id"] for record in DashboardReadModelV1(tmp_path).runs()["runs"]] == ["legacy"]
    for run_id in ("versioned", "versioned-solana"):
        with pytest.raises(UnknownRunIdError):
            DashboardReadModelV1(tmp_path, run_id)
