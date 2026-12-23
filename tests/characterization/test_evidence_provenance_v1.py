from base64 import b64decode
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
import sqlite3
from urllib.error import HTTPError

import pytest

from m3m3.campaign.durable_decision_intake_bridge_v1 import DurableDecisionIntakeBridgeV1
from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    AcquiredComponentV1,
    EvidenceCandidateV1,
    IncrementalFusedCandidateLoaderV1,
    LiveFeatureEvidenceAcquirerV1,
    load_local_component_inputs_v1,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPolicyV1, _identity_audit, create_campaign_v1
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1
from m3m3.decision.materializers.developer_materializer_v1 import materialize_developer_v1
from m3m3.decision.materializers.holder_materializer_v1 import materialize_holder_v1
from m3m3.decision.materializers.migration_materializer_v1 import materialize_migration_v1
from m3m3.decision.materializers.wallet_materializer_v1 import materialize_wallet_v1
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.dev_reputation import DevTokenOutcome
from m3m3.dev_reputation.memory_store_v1 import DeveloperMemoryStoreV1
from m3m3.dev_reputation.repository import record_outcome
from m3m3.fusion.v1 import (
    GECKO_POOL_SOURCE_IDENTIFIER,
    TOKEN_INFO_SOURCE_IDENTIFIER,
    SourceObservation,
    fuse_observations,
)
from m3m3.ingestion.gmgn.client import GMGNResponse
from m3m3.ingestion.gmgn.evidence_provider_v1 import GMGNEvidenceProviderV1
from m3m3.ingestion.solana.token_evidence_v1 import SolanaTokenEvidenceClientV1
from m3m3.providers.cache import CachePolicy
from m3m3.decision.evidence_provenance_contract_v1 import EvidenceStreamV1, EvidenceTimeV1
from m3m3.events.feature_evidence_v1 import (
    CACHE_OBSERVATION_REUSED, CandidateAcquisitionGateV1,
)
from m3m3.storage.evidence_provenance_comparison_v1 import (
    COMPARISON_ENV, compare_feature_page_v1, open_comparison_journal_v1,
)
from m3m3.storage.evidence_provenance_v1 import FEATURE_STREAM, EvidenceJournalV1, checkpoint_v1, full_audit_v1
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.local_evidence_v1 import pinned_local_read
from m3m3.storage.repositories import save_wallet_event, save_wallet_relation
from m3m3.storage.schema import ensure_intelligence_schema
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


TOKEN = "So11111111111111111111111111111111111111112"
OTHER_TOKEN = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
ORIGIN = datetime(2026, 10, 15, 12, tzinfo=timezone.utc)


def at(seconds):
    return (ORIGIN + timedelta(seconds=seconds)).isoformat(timespec="microseconds").replace("+00:00", "Z")


def market_candidate(seconds):
    return EvidenceCandidateV1(
        "solana", "mainnet", TOKEN, at(seconds), f"fused:{seconds}", "a" * 64,
        {"buy_count_24h": 6},
    )


def final(acquirer, candidate, component, **options):
    results = acquirer.acquire_candidate(candidate, **options)
    return next(row for row in results if row.component_name == component)


def history_rows(history, component):
    with closing(sqlite3.connect(history.path)) as connection:
        return connection.execute(
            """SELECT observed_at_utc,source_digest FROM signal_source_history_v1
               WHERE token_address=? AND component=? ORDER BY rowid""",
            (TOKEN, component),
        ).fetchall()


@pytest.fixture
def acquisition(tmp_path, monkeypatch):
    monkeypatch.setenv(COMPARISON_ENV, "1")
    seconds = [0]
    with FeatureEvidenceStoreV1(tmp_path / "feature.sqlite3") as evidence, \
            SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        acquirer = LiveFeatureEvidenceAcquirerV1(
            evidence_store=evidence, source_history_store=history, clock=lambda: at(seconds[0]),
        )
        yield acquirer, history, seconds


def rpc_client(seconds, *, change_after=360, calls=None, wall_clock=None, largest_amounts=None, slot=None):
    def open_rpc(request, timeout):
        call = json.loads(request.data)
        method = call["method"]
        if calls is not None:
            calls.append(method)
        if method == "getTokenSupply":
            value = {"amount": "1000", "decimals": 6}
        elif method == "getTokenLargestAccounts":
            value = ([{"address": "account", "amount": "500"}] if largest_amounts is None else
                     [{"address": f"account{i}", "amount": str(amount)}
                      for i, amount in enumerate(largest_amounts(seconds[0]))])
        elif call["params"][1]["encoding"] == "jsonParsed":
            value = {"owner": "TokenProgram", "data": {"parsed": {"info": {
                "mintAuthority": TOKEN if seconds[0] >= change_after else None,
                "freezeAuthority": None, "isInitialized": True, "decimals": 6,
            }}}}
        else:
            value = None
        position = 100 + seconds[0] if slot is None else slot(seconds[0])
        context = {} if position is None else {"slot": position}
        return BytesIO(json.dumps({"jsonrpc": "2.0", "id": call["id"],
                                   "result": {"context": context, "value": value}}).encode())

    return SolanaTokenEvidenceClientV1(
        opener=open_rpc, wall_clock=wall_clock or (lambda: at(seconds[0])), monotonic_clock=lambda: seconds[0],
    )


def rpc_history_ref(owner, snapshot):
    key = canonical_digest([snapshot.acquisition_id, snapshot.component_name])
    return owner.entry("final", key).payload()["history"]["record_id"]


def holder_supplement(acquirer, seconds, count):
    class Client:
        def run(self, args):
            return GMGNResponse({"address": TOKEN, "holder_count": count(seconds[0])}, "", "", 0)

    acquirer.gmgn = GMGNEvidenceProviderV1(
        client=Client(), enabled=True, min_interval_seconds=0, cache_ttl_seconds=1,
        wall_clock=lambda: at(seconds[0]), monotonic_clock=lambda: seconds[0],
    )


@pytest.mark.parametrize("comparison", [False, True])
@pytest.mark.parametrize("component", ["holder", "developer"])
def test_joined_acquisitions_keep_the_oldest_accepted_input(acquisition, tmp_path, monkeypatch, comparison, component):
    from tests.unit.test_live_feature_evidence_acquisition_v1 import MetadataRpcOpener

    acquirer, history, seconds = acquisition
    if not comparison:
        monkeypatch.delenv(COMPARISON_ENV)
    initial = replace(market_candidate(0), activity_metrics={})
    if component == "holder":
        acquirer.solana_rpc = rpc_client(seconds)
        holder_supplement(acquirer, seconds, lambda t: 10 if t == 0 else 12)
        first = final(acquirer, initial, component)
        seconds[0] = 720
        refreshed = final(acquirer, replace(market_candidate(720), activity_metrics={}), component)
        assert [row.normalized_feature_values["holder_count"] for row in (first, refreshed)] == [10, 12]
        materialize, ttl = materialize_holder_v1, 21600
        original_role, refreshed_role = "token_supply", "holder_count"
    else:
        acquirer.solana_rpc = SolanaTokenEvidenceClientV1(
            opener=MetadataRpcOpener(), wall_clock=lambda: at(seconds[0]), monotonic_clock=lambda: seconds[0],
        )
        acquirer.solana_rpc.runtime.cache.set_policy("metadata_account", CachePolicy(60, 300))
        with closing(DeveloperMemoryStoreV1(tmp_path / "memory.sqlite3", created_at_utc=at(0))) as memory:
            acquirer.developer_memory = memory
            memory.record_creator(chain="solana", token_address=OTHER_TOKEN, observed_at_utc=at(0),
                                  identity={"creator_identity": TOKEN, "creator_identity_type": "metadata_verified_creator"})
            first = final(acquirer, initial, component)
            with closing(sqlite3.connect(memory.path)) as db, db:
                record_outcome(db, dev_token_id=1, available_at=at(200),
                               outcome=DevTokenOutcome("SUCCESS", labeled_at=at(200)))
            seconds[0] = 200
            refreshed = final(acquirer, replace(market_candidate(200), activity_metrics={}), component)
        assert [row.normalized_feature_values["labeled_count"] for row in (first, refreshed)] == [0, 1]
        materialize, ttl = materialize_developer_v1, 7 * 86400
        original_role, refreshed_role = "metadata_account", "developer_cohort"

    assert [row.observed_at_utc for row in (first, refreshed)] == [at(0), at(0)]
    assert [when for when, _ in history_rows(history, component)] == [at(0), at(0)]
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
    assert materialize(history, identity=identity, evaluated_at_utc=at(ttl)).status == "CONNECTED"
    assert materialize(history, identity=identity, evaluated_at_utc=at(ttl + 1)).status == "STALE"
    if comparison:
        path = acquirer.evidence_store.path
        while compare_feature_page_v1(path, EvidenceTimeV1(at(seconds[0]), "checkpoint"), {})["pending"]:
            pass
        with open_comparison_journal_v1(path, FEATURE_STREAM, readonly=True) as owner:
            assert owner.entry("issue", refreshed.snapshot_id) is None
            projection = owner.entry("history", rpc_history_ref(owner, refreshed)).payload()["sample"]
            assert projection["observed"]["at_utc"] == at(0)
            inputs = {edge["reference"]["role"]: owner.entry("history", edge["reference"]["record_id"])
                      for edge in projection["inputs"]}
            assert inputs[original_role].payload()["sample"]["observed"]["at_utc"] == at(0)
            assert inputs[refreshed_role].payload()["sample"]["observed"]["at_utc"] == at(seconds[0])
            assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_supplemented_holder_final_resolves_consumed_largest_accounts(acquisition):
    acquirer, _, seconds = acquisition
    acquirer.solana_rpc = rpc_client(seconds, largest_amounts=lambda t: (500, 200) if t == 0 else (480, 220))
    holder_supplement(acquirer, seconds, lambda _: 10)
    first = final(acquirer, market_candidate(0), "holder")
    seconds[0] = 301
    refreshed = final(acquirer, market_candidate(301), "holder")
    for snapshot in (first, refreshed):
        assert snapshot.normalized_feature_values["top5_concentration"] == 70
        assert snapshot.normalized_feature_values["holder_count"] == 10

    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        projection = owner.entry("history", rpc_history_ref(owner, refreshed)).payload()["sample"]
        largest = next(edge["reference"] for edge in projection["inputs"]
                       if edge["reference"]["role"] == "largest_token_accounts")
        operand = owner.entry("history", largest["record_id"]).payload()["sample"]
        assert operand["position"] == 401 and operand["observed"]["at_utc"] == at(301)
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_wallet_materialization_uses_evaluation_window(acquisition, tmp_path):
    acquirer, history, seconds = acquisition
    acquirer.intelligence_db = tmp_path / "intelligence.sqlite3"
    with closing(sqlite3.connect(acquirer.intelligence_db)) as db, db:
        ensure_intelligence_schema(db)
        for when, side in ((0, "BUY"), (10, "SELL")):
            save_wallet_event(db, {
                "chain": "sol", "wallet": str(when), "token": TOKEN, "event_type": side,
                "amount_usd": 1, "timestamp": at(when), "tx_hash": str(when), "source": "rpc",
            })
    seconds[0] = 10
    initial = final(acquirer, market_candidate(10), "wallet")
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)

    for when, count in ((3599.999999, 2), (3600, 1), (3609.999999, 1), (3610, 0)):
        result = materialize_wallet_v1(history, identity=identity, evaluated_at_utc=at(when))
        assert result.status == ("CONNECTED" if count else "MISSING")
        if count:
            payload = result.source.payload
            assert (payload["wallet_count"], payload["buy_count"], payload["sell_count"]) == (count, count - 1, 1)
    acquirer.clock = iter((at(3599.999999), at(3600))).__next__
    partial = final(acquirer, market_candidate(3600), "wallet")
    assert partial.normalized_feature_values["wallet_count"] == 1
    acquirer.clock = iter((at(3609.999999), at(3610))).__next__
    assert initial.normalized_feature_values["wallet_count"] == 2
    assert final(acquirer, market_candidate(3610), "wallet").availability == "MISSING"


def test_wallet_aggregate_without_members_cannot_prove_window_eligibility(acquisition):
    from m3m3.decision.materializers.codecs_v1 import encode_signal_source_payload_v1

    _, history, _ = acquisition
    history.append(component="wallet", chain="solana", network="mainnet", token_address=TOKEN,
                   observed_at_utc=at(55), persisted_at_utc=at(60),
                   source_name="canonical_wallet_events_at_t", source_version="v1", source_identity="aggregate",
                   payload=encode_signal_source_payload_v1("wallet", {"wallet_count": 1, "buy_count": 1}))
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
    assert materialize_wallet_v1(history, identity=identity, evaluated_at_utc=at(3655)).status == "MISSING"


@pytest.mark.parametrize("late_operand", ["largest_token_accounts", "token_supply"])
def test_mixed_holder_has_history_when_largest_accounts_first_succeeds(acquisition, late_operand):
    acquirer, history, seconds = acquisition
    acquirer.solana_rpc = rpc_client(seconds)
    if late_operand == "largest_token_accounts":
        acquirer.solana_rpc.acquire_holder(OTHER_TOKEN)
        assert final(acquirer, market_candidate(0), "holder").availability == "DEGRADED"
        assert history_rows(history, "holder") == []
        with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
            assert {owner.at(i).payload()["sample"]["source"]["fact"] for i in (1, 2)} == {
                "mint_account", "security",
            }
        seconds[0] = 45
    else:
        acquirer.solana_rpc.acquire_holder(TOKEN)
        seconds[0] = 75
    published = at(seconds[0])
    holder = final(acquirer, market_candidate(seconds[0]), "holder")
    assert (holder.availability, holder.observed_at_utc) == ("AVAILABLE", at(0))
    assert [row[0] for row in history_rows(history, "holder")] == [at(0)]
    record = history.latest_at_or_before(component="holder", chain="solana", network="mainnet",
                                        token_address=TOKEN, evaluated_at_utc=published)
    assert record.persisted_at_utc == published
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
    assert materialize_holder_v1(history, identity=identity,
                                 evaluated_at_utc=at(seconds[0] - 1)).status != "CONNECTED"
    assert materialize_holder_v1(history, identity=identity, evaluated_at_utc=published).status == "CONNECTED"
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        row = owner.entry("history", rpc_history_ref(owner, holder)).payload()
        assert row["published"]["at_utc"] == published and row["sample"]["observed"]["at_utc"] == at(0)
        inputs = {edge["reference"]["role"]: owner.entry("history", edge["reference"]["record_id"]).payload()
                  for edge in row["sample"]["inputs"]}
        assert inputs.keys() == {"token_supply", "largest_token_accounts"}
        for operation, operand in inputs.items():
            source = operand["sample"]
            late = operation == late_operand
            assert source["observed"]["at_utc"] == (published if late else at(0))
            assert source["position"] == 100 + (seconds[0] if late else 0)
            assert source["commitment"] == "confirmed"
            assert operand["published"]["at_utc"] == published
        assert json.loads(b64decode(inputs["token_supply"]["sample"]["encoded"])) == {"amount": "1000"}
        assert json.loads(b64decode(inputs["largest_token_accounts"]["sample"]["encoded"])) == {
            "accounts": [{"address": "account", "amount": "500"}],
        }
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_reuse_of_changed_prefetched_mint_has_matching_history(acquisition):
    acquirer, history, seconds = acquisition
    calls = []
    acquirer.solana_rpc = rpc_client(seconds, calls=calls)
    original = market_candidate(0)
    initial_security = next(row for row in acquirer.acquire((original,)) if row.component_name == "security")
    assert initial_security.normalized_feature_values["mint_authority_disabled"] is True
    seconds[0] = 360
    before = list(calls)
    acquirer.acquire((original,))
    assert calls == before
    # A different plan can prefetch a sample and stop before publishing it.
    prefetched = acquirer._rpc_components(market_candidate(360), components=frozenset({"security"}))["security"]
    assert not prefetched.from_cache
    assert len(history_rows(history, "security")) == 1

    seconds[0] = 420
    before = list(calls)
    security = next(row for row in acquirer.acquire((market_candidate(420),)) if row.component_name == "security")
    assert security.availability == "AVAILABLE"
    assert security.normalized_feature_values["mint_authority_disabled"] is False
    assert CACHE_OBSERVATION_REUSED in security.reason_codes
    assert security.observed_at_utc == at(360)
    assert calls[len(before):].count("getAccountInfo") == 0
    assert [row[0] for row in history_rows(history, "security")] == [at(0)]
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        first = owner.entry("history", rpc_history_ref(owner, initial_security)).payload()["sample"]
        row = owner.entry("history", rpc_history_ref(owner, security)).payload()
        assert first["canonical"] != row["sample"]["canonical"]
        leaf = owner.entry("history", row["sample"]["inputs"][0]["reference"]["record_id"]).payload()["sample"]
        assert leaf["identity"] == prefetched.rpc_inputs[0].identity
        assert b64decode(leaf["encoded"]) == prefetched.rpc_inputs[0].encoded
        assert row["published"]["at_utc"] == at(420)


def test_rpc_unchanged_refresh_and_concurrent_candidates_reuse_original_history(acquisition):
    acquirer, history, seconds = acquisition
    calls = []
    acquirer.solana_rpc = rpc_client(seconds, change_after=1000, calls=calls)
    acquirer.solana_rpc.acquire_holder(TOKEN)
    acquirer.solana_rpc.acquire_security(TOKEN)
    first = market_candidate(0)
    second = replace(first, source_digest="b" * 64)
    rows = acquirer.acquire((first, second))
    assert len({row.acquisition_id for row in rows}) == 2
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        for component in ("security", "holder"):
            versions = [row for row in rows if row.component_name == component]
            assert len(versions) == 2 and len({rpc_history_ref(owner, row) for row in versions}) == 1
        assert len(history_rows(history, "holder")) == 1
    seconds[0] = 360
    before = calls.count("getAccountInfo")
    security = final(acquirer, market_candidate(360), "security")
    assert calls.count("getAccountInfo") == before + 1
    assert security.availability == "AVAILABLE" and security.observed_at_utc == at(360)
    assert CACHE_OBSERVATION_REUSED not in security.reason_codes
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        earlier = next(row for row in rows if row.component_name == "security")
        history_ref = rpc_history_ref(owner, security)
        assert history_ref == rpc_history_ref(owner, earlier)
        assert owner.entry("history", history_ref).payload()["sample"]["observed"]["at_utc"] == at(0)
    assert len(history_rows(history, "security")) == 1
    assert len(history_rows(history, "holder")) == 2


def test_holder_rejects_later_operand_after_cut_even_when_oldest_is_eligible(acquisition):
    acquirer, history, seconds = acquisition
    acquirer.solana_rpc = rpc_client(seconds, wall_clock=lambda: at(seconds[0] + int(seconds[0] != 0)))
    acquirer.solana_rpc.acquire_holder(OTHER_TOKEN)
    first = final(acquirer, market_candidate(0), "holder")
    assert first.availability == "DEGRADED"
    seconds[0] = 45
    holder = final(acquirer, market_candidate(45), "holder")
    assert holder.availability == "DEGRADED" and "RPC_RESPONSE_AFTER_CUT" in holder.reason_codes
    assert history_rows(history, "holder") == []
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        assert not any(row.payload().get("sample", {}).get("source", {}).get("fact") in {
            "holder", "token_supply", "largest_token_accounts",
        } for row in owner.page(0, owner.head().sequence))


def test_cache_cannot_use_history_first_published_after_evaluation(acquisition, caplog):
    acquirer, history, seconds = acquisition
    acquirer.solana_rpc = rpc_client(seconds)
    acquirer.solana_rpc.acquire_security(TOKEN)
    seconds[0] = 10
    assert final(acquirer, market_candidate(10), "security").availability == "AVAILABLE"
    seconds[0] = 5
    security = final(acquirer, market_candidate(5), "security")
    assert "NOT_SAFE_FOR_DECISION_AT_T" in security.reason_codes
    assert "RPC_SOURCE_AFTER_CUT" in caplog.text
    assert history_rows(history, "security") == []


@pytest.mark.parametrize("failed_refresh", [False, True], ids=["cooldown", "429"])
def test_unpublished_stale_mint_cannot_publish_on_failure_or_deferral(acquisition, failed_refresh):
    acquirer, history, seconds = acquisition
    rpc = acquirer.solana_rpc = rpc_client(seconds)
    rpc.acquire_security(TOKEN)
    assert history_rows(history, "security") == []
    seconds[0] = 330
    if failed_refresh:
        opener = rpc.opener

        def rate_limited(request, timeout):
            if json.loads(request.data)["params"][1].get("encoding") == "jsonParsed":
                raise HTTPError(request.full_url, 429, "fixture", {}, None)
            return opener(request, timeout)

        rpc.opener = rate_limited
    else:
        rpc._enter_cooldown("mint_account", 120)
    security = final(acquirer, market_candidate(330), "security")
    assert security.availability == "DEGRADED" and security.observed_at_utc == at(0)
    assert history_rows(history, "security") == []
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        assert not any(row.payload().get("sample", {}).get("source", {}).get("fact") in {
            "security", "mint_account",
        } for row in owner.page(0, owner.head().sequence))


@pytest.mark.parametrize("after_snapshot", [False, True])
def test_rpc_publication_recovers_after_partial_batch(tmp_path, monkeypatch, after_snapshot):
    monkeypatch.setenv(COMPARISON_ENV, "1")
    feature_path, history_path = tmp_path / "feature.db", tmp_path / "history.db"
    seconds = [0]
    gate = CandidateAcquisitionGateV1(require_market_or_activity_evidence=False)
    token = replace(market_candidate(0), activity_metrics={})
    with FeatureEvidenceStoreV1(feature_path) as evidence, SignalSourceHistoryStoreV1(history_path) as history:
        acquirer = LiveFeatureEvidenceAcquirerV1(evidence_store=evidence, source_history_store=history,
                                                solana_rpc=rpc_client(seconds), clock=lambda: at(seconds[0]), gate=gate)
        append = evidence.append

        def interrupted(snapshot):
            if snapshot.component_name == "holder" and snapshot.availability == "AVAILABLE":
                if after_snapshot:
                    append(snapshot)
                raise InterruptedError("publication interrupted")
            return append(snapshot)

        monkeypatch.setattr(evidence, "append", interrupted)
        with pytest.raises(InterruptedError):
            acquirer.acquire((token,))
        assert len(history_rows(history, "holder")) == 1
    seconds[0] = 5
    calls = []
    with FeatureEvidenceStoreV1(feature_path) as evidence, SignalSourceHistoryStoreV1(history_path) as history:
        acquirer = LiveFeatureEvidenceAcquirerV1(evidence_store=evidence, source_history_store=history,
                                                solana_rpc=rpc_client(seconds, calls=calls),
                                                clock=lambda: at(seconds[0]), gate=gate)
        rows = acquirer.acquire((token,))
        assert len(rows) == 7
        holder = next(row for row in rows if row.component_name == "holder")
        assert holder.observed_at_utc == at(0) and len(history_rows(history, "holder")) == 1
        assert ("getTokenSupply" not in calls) == after_snapshot
        report = compare_feature_page_v1(feature_path, EvidenceTimeV1(at(5), "check"), {})
        assert not report["pending"]
    with (
        open_comparison_journal_v1(feature_path, FEATURE_STREAM, readonly=True) as owner,
        closing(sqlite3.connect(tmp_path / "proof.db")) as db,
    ):
        proof = EvidenceJournalV1(db, EvidenceStreamV1("bridge", "solana-mainnet"))
        assert checkpoint_v1(proof, owner, owner.head(), {})["status"] == "MATCH"


def test_rpc_publication_recovery_checks_latest_operands(tmp_path, monkeypatch):
    monkeypatch.setenv(COMPARISON_ENV, "1")
    feature_path, history_path = tmp_path / "feature.db", tmp_path / "history.db"
    seconds = [0]
    token = replace(market_candidate(0), activity_metrics={})

    def acquire(evidence, history):
        rpc = rpc_client(seconds, largest_amounts=lambda t: (500, 200) if t == 0 else (480, 220))
        acquirer = LiveFeatureEvidenceAcquirerV1(evidence_store=evidence, source_history_store=history,
                                                solana_rpc=rpc, clock=lambda: at(seconds[0]))
        return final(acquirer, token, "holder")

    with FeatureEvidenceStoreV1(feature_path) as evidence, SignalSourceHistoryStoreV1(history_path) as history:
        append = evidence.append

        def interrupted(snapshot):
            if snapshot.component_name == "holder" and snapshot.availability == "AVAILABLE":
                raise InterruptedError("publication interrupted")
            return append(snapshot)

        with monkeypatch.context() as interruption:
            interruption.setattr(evidence, "append", interrupted)
            with pytest.raises(InterruptedError):
                acquire(evidence, history)

    seconds[0] = 5
    with FeatureEvidenceStoreV1(feature_path) as evidence, SignalSourceHistoryStoreV1(history_path) as history:
        holder = acquire(evidence, history)
        assert holder.normalized_feature_values["top5_concentration"] == 70
        assert len(history_rows(history, "holder")) == 1
        assert not compare_feature_page_v1(feature_path, EvidenceTimeV1(at(5), "check"), {})["pending"]

    with open_comparison_journal_v1(feature_path, FEATURE_STREAM, readonly=True) as owner:
        audit = full_audit_v1(owner, owner.head(), {})
        assert audit["status"] == "FAILED"
        assert owner.entry("issue", holder.snapshot_id).payload()["code"] == "RPC_OPERAND_BINDING"
        samples = [row.payload()["sample"] for row in owner.page(0, owner.head().sequence)
                   if row.kind == "history" and row.payload()["sample"]["source"]["fact"] == "largest_token_accounts"]
        assert [(sample["position"], [row["amount"] for row in json.loads(b64decode(sample["encoded"]))["accounts"]])
                for sample in samples] == [(100, ["500", "200"]), (105, ["480", "220"])]


def test_rpc_head_retains_slot_across_unpositioned_reads(acquisition):
    acquirer, _, seconds = acquisition
    amounts = {0: (500, 200), 75: (400, 200), 150: (300, 200)}
    acquirer.solana_rpc = rpc_client(seconds, largest_amounts=amounts.__getitem__,
                                     slot={0: 100, 75: None, 150: 99}.__getitem__)
    holders = []
    for now in (0, 75, 150):
        seconds[0] = now
        acquirer.solana_rpc.runtime.cache.invalidate("largest_token_accounts", TOKEN)
        holders.append(final(acquirer, market_candidate(now), "holder"))
    assert [holder.normalized_feature_values["top5_concentration"] for holder in holders] == [70, 60, 50]
    path = acquirer.evidence_store.path
    when = EvidenceTimeV1(at(150), "check")
    compare_feature_page_v1(path, when, {})
    assert not compare_feature_page_v1(path, when, {})["pending"]
    with open_comparison_journal_v1(path, FEATURE_STREAM, readonly=True) as owner:
        assert all(rpc_history_ref(owner, holder) for holder in holders[:2])
        assert owner.entry("final", canonical_digest([holders[2].acquisition_id, "holder"])) is None
        assert owner.entry("issue", holders[2].snapshot_id) is not None


def test_legacy_identity_audit_requires_matching_cached_payload(tmp_path):
    paths = create_campaign_v1("cache-audit", CampaignPolicyV1(), repository_root=tmp_path,
                               code_head="a" * 40, created_at_utc=at(0))
    with (
        FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3") as evidence,
        SignalSourceHistoryStoreV1(paths.feature_root / "source-history.sqlite3") as history,
    ):
        seconds = [0]
        acquirer = LiveFeatureEvidenceAcquirerV1(evidence_store=evidence, source_history_store=history,
                                                solana_rpc=rpc_client(seconds), clock=lambda: at(seconds[0]))
        initial = final(acquirer, market_candidate(0), "security")
        seconds[0] = 15
        cached = final(acquirer, market_candidate(15), "security")
        assert CACHE_OBSERVATION_REUSED in cached.reason_codes
        assert _identity_audit(paths)["feature_snapshot_to_source_history_missing"] == 0
        altered = replace(initial, normalized_feature_values={
            **initial.normalized_feature_values, "mint_authority_disabled": False,
        }, source_identity="different-prefetch", acquisition_id="different-prefetch",
            reason_codes=(CACHE_OBSERVATION_REUSED,), snapshot_id="")
        evidence.append(altered)
        assert _identity_audit(paths)["feature_snapshot_to_source_history_missing"] == 1


def test_holder_history_at_successive_evaluation_boundaries(acquisition):
    acquirer, history, seconds = acquisition
    rpc = acquirer.solana_rpc = rpc_client(
        seconds, largest_amounts=lambda t: (300, 50) if t == 75 else (500, 200),
    )
    rpc.runtime.cache.set_policy("token_supply", CachePolicy(300, 300))
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
    for at_seconds, concentration in ((0, 70), (75, 35), (150, 70)):
        seconds[0] = at_seconds
        rpc.runtime.cache.invalidate("largest_token_accounts", TOKEN)
        snapshot = final(acquirer, market_candidate(at_seconds), "holder")
        assert snapshot.normalized_feature_values["top5_concentration"] == concentration
        binding = materialize_holder_v1(history, identity=identity, evaluated_at_utc=at(at_seconds))
        assert binding.source.payload["top5_concentration"] == concentration
    assert len(history_rows(history, "holder")) == 3


def test_holder_final_resolves_consumed_largest_accounts(acquisition):
    acquirer, history, seconds = acquisition
    acquirer.solana_rpc = rpc_client(
        seconds, largest_amounts=lambda t: (500, 200) if t == 0 else (480, 220),
    )
    initial = final(acquirer, market_candidate(0), "holder")
    seconds[0] = 301
    refreshed = final(acquirer, market_candidate(301), "holder")
    assert initial.normalized_feature_values["top5_concentration"] == refreshed.normalized_feature_values[
        "top5_concentration"
    ] == 70
    assert refreshed.observed_at_utc == initial.observed_at_utc == at(0)
    assert [when for when, _ in history_rows(history, "holder")] == [at(0), at(0)]
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
    assert materialize_holder_v1(history, identity=identity, evaluated_at_utc=at(21601)).status == "STALE"
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        record = owner.entry("history", rpc_history_ref(owner, refreshed)).payload()["sample"]
        largest = next(edge["reference"] for edge in record["inputs"]
                       if edge["reference"]["role"] == "largest_token_accounts")
        leaf = owner.entry("history", largest["record_id"]).payload()["sample"]
        assert leaf["position"] == 401 and leaf["observed"]["at_utc"] == at(301)
        assert [row["amount"] for row in json.loads(b64decode(leaf["encoded"]))["accounts"]] == ["480", "220"]
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_holder_availability_during_largest_accounts_cooldown(acquisition):
    acquirer, history, seconds = acquisition
    calls = []
    rpc = acquirer.solana_rpc = rpc_client(seconds, calls=calls)
    initial = final(acquirer, market_candidate(0), "holder")
    original = list(history_rows(history, "holder"))
    seconds[0] = 330
    rpc._enter_cooldown("largest_token_accounts", 120)
    refreshed = final(acquirer, market_candidate(330), "holder")
    assert (refreshed.availability, refreshed.observed_at_utc) == ("PARTIAL", at(0))
    assert calls.count("getTokenSupply") == 2 and calls.count("getTokenLargestAccounts") == 1
    assert history_rows(history, "holder") == original
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as owner:
        assert rpc_history_ref(owner, refreshed) == rpc_history_ref(owner, initial)
        assert sum(row.kind == "history" and row.payload()["sample"]["source"]["fact"] == "token_supply"
                   for row in owner.page(0, owner.head().sequence)) == 1


def test_unchanged_local_inputs_reuse_history(acquisition, tmp_path):
    acquirer, history, seconds = acquisition
    acquirer.intelligence_db = tmp_path / "intelligence.sqlite3"
    with closing(sqlite3.connect(acquirer.intelligence_db)) as connection, connection:
        ensure_intelligence_schema(connection)
        connection.execute(
            """INSERT INTO wallet_events(chain,timestamp,wallet,token,event_type,amount_usd,tx_hash,source,created_at)
               VALUES(?,?,?,?,?,?,?,?,?)""",
            ("sol", at(0), "a", TOKEN, "BUY", 10, "tx", "rpc", at(0)),
        )
        connection.execute(
            """INSERT INTO wallet_relations(chain,source_wallet,target_wallet,relation_type,token,first_seen,
                                             last_seen,observation_count,source) VALUES(?,?,?,?,?,?,?,?,?)""",
            ("sol", "a", "b", "same_source", TOKEN, at(0), at(0), 1, "rpc"),
        )
        connection.execute(
            """INSERT INTO capital_migrations(chain,source_token,destination_token,window_start,window_end,
                                               wallet_count,capital_usd,confidence,created_at) VALUES(?,?,?,?,?,?,?,?,?)""",
            ("sol", "other", TOKEN, at(0), at(5), 2, 50, 0.8, at(5)),
        )

    components = ("wallet", "activity", "lineage", "migration")
    bindings = {}
    for timestamp in (10, 70):
        seconds[0] = timestamp
        bindings[timestamp] = {row.component_name: row for row in acquirer.acquire_candidate(market_candidate(timestamp))}
        if timestamp == 10:
            original_rows = {name: history_rows(history, name) for name in components}
            assert all(len(rows) == 1 for rows in original_rows.values())
    assert {name: history_rows(history, name) for name in components} == original_rows
    compare_feature_page_v1(acquirer.evidence_store.path, EvidenceTimeV1(at(70), "checkpoint"), {})
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as proof:
        for name in components:
            assert rpc_history_ref(proof, bindings[10][name]) == rpc_history_ref(proof, bindings[70][name])
        assert full_audit_v1(proof, proof.head(), {})["status"] == "MATCH"


def test_enrichment_keeps_unchanged_developer_evidence_stale(acquisition):
    class GMGNClient:
        def run(self, args):
            value = {"address": TOKEN, "dev": {"creator_address": "creator"}}
            return GMGNResponse(value, json.dumps(value), "", 0)

    acquirer, history, seconds = acquisition
    payload = {"address": "creator", "token_count": 2}
    old_time = at(-8 * 86400)
    primary = AcquiredComponentV1(payload, payload, "PARTIAL", 0.7, "local_creator", "local", observed_at_utc=old_time)
    identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
    final(acquirer, market_candidate(0), "developer", component_inputs={"developer": primary})
    assert materialize_developer_v1(history, identity=identity, evaluated_at_utc=at(0)).status == "STALE"

    seconds[0] = 60
    acquirer.gmgn = GMGNEvidenceProviderV1(
        client=GMGNClient(), enabled=True, min_interval_seconds=0,
        wall_clock=lambda: at(seconds[0]), monotonic_clock=lambda: seconds[0],
    )
    snapshot = final(acquirer, market_candidate(60), "developer", component_inputs={"developer": primary})
    materialized = materialize_developer_v1(history, identity=identity, evaluated_at_utc=at(60))
    stored = history_rows(history, "developer")
    assert len({row[1] for row in stored}) == 1
    assert (snapshot.observed_at_utc, materialized.status, len(stored)) == (old_time, "STALE", 1)


def test_late_wallet_insert_respects_pinned_prefix_and_migration_window(acquisition, tmp_path):
    acquirer, history, seconds = acquisition
    path = acquirer.intelligence_db = tmp_path / "intelligence.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        ensure_intelligence_schema(db)

        def event(wallet, token, side, when, transaction):
            return save_wallet_event(db, {
                "chain": "sol", "wallet": wallet, "token": token, "event_type": side,
                "amount_usd": 10, "timestamp": at(when), "tx_hash": transaction, "source": "rpc",
            })

        with db:
            event("a", OTHER_TOKEN, "SELL", 0, "sa")
            event("a", TOKEN, "BUY", 2, "ba")
            event("b", OTHER_TOKEN, "SELL", 0, "sb")
        seconds[0] = 10
        original = final(acquirer, market_candidate(10), "wallet")
        with pinned_local_read(path) as pinned:
            with db:
                late_id = event("b", TOKEN, "BUY", 1, "bb")
                assert event("b", TOKEN, "BUY", 1, "bb") is None
            old = load_local_component_inputs_v1(path, market_candidate(10), evaluated_at_utc=at(10), _pinned=pinned)
            assert "migration" not in old
            assert old["wallet"].provenance.read_context["prefix"]["wallet_events"] < late_id
            assert old["wallet"].normalized_values["wallet_count"] == 1

    seconds[0] = 11
    migration = final(acquirer, market_candidate(11), "migration")
    assert migration.observed_at_utc == at(2)
    assert migration.normalized_feature_values["wallet_count"] == 2
    assert history.latest_at_or_before(component="wallet", chain="solana", network="mainnet",
                                       token_address=TOKEN, evaluated_at_utc=at(10)).source_identity == original.snapshot_id
    assert [row[0] for row in history_rows(history, "wallet")] == [at(2), at(2)]
    for timestamp, expected in ((899, "PARTIAL"), (900, "MISSING")):
        seconds[0] = timestamp
        assert final(acquirer, market_candidate(timestamp), "migration").availability == expected
        materialized = materialize_migration_v1(
            history=history, identity=SignalEvaluationIdentityV1("solana", "mainnet", TOKEN),
            evaluated_at_utc=at(timestamp),
        )
        assert materialized.status == ("CONNECTED" if timestamp == 899 else "STALE")
    assert len(history_rows(history, "migration")) == 1
    compare_feature_page_v1(acquirer.evidence_store.path, EvidenceTimeV1(at(900), "checkpoint"), {})
    with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as proof:
        assert full_audit_v1(proof, proof.head(), {})["status"] == "MATCH"


def test_local_lineage_binds_only_immutable_source_fields(acquisition, tmp_path):
    acquirer, history, seconds = acquisition
    path = acquirer.intelligence_db = tmp_path / "intelligence.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        ensure_intelligence_schema(db)
        relation = {"chain": "sol", "token": TOKEN, "source_wallet": "a", "target_wallet": "b",
                    "relation_type": "same_source", "source": "rpc", "first_seen": at(1), "last_seen": at(1)}
        with db:
            save_wallet_relation(db, relation)
        seconds[0] = 10
        original = final(acquirer, market_candidate(10), "lineage")
        with db:
            save_wallet_relation(db, {**relation, "last_seen": at(15), "confidence": 0.1, "evidence": {"changed": True}})
        with pytest.raises(sqlite3.IntegrityError, match="source fields are immutable"), db:
            db.execute("UPDATE wallet_relations SET first_seen=?", (at(15),))
    seconds[0] = 20
    snapshot = final(acquirer, market_candidate(20), "lineage")
    assert original.observed_at_utc == snapshot.observed_at_utc == at(1)
    assert original.normalized_feature_values == snapshot.normalized_feature_values
    assert len(history_rows(history, "lineage")) == 1


def test_cached_creator_uses_pinned_new_and_corrected_labels(acquisition, tmp_path):
    from tests.unit.test_live_feature_evidence_acquisition_v1 import MetadataRpcOpener

    acquirer, history, seconds = acquisition
    acquirer.solana_rpc = SolanaTokenEvidenceClientV1(
        opener=MetadataRpcOpener(), wall_clock=lambda: at(seconds[0]), monotonic_clock=lambda: seconds[0],
    )
    acquirer.developer_memory = memory = DeveloperMemoryStoreV1(tmp_path / "memory.sqlite3", created_at_utc=at(-10))
    try:
        memory.record_creator(chain="solana", token_address=OTHER_TOKEN, observed_at_utc=at(-10),
                              identity={"creator_identity": TOKEN, "creator_identity_type": "metadata_verified_creator"})
        original = final(acquirer, market_candidate(0), "developer")
        assert original.normalized_feature_values["labeled_count"] == 0
        with closing(sqlite3.connect(memory.path)) as db, db:
            record_outcome(db, dev_token_id=1, available_at=at(10), outcome=DevTokenOutcome("SUCCESS", labeled_at=at(5)))
        seconds[0] = 10
        labeled = final(acquirer, market_candidate(10), "developer")
        assert (labeled.normalized_feature_values["success_rate"], labeled.observed_at_utc) == (1.0, at(0))
        assert CACHE_OBSERVATION_REUSED in labeled.reason_codes
        with closing(sqlite3.connect(memory.path)) as db, db:
            record_outcome(db, dev_token_id=1, available_at=at(30), outcome=DevTokenOutcome("RUG", labeled_at=at(5)))
            record_outcome(db, dev_token_id=1, available_at=at(31), outcome=DevTokenOutcome("RUG", labeled_at=at(5)))
            assert db.execute("SELECT COUNT(*) FROM dev_outcome_versions").fetchone()[0] == 2
        seconds[0] = 20
        assert final(acquirer, market_candidate(20), "developer").normalized_feature_values["success_rate"] == 1
        seconds[0] = 30
        corrected = final(acquirer, market_candidate(30), "developer")
        assert (corrected.normalized_feature_values["rug_rate"], corrected.observed_at_utc) == (1.0, at(0))
        identity = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)
        for timestamp, status in ((7 * 86400, "CONNECTED"), (7 * 86400 + 1, "STALE")):
            assert materialize_developer_v1(history, identity=identity, evaluated_at_utc=at(timestamp)).status == status
        assert len(history_rows(history, "developer")) == 3
        with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as proof:
            row = proof.entry("history", rpc_history_ref(proof, corrected))
            assert {edge["reference"]["role"] for edge in row.payload()["sample"]["inputs"]} == {
                "metadata_account", "developer_cohort",
            }
            assert full_audit_v1(proof, proof.head(), {})["status"] == "MATCH"
    finally:
        memory.close()


def test_gmgn_field_reuses_its_own_clock_and_future_data_stays_context(acquisition, tmp_path):
    acquirer, history, seconds = acquisition
    path = acquirer.intelligence_db = tmp_path / "intelligence.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        ensure_intelligence_schema(db)
        def add_wallet(timestamp):
            with db:
                save_wallet_event(db, {
                    "chain": "sol", "wallet": str(timestamp), "token": TOKEN, "event_type": "BUY",
                    "amount_usd": 1, "timestamp": at(timestamp), "tx_hash": str(timestamp), "source": "rpc",
                })
        add_wallet(-10)

        class Client:
            def run(self, args):
                payload = {"address": TOKEN, "wallet_tags_stat": {"smart_wallets": "3"}, "dev": {
                    "creator_address": "external", "creator_open_count": "12",
                }}
                return GMGNResponse(payload, "", "", 0)

        provider_clock = [0]
        acquirer.gmgn = GMGNEvidenceProviderV1(
            client=Client(), enabled=True, min_interval_seconds=0, cache_ttl_seconds=1,
            max_requests_per_minute=20, wall_clock=lambda: at(provider_clock[0]),
            monotonic_clock=lambda: seconds[0],
        )
        payload = {"address": "primary", "token_count": 2}
        primary = AcquiredComponentV1(payload, payload, "PARTIAL", 0.7, "local_creator", "local",
                                      observed_at_utc=at(-86400))
        options = {"component_inputs": {"developer": primary}}

        first = final(acquirer, market_candidate(0), "wallet", **options)
        assert first.observed_at_utc == at(-10)
        assert first.normalized_feature_values["known_quality_wallet_count"] == 3
        assert final(acquirer, market_candidate(0), "developer").observed_at_utc == at(-86400)
        add_wallet(10)
        provider_clock[0] = seconds[0] = 10
        second = final(acquirer, market_candidate(10), "wallet", **options)
        assert second.observed_at_utc == at(0)
        assert second.normalized_feature_values["wallet_count"] == 2
        assert second.normalized_feature_values["known_quality_wallet_count"] == 3
        provider_clock[0], seconds[0] = 100, 20
        safe = final(acquirer, market_candidate(20), "wallet", **options)
        assert safe.observed_at_utc == at(10) and safe.provider == "local"
        assert "known_quality_wallet_count" not in safe.normalized_feature_values
        assert len(history_rows(history, "developer")) == 1
        with open_comparison_journal_v1(acquirer.evidence_store.path, FEATURE_STREAM, readonly=True) as proof:
            assert full_audit_v1(proof, proof.head(), {})["status"] == "MATCH"
            fields = [row for row in proof.page(0, proof.head().sequence) if row.kind == "history"
                      and row.payload()["sample"]["source"]["fact"] == "known_quality_wallet_count"]
            assert len(fields) == 1 and fields[0].payload()["sample"]["observed"]["at_utc"] == at(0)


@pytest.mark.parametrize("chain,namespace,token", [
    ("solana", "SOL", TOKEN), ("robinhood", "ROBINHOOD", "0x" + "a" * 40),
])
@pytest.mark.parametrize("full_scan", [False, True])
def test_price_only_anchor_preserves_projection_times_and_history(acquisition, tmp_path, chain, namespace, token, full_scan):
    from m3m3.decision.intake_bridge_contract_v1 import DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1
    from m3m3.decision.materializers.activity_materializer_v1 import materialize_activity_v1
    from m3m3.decision.materializers.liquidity_materializer_v1 import materialize_liquidity_v1
    from m3m3.decision.materializers.market_materializer_v1 import materialize_market_v1
    from m3m3.decision.outcome_observation_v1 import FusedMarketEvidenceReaderV1
    from m3m3.fusion.v1 import FusionPolicyV1

    acquirer, history, seconds = acquisition
    original = SourceObservation("a" * 64, namespace, token, at(0), GECKO_POOL_SOURCE_IDENTIFIER, {
        name: ObservationValue.observed(value, unit="count", source_path=f"$.{name}", observed_at=at(0))
        for name, value in (("holder_count", 200), ("buy_count_24h", 6), ("sell_count_24h", 3))
    } | {name: ObservationValue.observed(value, unit="USD", source_path=f"$.{name}", observed_at=at(0))
         for name, value in (("price_usd", 1), ("liquidity_usd", 20000))}, available_at_utc=at(0))
    price = SourceObservation("b" * 64, namespace, token, at(60), TOKEN_INFO_SOURCE_IDENTIFIER, {
        "price_usd": ObservationValue.observed(2, unit="USD", source_path="$.price", observed_at=at(60)),
    }, available_at_utc=at(80))
    cap = SourceObservation("c" * 64, namespace, token, at(300), TOKEN_INFO_SOURCE_IDENTIFIER, {
        "market_cap_usd": ObservationValue.observed(100000, unit="USD", source_path="$.cap", observed_at=at(300)),
    }, available_at_utc=at(310))
    fused_db = tmp_path / "fused.sqlite3"
    loader = IncrementalFusedCandidateLoaderV1(fused_db)
    identity = SignalEvaluationIdentityV1(chain, "mainnet", token)
    with (closing(open_fused_v1(fused_db)) as connection,
          DurableDecisionIntakeBridgeV1(root=tmp_path / "intake", chain=chain, network="mainnet",
              sources=DurableDecisionIntakeSourcePathsV1(fused_snapshots=fused_db),
              policy=DurableDecisionIntakePolicyV1(trigger_every_snapshot=True),
              code_head="a" * 40, allow_test_root=True, _full_scan_reference=full_scan) as bridge):
        for timestamp, published, received, sources in (
            (0, 0, 0, (original,)), (60, 82, 90, (original, price)), (300, 312, 320, (original, price, cap)),
        ):
            seconds[0] = received
            fused = fuse_observations(sources, fused_at_utc=at(timestamp), published_at_utc=at(published),
                                     source_cutoff_utc=sources[-1].available_at_utc, policy=FusionPolicyV1(900))
            for name in ("holder_count", "buy_count_24h", "sell_count_24h", "liquidity_usd"):
                assert fused.snapshot.features[name].source_observed_at == at(0)
            share = fused.snapshot.features["buy_tx_share_24h"]
            assert (share.value, share.operands, share.source_observed_at) == (2 / 3, ("buy_count_24h", "sell_count_24h"), at(0))
            assert share.derivation_version
            with connection:
                append_fused_snapshot(connection, fused)
            if timestamp == 60:
                before = bridge.state.ordered_triggers()
                bridge.process_cycle(evaluated_at_utc=at(81))
                assert bridge.state.ordered_triggers() == before
                result = materialize_market_v1(history=None, connection=connection, identity=identity, evaluated_at_utc=at(81))
                assert result.source.payload.features["price_usd"].value == 1
            bridge.process_cycle(evaluated_at_utc=at(received))
            acquirer.acquire(loader.load())
        for direct in (False, True):
            options = {"history": None if direct else bridge.history, "connection": connection if direct else None,
                       "identity": identity, "evaluated_at_utc": at(320)}
            holder = materialize_holder_v1(**options)
            activity = materialize_activity_v1(event_store=None, trade_store=None, **options)
            liquidity = materialize_liquidity_v1(**options)
            market = materialize_market_v1(**options)
            assert holder.source.observed_at_utc == activity.source.observed_at_utc == at(0)
            assert market.status == liquidity.status == "STALE"
            assert market.source.projection_references["price_usd"]["observed_at_utc"] == at(60)
            assert liquidity.source.projection_references["liquidity_usd"]["observation_id"] == original.observation_id
            if not direct:
                liquidity_history_id = liquidity.source_record_id
        with closing(sqlite3.connect(bridge.paths.state_db)) as db:
            raw, = db.execute("SELECT payload_json FROM decision_intake_risk_context_v1 WHERE available_at_utc=? LIMIT 1", (at(320),)).fetchone()
            risk = json.loads(raw)
            assert risk["known_fields"]["market"]["liquidity_observed_at_utc"] == at(0)
            assert risk["provenance"]["market_source_records"]["liquidity"]["record_id"] == liquidity_history_id
        with closing(sqlite3.connect(bridge.paths.history_db)) as db:
            assert db.execute("SELECT component,COUNT(*) FROM signal_source_history_v1 WHERE component IN ('activity','holder') "
                              "GROUP BY component ORDER BY component").fetchall() == [("activity", 1), ("holder", 1)]

    with FusedMarketEvidenceReaderV1(fused_db) as evidence:
        window = dict(chain=chain, network="mainnet", token_address=token, at_utc=at(60), tolerance_seconds=0)
        assert evidence.first_at_or_after(**window, available_through_utc=at(81)) is None
        target = evidence.first_at_or_after(**window, available_through_utc=at(82))
        assert (target.source_observation_id, target.observed_at_utc, target.available_at_utc) == (price.observation_id, at(60), at(82))
        assert evidence.first_at_or_after(**{**window, "at_utc": at(300)}, available_through_utc=at(320)) is None
        points = evidence.series(chain=chain, network="mainnet", token_address=token, from_utc=at(0), through_utc=at(320))
        assert len(points) == 2
    with closing(sqlite3.connect(history.path)) as db:
        assert db.execute("SELECT observed_at_utc FROM signal_source_history_v1 WHERE component='activity'").fetchall() == [(at(0),)]
