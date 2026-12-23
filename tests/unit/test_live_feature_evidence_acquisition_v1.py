from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import replace
from decimal import Decimal
from email.message import Message
from io import BytesIO
from pathlib import Path
import base64
import hashlib
import json
import sqlite3
from threading import Event, Lock
import time
from urllib.error import HTTPError

import pytest

from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    AcquiredComponentV1, EvidenceCandidateV1, LiveFeatureEvidenceAcquirerV1,
    load_fused_candidates_v1, load_local_component_inputs_v1,
)
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.dev_reputation.repository import ensure_schema as ensure_dev_schema
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1
from m3m3.decision.adapters.security_signal_adapter_v1 import adapt_security_signals_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1, materialize_and_fuse_v1,
)
from m3m3.events.feature_evidence_v1 import (
    CACHE_OBSERVATION_REUSED, CandidateAcquisitionGateV1, FeatureEvidenceSnapshotV1,
)
from m3m3.events.wallet_performance_profile_v1 import (
    WalletHorizonPerformanceV1, WalletPerformanceProfileV1,
)
from m3m3.ingestion.gmgn.evidence_provider_v1 import GMGNEvidenceProviderV1
from m3m3.ingestion.solana.token_evidence_v1 import (
    SolanaTokenEvidenceClientV1, _base58_decode,
)
from m3m3.providers import (
    ProviderCooldownActive, ProviderRateLimited, ProviderUnavailable, RetryPolicy,
)
from m3m3.providers.acquisition_limit import AcquisitionLimit
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.fused_v1 import open_fused_v1
from m3m3.storage.schema import ensure_intelligence_schema
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


T0 = "2026-10-21T10:00:00Z"
T1 = "2026-10-21T10:01:00Z"
T2 = "2026-10-21T10:02:00Z"
TOKEN = "So11111111111111111111111111111111111111112"


def candidate(token: str = TOKEN) -> EvidenceCandidateV1:
    return EvidenceCandidateV1(
        "solana", "mainnet", token, T0, f"snapshot:{token}", "a" * 64,
        {"buy_count_24h": 6, "sell_count_24h": 2, "swap_count_24h": 8,
         "volume_1h_usd": 25.0, "volume_24h_usd": 100.0},
    )


def snapshot(**changes) -> FeatureEvidenceSnapshotV1:
    values = {
        "component_name": "holder", "chain": "solana", "network": "mainnet",
        "token_address": TOKEN, "evaluated_at_utc": T1, "observed_at_utc": T0,
        "materialized_at_utc": T1, "source_cutoff_utc": T0,
        "source": "fixture", "provider": "fixture", "source_identity": "source:1",
        "availability": "PARTIAL", "quality": 0.5,
        "normalized_feature_values": {"returned_holders": 2},
        "raw_evidence_references": ("raw:1",), "reason_codes": ("COUNT_ONLY",),
        "acquisition_id": "acquisition:1",
    }
    values.update(changes)
    return FeatureEvidenceSnapshotV1(**values)


class FakeRpc:
    def __init__(self, *, failure: Exception | None = None, delay: float = 0.0):
        self.failure = failure
        self.delay = delay
        self.calls = 0
        self.active = 0
        self.max_active = 0
        self.lock = Lock()

    def acquire(self, _mint):
        with self.lock:
            self.calls += 1
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            if self.delay:
                time.sleep(self.delay)
            if self.failure:
                raise self.failure
            return {
                "holder": {"returned_holders": 2, "top5_concentration": 75.0,
                           "top10_concentration": 75.0, "top20_concentration": 75.0},
                "security": {"chain": "solana", "token_program": "TokenProgram",
                             "mint_authority_disabled": True,
                             "freeze_authority_disabled": True,
                             "is_initialized": True, "decimals": 6,
                             "raw_supply": "1000"},
                "provenance": {"provider": "solana_rpc", "operations": ["bounded"]},
            }
        finally:
            with self.lock:
                self.active -= 1

    def acquire_security(self, mint):
        return self.acquire(mint)["security"]

    def acquire_holder(self, mint):
        return self.acquire(mint)["holder"]

    def status(self):
        return {"provider": "solana_rpc", "cache_hits": 0,
                "health": {"requests_started": self.calls, "successes": self.calls,
                           "failures": 0, "consecutive_failures": 0}}


class Response:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return None

    def read(self, _limit):
        return self.payload


class RpcOpener:
    def __init__(self, failures=0, malformed=False):
        self.calls = 0
        self.failures = failures
        self.malformed = malformed

    def __call__(self, request, timeout):
        del timeout
        self.calls += 1
        if self.calls <= self.failures:
            headers = Message(); headers["Retry-After"] = "0"
            raise HTTPError(request.full_url, 429, "limited", headers, None)
        value = json.loads(request.data)
        if self.malformed:
            return Response({"jsonrpc": "2.0", "id": value["id"], "result": {"value": "bad"}})
        method = value["method"]
        if method == "getAccountInfo":
            result = {"value": {"owner": "TokenProgram", "data": {"parsed": {"info": {
                "mintAuthority": None, "freezeAuthority": None,
                "isInitialized": True, "decimals": 6,
            }}}}}
        elif method == "getTokenSupply":
            result = {"value": {"amount": "1000", "decimals": 6}}
        else:
            result = {"value": [
                {"address": "a", "amount": "500"},
                {"address": "b", "amount": "250"},
            ]}
        return Response({"jsonrpc": "2.0", "id": value["id"], "result": result})


class LargestAccounts429Opener(RpcOpener):
    def __call__(self, request, timeout):
        value = json.loads(request.data)
        if value["method"] == "getTokenLargestAccounts":
            self.calls += 1
            headers = Message(); headers["Retry-After"] = "60"
            raise HTTPError(request.full_url, 429, "limited", headers, None)
        return super().__call__(request, timeout)


class ToggleLargestAccountsOpener(RpcOpener):
    def __init__(self):
        super().__init__()
        self.fail_largest = False

    def __call__(self, request, timeout):
        value = json.loads(request.data)
        if self.fail_largest and value["method"] == "getTokenLargestAccounts":
            self.calls += 1
            headers = Message(); headers["Retry-After"] = "60"
            raise HTTPError(request.full_url, 429, "limited", headers, None)
        return super().__call__(request, timeout)


def _metadata_bytes(*, creator: str = TOKEN) -> bytes:
    def text(value: str) -> bytes:
        encoded = value.encode()
        return len(encoded).to_bytes(4, "little") + encoded
    return b"\x04" + _base58_decode(TOKEN) + _base58_decode(TOKEN) + b"".join((
        text("Wrapped SOL"), text("SOL"), text("https://example.invalid/meta.json"),
        (0).to_bytes(2, "little"), b"\x01", (1).to_bytes(4, "little"),
        _base58_decode(creator), b"\x01", b"\x64",
    ))


class MetadataRpcOpener(RpcOpener):
    def __call__(self, request, timeout):
        value = json.loads(request.data)
        if value["method"] == "getAccountInfo" and value["params"][1]["encoding"] == "base64":
            self.calls += 1
            result = {"value": {"data": [base64.b64encode(_metadata_bytes()).decode(), "base64"]}}
            return Response({"jsonrpc": "2.0", "id": value["id"], "result": result})
        return super().__call__(request, timeout)


def make_acquirer(tmp_path, rpc=None, *, concurrency=2, max_candidates=4):
    evidence = FeatureEvidenceStoreV1(tmp_path / "evidence.sqlite3")
    history = SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3")
    value = LiveFeatureEvidenceAcquirerV1(
        evidence_store=evidence, source_history_store=history, solana_rpc=rpc,
        gate=CandidateAcquisitionGateV1(max_candidates), max_concurrency=concurrency,
        clock=lambda: T1,
    )
    return value, evidence, history


def test_acquisition_at_t_and_future_evidence_rejected():
    value = snapshot()
    assert value.observed_at_utc <= value.evaluated_at_utc
    with pytest.raises(ValueError, match="future evidence"):
        snapshot(observed_at_utc=T2)
    with pytest.raises(ValueError, match="future source cutoff"):
        snapshot(source_cutoff_utc=T2)


def test_append_only_store_is_idempotent_and_immutable(tmp_path):
    with FeatureEvidenceStoreV1(tmp_path / "e.sqlite3") as store:
        value = snapshot()
        assert store.append(value) == store.append(value)
        with pytest.raises(Exception, match="append-only"):
            store._connection.execute("UPDATE feature_evidence_snapshot_v1 SET quality=0")


def test_solana_rpc_parses_holder_partial_and_chain_security():
    opener = RpcOpener()
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=opener, max_requests_per_minute=6,
    )
    value = client.acquire(TOKEN)
    assert value["holder"]["returned_holders"] == 2
    assert value["holder"]["top5_concentration"] == 75.0
    assert value["security"]["mint_authority_disabled"] is True
    assert opener.calls == 3


@pytest.mark.parametrize("bounded", [False, True])
def test_rate_limit_enters_cooldown_without_retry_storm(bounded):
    opener = RpcOpener(failures=1)
    sleeps = []
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=opener, sleep=sleeps.append,
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0, max_delay_seconds=0),
        max_requests_per_minute=8,
    )
    limit = AcquisitionLimit(time.monotonic() + 5) if bounded else None
    with pytest.raises(ProviderRateLimited):
        client.acquire_security(TOKEN, limit=limit)
    with pytest.raises(ProviderCooldownActive):
        client.acquire_security(TOKEN, limit=limit)
    assert opener.calls == 1
    assert sleeps == []
    assert client.status()["health"]["rate_limited"] == 1
    assert client.status()["health"]["suppressed_requests"] == 1


def test_cache_deduplicates_provider_requests():
    opener = RpcOpener()
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=opener, max_requests_per_minute=6,
    )
    first, second = client.acquire(TOKEN), client.acquire(TOKEN)
    assert first["holder"]["top10_concentration"] == second["holder"]["top10_concentration"]
    assert first["security"]["mint_authority_disabled"] == second["security"]["mint_authority_disabled"]
    assert opener.calls == 3
    assert client.status()["cache_hits"] == 3


def test_holder_429_is_fail_soft_and_second_request_is_suppressed():
    opener = LargestAccounts429Opener()
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=opener, max_requests_per_minute=8,
    )
    first = client.acquire_holder(TOKEN)
    second = client.acquire_holder(TOKEN)
    assert first["evidence_level"] == second["evidence_level"] == 0
    assert first["provider_reason_code"] == "PROVIDER_RATE_LIMITED"
    assert second["provider_reason_code"] == "PROVIDER_RATE_LIMIT_COOLDOWN"
    assert opener.calls == 2
    health = client.status()["health"]
    assert health["rate_limited"] == 1
    assert health["suppressed_requests"] == 1


def test_holder_stale_cache_is_reused_explicitly_during_429_cooldown():
    now = [0.0]
    opener = ToggleLargestAccountsOpener()
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=opener, max_requests_per_minute=8,
        monotonic_clock=lambda: now[0],
    )
    assert client.acquire_holder(TOKEN)["evidence_freshness"] == "FRESH"
    now[0] = 301.0
    opener.fail_largest = True
    stale = client.acquire_holder(TOKEN)
    suppressed = client.acquire_holder(TOKEN)
    assert stale["evidence_level"] == suppressed["evidence_level"] == 2
    assert stale["evidence_freshness"] == suppressed["evidence_freshness"] == "STALE"
    assert opener.calls == 4
    health = client.status()["health"]
    assert health["rate_limited"] == 1
    assert health["stale_cache_hits"] == 2


@pytest.mark.parametrize("operation", ["getTokenSupply", "getTokenLargestAccounts"])
def test_holder_degrades_if_either_input_refresh_fails(operation):
    age = [0.0]
    wall = [T1]
    valid = RpcOpener()

    def opener(request, timeout):
        if age[0] and json.loads(request.data)["method"] == operation:
            return nullcontext(BytesIO(b"{"))
        return valid(request, timeout)

    rpc = SolanaTokenEvidenceClientV1(
        opener=opener, monotonic_clock=lambda: age[0], wall_clock=lambda: wall[0],
        retry_policy=RetryPolicy(max_attempts=1),
    )
    original = rpc.acquire_holder(TOKEN)
    age[0], wall[0] = 330.0, T2
    result = rpc.acquire_holder(TOKEN)
    assert result["evidence_freshness"] == "STALE"
    assert result["provider_reason_code"] == "PROVIDER_UNAVAILABLE"
    assert result["observed_at_utc"] == original["observed_at_utc"]
    assert result["cache_age_seconds"] == 330


def test_failed_metadata_refresh_keeps_cached_identity_time(tmp_path):
    age = [0.0]
    wall = [T1]
    valid = MetadataRpcOpener()

    def opener(request, timeout):
        if age[0] and json.loads(request.data)["params"][1].get("encoding") == "base64":
            return nullcontext(BytesIO(b"{"))
        return valid(request, timeout)

    rpc = SolanaTokenEvidenceClientV1(
        opener=opener, monotonic_clock=lambda: age[0], wall_clock=lambda: wall[0],
        retry_policy=RetryPolicy(max_attempts=1),
    )
    acquirer, evidence, history = make_acquirer(tmp_path, rpc)
    try:
        original = acquirer._rpc_components(candidate())["developer"]
        age[0], wall[0] = 901.0, T2
        acquirer.clock = lambda: T2
        refreshed = acquirer._rpc_components(candidate())["developer"]
        assert refreshed.payload is None
        assert refreshed.availability == "DEGRADED"
        assert {"PROVIDER_UNAVAILABLE", "STALE_BUT_VALID_CACHE"} <= set(refreshed.reason_codes)
        assert refreshed.observed_at_utc == original.observed_at_utc == refreshed.source_cutoff_utc
        assert refreshed.normalized_values["creator_identity"] == TOKEN
    finally:
        evidence.close()
        history.close()


@pytest.mark.parametrize("pressure", [False, True], ids=["fresh-cache", "budget-pressure"])
def test_rpc_cache_keeps_original_history_identity(tmp_path, pressure):
    age = [0.0]
    wall = [T1]
    opener = MetadataRpcOpener()
    rpc = SolanaTokenEvidenceClientV1(
        opener=opener, monotonic_clock=lambda: age[0], wall_clock=lambda: wall[0],
        max_requests_per_minute=4,
    )
    acquirer, evidence, history = make_acquirer(tmp_path, rpc)
    acquirer.clock = lambda: wall[0]
    try:
        token = candidate()
        original = {row.component_name: row for row in acquirer.acquire_candidate(token)}
        assert opener.calls == 4
        age[0], wall[0] = (330 if pressure else 15), T2
        if pressure:
            for _ in range(4):
                assert rpc.runtime.budget.try_acquire().allowed
        rows = acquirer.acquire_candidate(replace(token, observed_at_utc=T2, source_identity="snapshot:new"))
        for row in rows:
            if row.component_name not in {"security", "holder", "developer"}:
                continue
            before = original[row.component_name]
            assert row.observed_at_utc == row.source_cutoff_utc == before.observed_at_utc
            assert CACHE_OBSERVATION_REUSED in row.reason_codes
            record = history.latest_at_or_before(
                component=row.component_name, chain=row.chain, network=row.network,
                token_address=row.token_address, evaluated_at_utc=T2,
            )
            assert record.source_identity == before.snapshot_id
        assert opener.calls == 4
    finally:
        evidence.close()
        history.close()


def test_solana_metadata_creator_identity_is_structured_and_at_t():
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=MetadataRpcOpener(), max_requests_per_minute=8,
    )
    identity = client.acquire_creator_identity(TOKEN)
    assert identity["address"] == TOKEN
    assert identity["creator_identity_type"] == "metadata_verified_creator"
    assert identity["metadata_verified_creator_count"] == 1


def test_malformed_provider_response_fails_closed():
    client = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=RpcOpener(malformed=True),
    )
    with pytest.raises(Exception, match="malformed"):
        client.acquire(TOKEN)


def test_provider_unavailable_is_degraded_not_zero(tmp_path):
    acquirer, evidence, history = make_acquirer(
        tmp_path, FakeRpc(failure=ProviderUnavailable("offline")),
    )
    try:
        rows = acquirer.acquire_candidate(candidate())
        states = {row.component_name: row.availability for row in rows}
        assert states["holder"] == states["security"] == "DEGRADED"
        assert next(row for row in rows if row.component_name == "holder").normalized_feature_values == {}
    finally:
        evidence.close(); history.close()


def test_holder_failure_does_not_discard_successful_security(tmp_path):
    class SplitRpc(FakeRpc):
        def acquire_security(self, _mint):
            return {
                "chain": "solana", "token_program": "TokenProgram",
                "mint_authority_disabled": True, "freeze_authority_disabled": True,
                "is_initialized": True, "decimals": 6,
            }

        def acquire_holder(self, _mint):
            raise ProviderRateLimited("largest accounts limited")

    acquirer, evidence, history = make_acquirer(tmp_path, SplitRpc())
    try:
        rows = acquirer.acquire_candidate(candidate())
        states = {row.component_name: row.availability for row in rows}
        assert states["security"] == "AVAILABLE"
        assert states["holder"] == "DEGRADED"
        assert history.latest_at_or_before(
            component="security", chain="solana", network="mainnet",
            token_address=TOKEN, evaluated_at_utc=T1,
        ) is not None
    finally:
        evidence.close(); history.close()


def test_holder_security_and_activity_snapshots_project_to_history(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc())
    try:
        rows = acquirer.acquire_candidate(candidate())
        states = {row.component_name: row.availability for row in rows}
        assert states["holder"] == "AVAILABLE"
        assert states["security"] == "AVAILABLE"
        assert states["activity"] == "PARTIAL"
        assert history.latest_at_or_before(
            component="holder", chain="solana", network="mainnet",
            token_address=TOKEN, evaluated_at_utc=T1,
        ) is not None
    finally:
        evidence.close(); history.close()


@pytest.mark.parametrize("availability", ["AVAILABLE", "PARTIAL"])
@pytest.mark.parametrize("exclusion", [None, "POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"])
def test_payload_absent_preserves_explicit_safety_exclusions(tmp_path, availability, exclusion):
    acquirer, evidence, history = make_acquirer(tmp_path)
    try:
        rows = acquirer.acquire_candidate(candidate(), component_inputs={
            "holder": AcquiredComponentV1(
                None, {"holder_count": 10}, availability, 0.8, "local_holder", "local",
                reason_codes=(exclusion,) if exclusion else (),
            ),
        })
        holder = next(row for row in rows if row.component_name == "holder")
        assert holder.availability == (availability if exclusion else "MISSING")
        assert holder.reason_codes == ((exclusion,) if exclusion else ("PAYLOAD_ABSENT",))
        assert history.latest_at_or_before(
            component="holder", chain="solana", network="mainnet",
            token_address=TOKEN, evaluated_at_utc=T1,
        ) is None
    finally:
        evidence.close(); history.close()


def test_payload_without_provider_observation_time_projects_at_acquisition_finish(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path)
    payload = {"holder_count": 10}
    try:
        rows = acquirer.acquire_candidate(candidate(), component_inputs={
            "holder": AcquiredComponentV1(payload, payload, "AVAILABLE", 0.8, "local_holder", "local"),
        })
        holder = next(row for row in rows if row.component_name == "holder")
        assert holder.availability == "AVAILABLE"
        assert holder.evaluated_at_utc == "2026-10-21T10:01:00.000000Z"
        assert holder.observed_at_utc == holder.evaluated_at_utc == holder.source_cutoff_utc
        record = history.latest_at_or_before(
            component="holder", chain="solana", network="mainnet",
            token_address=TOKEN, evaluated_at_utc=T1,
        )
        assert record is not None
        assert record.source_identity == holder.snapshot_id
        assert record.observed_at_utc == holder.observed_at_utc
    finally:
        evidence.close(); history.close()


def test_history_write_failure_leaves_published_final(tmp_path, monkeypatch):
    acquirer, evidence, history = make_acquirer(tmp_path)

    def fail_history_write(**_):
        raise sqlite3.OperationalError("injected history write failure")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(history, "append", fail_history_write)
            with pytest.raises(sqlite3.OperationalError, match="injected history write failure"):
                acquirer.acquire_candidate(candidate())
            published, = (row for row in evidence.snapshots() if row.availability != "PENDING")
            assert published.component_name == "activity"
            assert published.availability == "PARTIAL"
        rows = acquirer.acquire_candidate(candidate())
        activity = next(row for row in rows if row.component_name == "activity")
        assert activity.snapshot_id == published.snapshot_id
        assert history.latest_at_or_before(
            component="activity", chain="solana", network="mainnet",
            token_address=TOKEN, evaluated_at_utc=T1,
        ) is None
        assert evidence.replay()["status"] == "MATCH"
    finally:
        evidence.close(); history.close()


def _wallet_profile():
    horizon = WalletHorizonPerformanceV1(
        300, 1, 0, 1, 0, 0, 0, 0, None, 0, 0, 0, None,
        None, None, None, 0, 0, 0, 0, 0, 0, 0, None, 0, (),
    )
    return (WalletPerformanceProfileV1(
        "sol", "wallet-a", 1, 1, 0, 1, T0, T0, (horizon,),
    ),)


def test_wallet_and_developer_snapshots_are_real_inputs(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc())
    developer = {"chain": "solana", "address": "creator-a", "token_count": 1,
                 "labeled_count": 0, "rug_rate": None, "failure_rate": None,
                 "success_rate": None, "outcomes": {"UNKNOWN": 1}}
    inputs = {
        "wallet": AcquiredComponentV1(_wallet_profile(), {"wallet_count": 1}, "PARTIAL", 0.6, "wallet_profiles_at_t", "local"),
        "developer": AcquiredComponentV1(developer, developer, "PARTIAL", 0.5, "dev_reputation_at_t", "local"),
    }
    try:
        rows = acquirer.acquire_candidate(candidate(), component_inputs=inputs)
        by_name = {row.component_name: row for row in rows}
        assert by_name["wallet"].normalized_feature_values["wallet_count"] == 1
        assert by_name["developer"].normalized_feature_values["address"] == "creator-a"
        assert history.latest_at_or_before(component="wallet", chain="solana", network="mainnet", token_address=TOKEN, evaluated_at_utc=T1)
        assert history.latest_at_or_before(component="developer", chain="solana", network="mainnet", token_address=TOKEN, evaluated_at_utc=T1)
    finally:
        evidence.close(); history.close()


def test_migration_evidence_projects_without_weak_coincidence(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc())
    migration = ({"chain": "solana", "source_token": "SourceToken",
                  "destination_token": TOKEN, "wallet_count": 2,
                  "capital_usd": 25.0, "confidence": 0.7,
                  "window_start": T0, "window_end": T1},)
    try:
        rows = acquirer.acquire_candidate(candidate(), component_inputs={
            "migration": AcquiredComponentV1(migration, migration[0], "AVAILABLE", 0.7, "canonical_cme", "local")
        })
        assert next(row for row in rows if row.component_name == "migration").availability == "AVAILABLE"
    finally:
        evidence.close(); history.close()


def test_security_semantics_are_chain_specific(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc())
    try:
        acquirer.acquire_candidate(candidate())
        record = history.latest_at_or_before(component="security", chain="solana", network="mainnet", token_address=TOKEN, evaluated_at_utc=T1)
        from m3m3.decision.materializers.codecs_v1 import decode_signal_source_payload_v1
        from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1
        payload = decode_signal_source_payload_v1("security", record.payload)
        source = SignalSourceBindingV1("solana", "mainnet", TOKEN, T1, "rpc", "v1", "id", payload)
        valid = adapt_security_signals_v1(source, identity=SignalEvaluationIdentityV1("solana", "mainnet", TOKEN), evaluated_at_utc=T1)
        wrong_chain_source = SignalSourceBindingV1(
            "robinhood", "mainnet", TOKEN, T1, "rpc", "v1", "id-rh", payload,
        )
        invalid = adapt_security_signals_v1(
            wrong_chain_source,
            identity=SignalEvaluationIdentityV1("robinhood", "mainnet", TOKEN),
            evaluated_at_utc=T1,
        )
        assert valid.facts["solana_mint_authority_disabled"].value is True
        active_authorities = dict(payload)
        active_authorities["mint_authority_disabled"] = False
        active_authorities["freeze_authority_disabled"] = False
        active_source = SignalSourceBindingV1(
            "solana", "mainnet", TOKEN, T1, "rpc", "v1", "id-active",
            active_authorities,
        )
        active = adapt_security_signals_v1(
            active_source,
            identity=SignalEvaluationIdentityV1("solana", "mainnet", TOKEN),
            evaluated_at_utc=T1,
        )
        assert active.hard_negative_flags == ()
        assert invalid.scores["security_score"].status.value == "INVALID"
    finally:
        evidence.close(); history.close()


def test_pending_and_late_evidence_do_not_rewrite_prior_history(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc())
    try:
        acquirer.acquire_candidate(candidate())
        first = history.latest_at_or_before(component="holder", chain="solana", network="mainnet", token_address=TOKEN, evaluated_at_utc=T1)
        assert first is not None
        assert sum(row.availability == "PENDING" for row in evidence.snapshots()) == 7
        assert history.latest_at_or_before(component="holder", chain="solana", network="mainnet", token_address=TOKEN, evaluated_at_utc=T0) is None
    finally:
        evidence.close(); history.close()


def test_offline_evidence_replay_and_restart_are_idempotent(tmp_path):
    rpc = FakeRpc()
    acquirer, evidence, history = make_acquirer(tmp_path, rpc)
    try:
        first = acquirer.acquire_candidate(candidate())
        row_count = len(evidence.snapshots())
        second = acquirer.acquire_candidate(candidate())
        assert tuple(row.snapshot_id for row in first) == tuple(row.snapshot_id for row in second)
        assert len(evidence.snapshots()) == row_count == 14
        assert len(evidence.plans()) == 1
        replay = evidence.replay()
        assert replay["status"] == "MATCH"
        assert replay["unresolved_pending"] == []
        assert replay["duplicate_finals"] == []
        assert replay["final_snapshot_count"] == 7
        assert rpc.calls == 2
    finally:
        evidence.close(); history.close()


def test_live_creator_identity_populates_developer_partial(tmp_path):
    rpc = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=MetadataRpcOpener(), max_requests_per_minute=12,
        wall_clock=lambda: T1,
    )
    acquirer, evidence, history = make_acquirer(tmp_path, rpc)
    try:
        rows = acquirer.acquire_candidate(candidate())
        developer = next(row for row in rows if row.component_name == "developer")
        assert developer.availability == "PARTIAL"
        assert developer.normalized_feature_values["creator_identity"] == TOKEN
        assert developer.normalized_feature_values["token_count"] == 0
        assert "CREATOR_IDENTITY_AVAILABLE" in developer.reason_codes
    finally:
        evidence.close(); history.close()


def test_replay_is_deterministic(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc())
    try:
        acquirer.acquire_candidate(candidate())
        repositories = SignalMaterializationRepositoriesV1(history=history)
        kwargs = dict(identity=SignalEvaluationIdentityV1("solana", "mainnet", TOKEN), evaluated_at_utc=T1, evaluation_id="same", repositories=repositories)
        one = materialize_and_fuse_v1(**kwargs)
        two = materialize_and_fuse_v1(**kwargs)
        assert one.fusion.provenance.result_digest == two.fusion.provenance.result_digest
    finally:
        evidence.close(); history.close()


def test_candidate_budget_and_concurrency_are_bounded(tmp_path):
    rpc = FakeRpc(delay=0.03)
    acquirer, evidence, history = make_acquirer(tmp_path, rpc, concurrency=2, max_candidates=3)
    try:
        rows = acquirer.acquire(tuple(candidate(f"token-{index}") for index in range(6)))
        assert rpc.calls == 6
        assert rpc.max_active <= 2
        assert len(rows) == 3 * 7
    finally:
        evidence.close(); history.close()


def test_candidate_queue_and_age_are_bounded_and_auditable(tmp_path):
    rpc = FakeRpc()
    acquirer, evidence, history = make_acquirer(tmp_path, rpc, max_candidates=1)
    acquirer.gate = CandidateAcquisitionGateV1(
        max_candidates_per_cycle=1, max_tokens_queued=2,
        max_evidence_age_seconds=60,
    )
    stale = EvidenceCandidateV1(
        "solana", "mainnet", "stale-token", "2026-10-21T09:00:00Z",
        "stale", "b" * 64, {"buy_count_24h": 1},
    )
    try:
        rows = acquirer.acquire((candidate("token-a"), candidate("token-b"), stale))
        assert len(rows) == 7
        assert acquirer.scheduler_stats["queued"] == 3
        assert acquirer.scheduler_stats["suppressed_queue_limit"] == 1
        assert acquirer.scheduler_stats["selected"] == 1
        assert rpc.max_active <= 1
    finally:
        evidence.close(); history.close()


def _chain_candidate(chain, token, observed=T0):
    return EvidenceCandidateV1(
        chain, "mainnet", token, observed, f"{chain}:{token}:{observed}", "c" * 64,
        {"buy_count_24h": 1},
    )


def test_queue_limit_does_not_starve_a_chain(tmp_path):
    # Regression: a lexical sort cut to the queue limit kept only "robinhood"
    # once it had >= max_tokens_queued tokens, so Solana RPC never ran.
    rpc = FakeRpc()
    acquirer, evidence, history = make_acquirer(tmp_path, rpc, max_candidates=8)
    robinhood = tuple(_chain_candidate("robinhood", f"0x{index:040x}") for index in range(70))
    solana = tuple(_chain_candidate("solana", f"sol-{index}") for index in range(5))
    try:
        rows = acquirer.acquire(robinhood + solana)
        chains = [row.chain for row in rows if row.component_name == "security"]
        assert chains.count("solana") == 4 and chains.count("robinhood") == 4
        assert rpc.calls == 4 * 2  # security + holder per Solana candidate only
    finally:
        evidence.close(); history.close()


def test_scheduler_prefers_fresh_candidates_over_lexical_order(tmp_path):
    acquirer, evidence, history = make_acquirer(tmp_path, FakeRpc(), max_candidates=1)
    acquirer.gate = CandidateAcquisitionGateV1(max_candidates_per_cycle=1, max_tokens_queued=1)
    older = _chain_candidate("solana", "aaa-lexically-first", T0)
    newer = _chain_candidate("solana", "zzz-lexically-last", T1)
    try:
        rows = acquirer.acquire((older, newer))
        assert {row.token_address for row in rows} == {"zzz-lexically-last"}
        assert acquirer.scheduler_stats["suppressed_queue_limit"] == 1
    finally:
        evidence.close(); history.close()


def test_fair_order_is_deterministic_and_interleaves_chains():
    rows = (
        _chain_candidate("solana", "s1", T0), _chain_candidate("robinhood", "r1", T1),
        _chain_candidate("solana", "s2", T1), _chain_candidate("robinhood", "r2", T0),
        _chain_candidate("robinhood", "r3", T1),
    )
    first = LiveFeatureEvidenceAcquirerV1._fair_order(rows)
    assert first == LiveFeatureEvidenceAcquirerV1._fair_order(tuple(reversed(rows)))
    assert [(row.chain, row.token_address) for row in first] == [
        ("robinhood", "r1"), ("solana", "s2"), ("robinhood", "r3"),
        ("solana", "s1"), ("robinhood", "r2"),
    ]


def test_candidate_gate_can_target_supported_chain(tmp_path):
    rpc = FakeRpc()
    acquirer, evidence, history = make_acquirer(tmp_path, rpc, max_candidates=2)
    acquirer.gate = CandidateAcquisitionGateV1(2, applicable_chains=("solana",))
    robinhood = EvidenceCandidateV1(
        "robinhood", "mainnet", "0xabc", T1, "rh", "b" * 64,
        {"buy_count_24h": 1},
    )
    try:
        rows = acquirer.acquire((robinhood, candidate()))
        assert {row.chain for row in rows} == {"solana"}
        assert rpc.calls == 2
    finally:
        evidence.close(); history.close()


def test_dashboard_reads_acquisition_health_and_component_evidence(tmp_path):
    run_id = "prospective-test"
    root = tmp_path / "data/shadow/feature_evidence/v6_8_7" / run_id
    with FeatureEvidenceStoreV1(root / "feature-evidence.sqlite3") as store:
        store.append(snapshot())
        store.append_provider_health("solana_rpc", T1, {
            "cache_hits": 2, "health": {"requests_started": 3, "successes": 3,
            "failures": 0, "rate_limited": 0, "consecutive_failures": 0,
            "failure_kinds": {}, "last_success": T1,
            "latency_p50_seconds": 0.1, "latency_p95_seconds": 0.2},
        })
    model = DashboardReadModelV1(tmp_path, run_id)
    assert model.providers()["providers"][0]["cache_hits"] == 2
    assert model.providers()["evidence_queue"] == {"pending": 0, "acquisition_attempts": 0}
    assert model.token(TOKEN)["evidence"]["holder"]["status"] == "PARTIAL"


def test_rpc_outage_retries_respect_twenty_second_cycle(tmp_path):
    calls = []
    lock = Lock()

    def opener(request, *, timeout):
        with lock:
            calls.append((time.monotonic(), timeout))
            index = len(calls)
        if index > 12:
            raise HTTPError(request.full_url, 429, "limited", {"Retry-After": "120"}, None)
        time.sleep(timeout)
        raise TimeoutError("simulated upstream timeout")

    rpc = SolanaTokenEvidenceClientV1(
        "https://rpc.invalid", opener=opener, timeout_seconds=12,
    )

    class NoGMGNCalls:
        def run(self, *_args, **_options):
            pytest.fail("RPC exhausted the deadline before GMGN")

    gmgn = GMGNEvidenceProviderV1(client=NoGMGNCalls(), enabled=True)
    candidates = tuple(candidate("1" * 31 + str(index)) for index in range(1, 9))
    with FeatureEvidenceStoreV1(tmp_path / "evidence.db") as evidence, \
            SignalSourceHistoryStoreV1(tmp_path / "history.db") as history:
        acquirer = LiveFeatureEvidenceAcquirerV1(
            evidence_store=evidence, source_history_store=history, solana_rpc=rpc, gmgn=gmgn,
            gate=CandidateAcquisitionGateV1(8),
            gmgn_cycle_seconds=20, clock=lambda: T1, max_concurrency=2,
        )
        started = time.monotonic()
        rows = acquirer.acquire(candidates)
        elapsed = time.monotonic() - started

    # The deadline bounds provider work. The selected batch still has to
    # persist its degraded evidence and provider health in SQLite.
    assert 19.9 <= elapsed < 21
    assert len(calls) == 4
    assert [timeout for _, timeout in calls[:2]] == [12, 12]
    assert all(6 < timeout < 8 for _, timeout in calls[2:])
    assert all(call_time - started < 20 for call_time, _ in calls)
    assert all(call_time + timeout - started < 20.05 for call_time, timeout in calls)
    assert "RATE_LIMITED" not in rpc.status()["health"]["failure_kinds"]
    provider_rows = [row for row in rows if row.provider == "solana_rpc"]
    assert len(provider_rows) == 3 * len(candidates)
    assert all(row.availability == "DEGRADED" and row.reason_codes == ("PROVIDER_LOCAL_BUDGET",)
               for row in provider_rows)
    print(f"acquisition with RPC timeout/retry simulation returned in {elapsed:.3f}s")


def test_rpc_late_response_cannot_become_usable_evidence(tmp_path):
    release = Event()
    entered = Event()
    timeouts = []
    normal_opener = RpcOpener()

    def opener(request, *, timeout):
        timeouts.append(timeout)
        entered.set()
        release.wait(4)
        return normal_opener(request, timeout)

    rpc = SolanaTokenEvidenceClientV1("https://rpc.invalid", opener=opener)
    try:
        with FeatureEvidenceStoreV1(tmp_path / "evidence.db") as evidence, \
                SignalSourceHistoryStoreV1(tmp_path / "history.db") as history:
            acquirer = LiveFeatureEvidenceAcquirerV1(
                evidence_store=evidence, source_history_store=history, solana_rpc=rpc,
                gmgn_cycle_seconds=0.5, clock=lambda: T1,
            )
            started = time.monotonic()
            rows = acquirer.acquire((candidate(),))
            assert time.monotonic() - started < 1
            assert entered.is_set() and len(timeouts) == 1 and 0 < timeouts[0] <= 0.5
            assert all(row.availability == "DEGRADED" for row in rows if row.provider == "solana_rpc")
    finally:
        release.set()
    assert rpc.runtime.cache.lookup("mint_account", TOKEN).state == "UNKNOWN"


def test_loading_candidates_does_not_mutate_source(tmp_path):
    path = tmp_path / "fused.sqlite3"
    connection = open_fused_v1(path); connection.close()
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    assert load_fused_candidates_v1(path) == ()
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_local_intelligence_loader_is_point_in_time_and_projects_components(tmp_path):
    path = tmp_path / "intelligence.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute(
        """CREATE TABLE tokens (
            id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL,
            address TEXT NOT NULL, first_seen TEXT NOT NULL,
            UNIQUE(chain,address))"""
    )
    ensure_dev_schema(connection)
    token_id = connection.execute(
        "INSERT INTO tokens(chain,address,first_seen) VALUES(?,?,?)",
        ("sol", TOKEN, T0),
    ).lastrowid
    dev_id = connection.execute(
        "INSERT INTO dev_entities(chain,address,first_seen,last_seen) VALUES(?,?,?,?)",
        ("sol", "creator-a", T0, T2),
    ).lastrowid
    connection.execute(
        """INSERT INTO dev_tokens
           (dev_id,token_id,role,first_seen,last_seen,outcome,labeled_at)
           VALUES(?,?,?,?,?,'SUCCESS',?)""",
        (dev_id, token_id, "creator", T0, T2, T2),
    )
    connection.executemany(
        """INSERT INTO wallet_events
           (chain,timestamp,wallet,token,event_type,amount_usd,tx_hash,source,created_at)
           VALUES(?,?,?,?,?,?,?,?,?)""",
        [
            ("sol", T0, "wallet-a", TOKEN, "BUY", 10.0, "tx-1", "rpc", T0),
            ("sol", T2, "wallet-b", TOKEN, "SELL", 20.0, "tx-2", "rpc", T2),
        ],
    )
    connection.execute(
        """INSERT INTO wallet_relations
           (chain,source_wallet,target_wallet,relation_type,token,first_seen,last_seen,
            observation_count,source)
           VALUES(?,?,?,?,?,?,?,?,?)""",
        ("sol", "creator-a", "wallet-a", "same_source", TOKEN, T0, T2, 99, "rpc"),
    )
    connection.execute(
        """INSERT INTO capital_migrations
           (chain,source_token,destination_token,window_start,window_end,wallet_count,
            capital_usd,confidence,created_at)
           VALUES(?,?,?,?,?,?,?,?,?)""",
        ("sol", "source-token", TOKEN, T0, T1, 2, 50.0, 0.8, T1),
    )
    connection.commit(); connection.close()
    before = hashlib.sha256(path.read_bytes()).hexdigest()

    values = load_local_component_inputs_v1(path, candidate(), evaluated_at_utc=T1)
    assert values["wallet"].normalized_values["wallet_count"] == 1
    assert values["activity"].availability == "AVAILABLE"
    assert values["activity"].normalized_values["sell_count"] == 0
    assert values["lineage"].normalized_values["same_source_count"] == 1
    assert values["lineage"].availability == "PARTIAL"
    assert values["lineage"].observed_at_utc == "2026-10-21T10:00:00.000000Z"
    assert values["migration"].normalized_values["wallet_count"] == 2
    assert values["developer"].normalized_values["labeled_count"] == 0
    assert values["developer"].normalized_values["success_rate"] is None
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before

    run_root = tmp_path / "run"
    run_root.mkdir()
    acquirer, evidence, history = make_acquirer(run_root, FakeRpc())
    acquirer.intelligence_db = path
    try:
        snapshots = acquirer.acquire_candidate(candidate())
        wallet_snapshot = next(row for row in snapshots if row.component_name == "wallet")
        assert wallet_snapshot.source_cutoff_utc == "2026-10-21T10:01:00.000000Z"
        repositories = SignalMaterializationRepositoriesV1(history=history)
        materialized = materialize_and_fuse_v1(
            identity=SignalEvaluationIdentityV1("solana", "mainnet", TOKEN),
            evaluated_at_utc=T1, evaluation_id="local-at-t", repositories=repositories,
        )
        fused_input = materialized.binding.fusion_input
        assert fused_input.wallet.facts["wallet_count"].value == 1
        assert fused_input.activity.facts["unique_active_wallets"].value == 1
        assert fused_input.activity.facts["buyer_event_share"].value == 1.0
        assert fused_input.lineage.facts["same_source_count"].value == 1
        assert fused_input.lineage.hard_negative_flags == ()
    finally:
        evidence.close(); history.close()


def test_bounded_cme_population_requires_two_real_wallets(tmp_path):
    path = tmp_path / "cme.sqlite3"
    connection = sqlite3.connect(path)
    ensure_intelligence_schema(connection)
    events = [
        ("sol", T0, "wallet-a", "source-token", "SELL", 10.0, "sell-a"),
        ("sol", T1, "wallet-a", TOKEN, "BUY", 9.0, "buy-a"),
        ("sol", T0, "wallet-b", "source-token", "SELL", 20.0, "sell-b"),
        ("sol", T1, "wallet-b", TOKEN, "BUY", 18.0, "buy-b"),
    ]
    connection.executemany(
        """INSERT INTO wallet_events
           (chain,timestamp,wallet,token,event_type,amount_usd,tx_hash,source,created_at)
           VALUES(?,?,?,?,?,?,?,'rpc',?)""",
        [(*row, row[1]) for row in events],
    )
    connection.commit(); connection.close()
    values = load_local_component_inputs_v1(path, candidate(), evaluated_at_utc=T1)
    assert values["migration"].availability == "PARTIAL"
    assert values["migration"].normalized_values["wallet_count"] == 2
    transition = values["migration"].payload[0]["evidence"]["transitions"][0]
    assert transition["sell_timestamp"] <= transition["buy_timestamp"]

    weak_path = tmp_path / "weak.sqlite3"
    connection = sqlite3.connect(weak_path)
    ensure_intelligence_schema(connection)
    connection.executemany(
        """INSERT INTO wallet_events
           (chain,timestamp,wallet,token,event_type,amount_usd,tx_hash,source,created_at)
           VALUES(?,?,?,?,?,?,?,'rpc',?)""",
        [(*row, row[1]) for row in events[:2]],
    )
    connection.commit(); connection.close()
    weak = load_local_component_inputs_v1(weak_path, candidate(), evaluated_at_utc=T1)
    assert "migration" not in weak


def test_activity_incomplete_is_partial_and_missing_is_not_zero():
    partial = EvidenceCandidateV1("solana", "mainnet", TOKEN, T0, "id", "a" * 64, {"buy_count_24h": 1})
    assert LiveFeatureEvidenceAcquirerV1._activity(partial).availability == "PARTIAL"
    missing = EvidenceCandidateV1("solana", "mainnet", TOKEN, T0, "id", "a" * 64, {})
    result = LiveFeatureEvidenceAcquirerV1._activity(missing)
    assert result.availability == "MISSING"
    assert result.normalized_values == {}
