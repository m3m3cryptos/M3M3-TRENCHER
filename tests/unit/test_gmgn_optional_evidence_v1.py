from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from threading import Thread
import time
from types import SimpleNamespace

import psutil
import pytest

from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    AcquiredComponentV1, EvidenceCandidateV1, LiveFeatureEvidenceAcquirerV1,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1, GMGN_ACQUISITION_MIN_INTERVAL_SECONDS, _identity_audit, create_campaign_v1,
)
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.events.feature_evidence_v1 import CandidateAcquisitionGateV1
from m3m3.ingestion.gmgn.client import GMGNClient, GMGNResponse
from m3m3.ingestion.gmgn.evidence_provider_v1 import (
    GMGNAcquisitionV1, GMGNComponentEvidenceV1, GMGNEvidenceProviderV1,
)
from m3m3.providers import ProviderAuthFailure, ProviderBudgetExceeded, ProviderMalformedResponse, RetryPolicy
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


T0 = "2026-10-23T10:00:00.000000Z"
TOKEN = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
SECRET = "must-never-be-persisted"


INFO = {
    "address": TOKEN,
    "holder_count": "123",
    "wallet_tags_stat": {"smart_wallets": "3", "fresh_wallets": "4"},
    "stat": {"fresh_wallet_rate": "0.25", "creator_created_count": "9"},
    "dev": {
        "creator_address": "creator-address",
        "creator_open_count": "5",
        "fund_from": "funding-wallet",
        "fund_from_ts": 1792749540,
        "ath_token_info": {
            "ath_token": "future-token", "ath_mc": "1000",
            "creation_timestamp": 1792756800,
        },
    },
}
SECURITY = {
    "address": TOKEN, "is_open_source": True, "renounced_mint": True,
    "renounced_freeze_account": True, "is_honeypot": False,
}


class FakeClient:
    def __init__(self, responses, *, delay=0.0):
        self.responses = list(responses)
        self.calls = []
        self.delay = delay

    def run(self, args, *, timeout_seconds=None):
        if self.delay:
            import time
            time.sleep(self.delay)
        self.calls.append(tuple(args))
        value = self.responses[min(len(self.calls) - 1, len(self.responses) - 1)]
        if isinstance(value, BaseException):
            raise value
        if isinstance(value, GMGNResponse):
            return value
        return GMGNResponse(value, json.dumps(value), "", 0)


def response_error(message: str) -> GMGNResponse:
    return GMGNResponse({}, "", message, 1)


def provider(client, **kwargs):
    return GMGNEvidenceProviderV1(
        client=client, enabled=kwargs.pop("enabled", True),
        min_interval_seconds=kwargs.pop("min_interval_seconds", 0),
        max_requests_per_minute=kwargs.pop("max_requests_per_minute", 30),
        wall_clock=lambda: T0, sleep=kwargs.pop("sleep", lambda _seconds: None), **kwargs,
    )


@pytest.mark.parametrize("enabled_pacing, expected", [(False, 1), (True, 30)])
def test_gmgn_burst_uses_rolling_budget_when_campaign_paces(enabled_pacing, expected):
    now = 0.0

    def sleep(seconds):
        nonlocal now
        now += seconds

    client = FakeClient([{"holder_count": 123}])
    gmgn = provider(client, monotonic_clock=lambda: now, sleep=sleep,
                    min_interval_seconds=GMGN_ACQUISITION_MIN_INTERVAL_SECONDS if enabled_pacing else 1)
    for index in range(16):
        gmgn.acquire(chain="solana", address=f"token-{index}", evaluated_at_utc=T0,
                     deadline_monotonic=20 if enabled_pacing else None)

    assert len(client.calls) == expected
    assert gmgn.status()["health"]["budget_rejected"] == 32 - expected
    assert now == (7.25 if enabled_pacing else 0)


def test_pacing_obeys_deadline_and_cooldown():
    now = 0.0

    def sleep(seconds):
        nonlocal now
        now += seconds

    class TimedClient(FakeClient):
        def run(self, args, *, timeout_seconds=None):
            assert 0 < timeout_seconds <= 0.4
            return super().run(args, timeout_seconds=timeout_seconds)

    client = TimedClient([{"holder_count": 123}, response_error("HTTP 429")])
    gmgn = provider(client, monotonic_clock=lambda: now, sleep=sleep, min_interval_seconds=0.25)
    gmgn.acquire(chain="solana", address=TOKEN, evaluated_at_utc=T0, deadline_monotonic=0.1)
    assert len(client.calls) == 1 and now == 0
    gmgn.acquire(chain="solana", address=TOKEN, evaluated_at_utc=T0, deadline_monotonic=0.4)
    assert len(client.calls) == 2 and now == 0.25
    gmgn.acquire(chain="solana", address="fresh", evaluated_at_utc=T0, deadline_monotonic=0.4)
    assert len(client.calls) == 2 and gmgn.status()["health"]["rate_limited"] == 1
    assert gmgn.status()["cooldown_seconds_remaining"] == 60


@pytest.mark.parametrize("budget", [1, 30, 60, 120])
def test_gmgn_budget_agrees_with_campaign_policy(budget):
    assert CampaignPolicyV1(gmgn_max_requests_per_minute=budget).to_dict()["gmgn_max_requests_per_minute"] == budget
    assert provider(FakeClient([]), max_requests_per_minute=budget).status()["budget"]["max_requests_per_window"] == budget


@pytest.mark.parametrize("budget", [0, 121, 2.5, True])
def test_gmgn_budget_is_rejected_before_writers_open(budget):
    with pytest.raises(ValueError, match="1..120"):
        CampaignPolicyV1(gmgn_max_requests_per_minute=budget)
    with pytest.raises(ValueError, match="1..120"):
        provider(FakeClient([]), max_requests_per_minute=budget)


def candidate() -> EvidenceCandidateV1:
    return EvidenceCandidateV1(
        "solana", "mainnet", TOKEN, T0, "fused:1", "a" * 64,
        {"buy_count_24h": 3, "sell_count_24h": 1, "volume_24h_usd": 10.0},
    )


class PrimaryRpc:
    def acquire_security(self, _token, *, limit=None):
        return {
            "chain": "solana", "token_program": "TokenProgram",
            "mint_authority_disabled": True, "freeze_authority_disabled": True,
            "is_initialized": True, "decimals": 6,
        }

    def acquire_holder(self, _token, *, limit=None):
        return {"evidence_level": 0, "provider_reason_code": "PROVIDER_RATE_LIMITED"}

    def status(self):
        return {"provider": "solana_rpc", "health": {
            "requests_started": 2, "successes": 1, "failures": 1,
            "consecutive_failures": 1,
        }}


def make_acquirer(tmp_path: Path, gmgn, rpc=None, **options):
    evidence = FeatureEvidenceStoreV1(tmp_path / "feature-evidence.sqlite3")
    history = SignalSourceHistoryStoreV1(tmp_path / "source-history.sqlite3")
    value = LiveFeatureEvidenceAcquirerV1(
        evidence_store=evidence, source_history_store=history,
        solana_rpc=rpc, gmgn=gmgn,
        gate=CandidateAcquisitionGateV1(max_candidates_per_cycle=1),
        clock=lambda: T0, **options,
    )
    return value, evidence, history


def test_read_only_success_populates_holder_wallet_dev_lineage_and_security():
    client = FakeClient([INFO, SECURITY])
    value = provider(client).acquire(chain="solana", address=TOKEN, evaluated_at_utc=T0)
    assert set(value.components) == {"holder", "wallet", "developer", "lineage", "security"}
    assert value.components["holder"].payload == {"holder_count": 123}
    assert value.components["wallet"].payload == {"known_quality_wallet_count": 3}
    assert value.components["developer"].payload is None
    assert "NOT_SAFE_FOR_DECISION_AT_T" in value.components["developer"].reason_codes
    assert value.components["security"].payload is None
    assert value.components["security"].observed_at_utc == T0
    assert all(call[:2] in (("token", "info"), ("token", "security")) for call in client.calls)


def test_gmgn_each_endpoint_reuses_its_own_observation_time():
    now = [0.0]
    later = "2026-10-23T10:00:01.000000Z"
    stamps = iter((T0, later))
    gmgn = GMGNEvidenceProviderV1(
        client=FakeClient([INFO, SECURITY, response_error("unavailable")]), enabled=True,
        min_interval_seconds=0, cache_ttl_seconds=1, cache_stale_seconds=30,
        monotonic_clock=lambda: now[0], wall_clock=lambda: next(stamps),
        retry_policy=RetryPolicy(max_attempts=1),
    )
    first = gmgn.acquire(chain="solana", address=TOKEN, evaluated_at_utc=later)
    now[0] = 2.0
    fallback = gmgn.acquire(chain="solana", address=TOKEN, evaluated_at_utc=later)
    for name in first.components:
        original = first.components[name]
        cached = fallback.components[name]
        assert cached.observed_at_utc == original.observed_at_utc == (later if name == "security" else T0)
        assert cached.source_cutoff_utc == original.source_cutoff_utc
        assert cached.from_cache and cached.payload is None and cached.availability == "DEGRADED"
    assert fallback.failures == {"token/info": "UNAVAILABLE", "token/security": "UNAVAILABLE"}


def test_key_absent_disables_provider_without_upstream_request():
    client = FakeClient([INFO])
    value = provider(client, enabled=False)
    result = value.acquire(chain="solana", address=TOKEN, evaluated_at_utc=T0)
    assert result.components == {}
    assert set(result.failures.values()) == {"UNAVAILABLE"}
    assert client.calls == []
    assert value.status()["status"] == "DISABLED"


def test_environment_key_presence_enables_read_only_provider(monkeypatch):
    monkeypatch.setenv("GMGN_API_KEY", "fixture-key-never-persisted")
    value = GMGNEvidenceProviderV1(
        client=FakeClient([INFO]), min_interval_seconds=0,
        max_requests_per_minute=30, wall_clock=lambda: T0,
    )
    assert value.enabled is True
    assert "fixture-key-never-persisted" not in json.dumps(value.status())


def test_auth_failure_is_typed_fail_soft_and_secret_free():
    client = FakeClient([response_error("HTTP 401 Unauthorized Authorization: " + SECRET)])
    value = provider(client)
    with pytest.raises(ProviderAuthFailure, match="authentication rejected") as error:
        value._fetch("token_info", "solana", TOKEN)
    assert SECRET not in str(error.value)
    serialized = json.dumps(value.status(), sort_keys=True)
    assert SECRET not in serialized
    assert value.status()["health"]["auth_failures"] == 1


def test_429_activates_cooldown_and_suppresses_second_request():
    now = [0.0]
    client = FakeClient([response_error("HTTP 429 rate limit")])
    value = GMGNEvidenceProviderV1(
        client=client, enabled=True, min_interval_seconds=0,
        max_requests_per_minute=30, monotonic_clock=lambda: now[0],
        wall_clock=lambda: T0, sleep=lambda _seconds: None,
    )
    with pytest.raises(Exception, match="rate limited"):
        value._fetch("token_info", "solana", TOKEN)
    with pytest.raises(Exception, match="cooldown active"):
        value._fetch("token_info", "solana", TOKEN)
    assert len(client.calls) == 1
    status = value.status()
    assert status["health"]["rate_limited"] == 1
    assert status["cooldown_suppressed"] == 1


def test_timeout_and_malformed_response_are_counted_without_secret_data():
    timeout = subprocess.TimeoutExpired(["gmgn-cli"], 1)
    timed = provider(FakeClient([timeout]))
    with pytest.raises(Exception, match="timed out"):
        timed._fetch("token_info", "solana", TOKEN)
    assert timed.status()["health"]["timeouts"] == 1
    assert timed.status()["health"]["retries"] == 1
    malformed = provider(FakeClient([{}]))
    with pytest.raises(Exception, match="empty"):
        malformed._fetch("token_info", "solana", TOKEN)
    assert malformed.status()["health"]["malformed_responses"] == 1

    quota = provider(FakeClient([response_error("quota exceeded")]))
    with pytest.raises(Exception, match="quota exhausted"):
        quota._fetch("token_info", "solana", TOKEN)
    assert quota.status()["health"]["quota_exceeded"] == 1


def test_truncated_cli_stdout_is_a_recorded_provider_failure():
    class TruncatedClient(GMGNClient):
        def run(self, args, **options):
            return super().run(["-c", "print('{')"], **options)

    gmgn = provider(TruncatedClient(sys.executable, timeout_seconds=7))
    with pytest.raises(ProviderMalformedResponse, match="malformed JSON"):
        gmgn._fetch("token_info", "solana", TOKEN)
    assert gmgn.status()["health"]["failure_kinds"] == {"MALFORMED_RESPONSE": 1}


def test_stale_cache_is_explicitly_reused_during_429_cooldown():
    now = [0.0]
    client = FakeClient([INFO, response_error("HTTP 429 rate limit")])
    value = GMGNEvidenceProviderV1(
        client=client, enabled=True, min_interval_seconds=0,
        max_requests_per_minute=30, cache_ttl_seconds=1,
        cache_stale_seconds=30, monotonic_clock=lambda: now[0],
        wall_clock=lambda: T0, sleep=lambda _seconds: None,
    )
    live = value._fetch("token_info", "solana", TOKEN)
    assert live.freshness == "FRESH"
    now[0] = 2.0
    failed = value._fetch("token_info", "solana", TOKEN)
    cooled_down = value._fetch("token_info", "solana", TOKEN)
    assert failed.freshness == cooled_down.freshness == "STALE"
    assert failed.value is cooled_down.value is live.value
    assert failed.refresh_error.kind == "RATE_LIMITED"
    assert cooled_down.refresh_error is None
    assert len(client.calls) == 2
    health = value.status()["health"]
    assert health["rate_limited"] == 1
    assert health["stale_cache_hits"] == 2


def test_budget_cache_and_singleflight_are_bounded():
    cached_client = FakeClient([INFO])
    cached = provider(cached_client)
    one = cached._fetch("token_info", "solana", TOKEN)
    two = cached._fetch("token_info", "solana", TOKEN)
    assert one.value == two.value
    assert len(cached_client.calls) == 1
    assert cached.status()["health"]["cache_hits"] == 1

    limited = provider(FakeClient([INFO, SECURITY]), max_requests_per_minute=1)
    limited._fetch("token_info", "solana", TOKEN)
    with pytest.raises(ProviderBudgetExceeded):
        limited._fetch("token_security", "solana", TOKEN)
    assert limited.status()["health"]["budget_rejected"] == 1

    slow_client = FakeClient([INFO], delay=0.03)
    coalesced = provider(slow_client)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(coalesced._fetch, "token_info", "solana", TOKEN) for _ in range(2)]
        assert [future.result().value.payload for future in futures] == [INFO, INFO]
    assert len(slow_client.calls) == 1
    assert coalesced.status()["singleflight_hits"] == 1


def test_holder_null_is_not_converted_to_zero():
    info = {"address": TOKEN, "holder_count": None, "wallet_tags_stat": {}, "stat": {}}
    value = provider(FakeClient([info, SECURITY])).acquire(
        chain="solana", address=TOKEN, evaluated_at_utc=T0,
    )
    assert "holder" not in value.components
    serialized = json.dumps({name: dict(row.normalized_values) for name, row in value.components.items()})
    assert '"holder_count": 0' not in serialized


def test_future_developer_aggregate_is_evidence_only():
    value = provider(FakeClient([INFO, SECURITY])).acquire(
        chain="solana", address=TOKEN, evaluated_at_utc=T0,
    ).components["developer"]
    assert value.availability == "PARTIAL"
    assert value.payload is None
    assert value.normalized_values["provider_reported_history"]["creator_created_count"] == 9
    assert "POST_T_UNSAFE" in value.reason_codes


def test_optional_merge_preserves_primary_and_records_disagreement():
    primary = AcquiredComponentV1(
        {"holder_count": 10}, {"holder_count": 10}, "AVAILABLE", 0.9,
        "rpc", "rpc",
    )
    optional_values = {"holder_count": 12, "top10_concentration": 50.0}
    optional = AcquiredComponentV1(
        optional_values, optional_values, "PARTIAL", 0.6, "gmgn", "gmgn", observed_at_utc=T0,
    )
    merged = LiveFeatureEvidenceAcquirerV1._merge_optional(primary, optional)
    assert merged.payload == {"holder_count": 10, "top10_concentration": 50.0}
    assert merged.observed_at_utc == T0
    assert merged.normalized_values["holder_count"] == 10
    assert merged.normalized_values["provider_disagreements"]["holder_count"]["gmgn"] == 12
    assert "PROVIDER_DISAGREEMENT" in merged.reason_codes


def test_newer_optional_evidence_cannot_redate_cached_rpc_facts():
    primary = AcquiredComponentV1(
        {"holder_count": 10}, {"holder_count": 10}, "PARTIAL", 0.6, "rpc", "rpc",
        observed_at_utc="2026-10-20T23:59:59.000000Z", from_cache=True,
    )
    optional = AcquiredComponentV1(
        {"holder_count": 12}, {"holder_count": 12}, "PARTIAL", 0.6, "gmgn", "gmgn",
        observed_at_utc="2026-10-21T00:00:00.000000Z",
    )
    assert LiveFeatureEvidenceAcquirerV1._merge_optional(primary, optional) == primary
    earlier = replace(optional, observed_at_utc="2026-10-21T00:00:00+01:00")
    merged = LiveFeatureEvidenceAcquirerV1._merge_optional(primary, earlier)
    assert merged.observed_at_utc == primary.observed_at_utc and merged.from_cache
    assert "PROVIDER_DISAGREEMENT" in merged.reason_codes


def test_new_primary_observation_excludes_cached_optional_facts():
    primary = AcquiredComponentV1(
        {"top10_concentration": 25.0}, {"top10_concentration": 25.0},
        "AVAILABLE", 0.8, "solana_rpc_largest_accounts", "solana_rpc", observed_at_utc=T0,
    )
    cached = AcquiredComponentV1(
        {"holder_count": 12}, {"holder_count": 12}, "PARTIAL", 0.6, "gmgn", "gmgn",
        observed_at_utc="2026-10-23T09:00:00.000000Z", from_cache=True,
    )
    assert LiveFeatureEvidenceAcquirerV1._merge_optional(primary, cached) == primary


def test_pipeline_fallback_keeps_rpc_security_and_improves_holder(tmp_path):
    gmgn = provider(FakeClient([INFO, SECURITY]))
    acquirer, evidence, history = make_acquirer(tmp_path, gmgn, PrimaryRpc())
    try:
        rows = acquirer.acquire_candidate(candidate())
        by_name = {row.component_name: row for row in rows}
        assert by_name["security"].availability == "AVAILABLE"
        record = history.latest_at_or_before(
            component="security", chain="solana", network="mainnet",
            token_address=TOKEN, evaluated_at_utc=T0,
        )
        assert record.source_identity == by_name["security"].snapshot_id
        assert "PAYLOAD_ABSENT" not in by_name["security"].reason_codes
        assert by_name["holder"].availability == "PARTIAL"
        assert by_name["holder"].normalized_feature_values["holder_count"] == 123
        assert by_name["developer"].availability == "PARTIAL"
        assert evidence.replay()["status"] == "MATCH"
        assert evidence.replay()["duplicate_finals"] == []
        status = evidence.summary()["providers"]
        assert any(item.get("provider") == "gmgn" for item in status)
    finally:
        evidence.close(); history.close()


def _fake_gmgn(component, value):
    return SimpleNamespace(
        acquire=lambda **_: GMGNAcquisitionV1(components={component: value}),
        status=lambda: {},
    )


@pytest.mark.parametrize("observed", [None, T0], ids=["no-time", "provider-time"])
def test_missing_rpc_and_payloadless_gmgn_security_has_no_orphan(tmp_path, observed):
    paths = create_campaign_v1("campaign-1", CampaignPolicyV1(), repository_root=tmp_path,
                               code_head="a" * 40, created_at_utc=T0)
    optional = GMGNComponentEvidenceV1(
        None, {"gmgn_security": {"is_honeypot": False}}, "PARTIAL", 0.6,
        ("token/security",), ("GMGN_OPTIONAL_ENRICHMENT", "SECURITY_COMPLEMENTS_PRIMARY_RPC"),
        observed, observed, ("raw:security",),
    )
    acquirer, evidence, history = make_acquirer(paths.feature_root, _fake_gmgn("security", optional))
    address = "2PCFd82QTCm6iyG6xENYEwcWzAyTUQBRw695wB7zpump"
    token = EvidenceCandidateV1("solana", "mainnet", address, T0, "fused:1", "a" * 64, {})
    try:
        rows = acquirer.acquire_candidate(token)  # Disabled RPC yields MISSING.
        audit = _identity_audit(paths)
        assert audit["status"] == "MATCH", audit
        assert audit["feature_snapshot_to_source_history_missing"] == 0
        security = next(row for row in rows if row.component_name == "security")
        assert security.availability == "MISSING"
        assert security.normalized_feature_values == optional.normalized_values
        assert security.raw_evidence_references == optional.raw_references
        assert set(security.reason_codes) == {*optional.reason_codes, "PAYLOAD_ABSENT"}
        assert history.latest_at_or_before(
            component="security", chain="solana", network="mainnet",
            token_address=address, evaluated_at_utc=T0,
        ) is None
    finally:
        evidence.close(); history.close()


@pytest.mark.parametrize("primary_state,primary_payload", [
    (None, False),
    ("MISSING", False),
    ("DEGRADED", False),
    ("AVAILABLE", True),
    ("PARTIAL", True),
    ("PARTIAL", False),
], ids=["none", "missing", "degraded", "available", "partial", "primary-no-payload"])
@pytest.mark.parametrize("optional_state", ["PARTIAL", "DEGRADED"])
@pytest.mark.parametrize("optional_payload", [False, True], ids=["no-payload", "payload"])
def test_optional_merge_projects_usable_payloads(
    tmp_path, primary_state, primary_payload, optional_state, optional_payload,
):
    primary_values = {"relation_count": 2}
    optional_values = {"relation_count": 1, "related_wallet_count": 2}
    inputs = {} if primary_state is None else {"lineage": AcquiredComponentV1(
        primary_values if primary_payload else None, primary_values, primary_state, 0.8,
        "local_lineage", "local", observed_at_utc=T0,
    )}
    optional = GMGNComponentEvidenceV1(
        optional_values if optional_payload else None, optional_values, optional_state, 0.5,
        ("token/info",), ("GMGN_OPTIONAL_ENRICHMENT",), T0, T0, (),
    )
    acquirer, evidence, history = make_acquirer(tmp_path, _fake_gmgn("lineage", optional))
    try:
        rows = acquirer.acquire_candidate(candidate(), component_inputs=inputs)
        for row in rows:
            record = history.latest_at_or_before(
                component=row.component_name, chain=row.chain, network=row.network,
                token_address=row.token_address, evaluated_at_utc=row.evaluated_at_utc,
            )
            usable = row.availability in {"AVAILABLE", "PARTIAL"} and not (
                {"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"} & set(row.reason_codes)
            )
            assert (record is not None) == usable
            if record is not None:
                assert record.source_identity == row.snapshot_id
            if row.component_name == "lineage":
                if primary_state in {"AVAILABLE", "PARTIAL"}:
                    expected = primary_payload or (optional_state == "PARTIAL" and optional_payload)
                else:
                    expected = optional_state == "PARTIAL" and optional_payload
                assert usable == expected
    finally:
        evidence.close(); history.close()


def test_gmgn_failure_does_not_regress_rpc_or_rewrite_history(tmp_path):
    gmgn = provider(FakeClient([response_error("HTTP 401 Unauthorized")]))
    acquirer, evidence, history = make_acquirer(tmp_path, gmgn, PrimaryRpc())
    try:
        first = acquirer.acquire_candidate(candidate())
        count = len(evidence.snapshots())
        second = acquirer.acquire_candidate(candidate())
        assert len(evidence.snapshots()) == count
        assert [row.snapshot_id for row in first] == [row.snapshot_id for row in second]
        assert next(row for row in first if row.component_name == "security").availability == "AVAILABLE"
    finally:
        evidence.close(); history.close()


def test_dashboard_projects_independent_gmgn_health(tmp_path):
    run_id = "prospective-gmgn-test"
    root = tmp_path / "data/shadow/feature_evidence/v6_8_9" / run_id
    root.mkdir(parents=True)
    status = provider(FakeClient([INFO, SECURITY]))
    status.acquire(chain="solana", address=TOKEN, evaluated_at_utc=T0)
    with FeatureEvidenceStoreV1(root / "feature-evidence.sqlite3") as store:
        store.append_provider_health("gmgn", T0, status.status())
    row = next(item for item in DashboardReadModelV1(tmp_path, run_id).providers()["providers"]
               if item["provider_name"] == "gmgn")
    assert row["status"] == "AVAILABLE"
    assert row["auth_mode"] == "READ_ONLY_X_APIKEY"
    assert row["signed_auth"] == "OUT_OF_SCOPE"
    assert row["requests"] == 2


def test_read_only_client_strips_private_key_from_child(monkeypatch):
    monkeypatch.setenv("GMGN_PRIVATE_KEY", SECRET)
    response = GMGNClient(sys.executable).run([
        "-c", "import json, os; print(json.dumps({'signed': 'GMGN_PRIVATE_KEY' in os.environ}))",
    ])
    assert response.payload == {"signed": False}


@pytest.mark.parametrize("stop_in_transport", [False, True])
def test_acquisition_reaps_cli_descendants(tmp_path, stop_in_transport):
    script = tmp_path / "child.py"
    pids = tmp_path / "pids"
    script.write_text(
        "from pathlib import Path\n"
        "import os, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(61)'])\n"
        "print('{}', flush=True)\n"
        "with Path(sys.argv[1]).open('a', encoding='ascii') as stream:\n"
        "    print(os.getpid(), child.pid, file=stream)\n"
        "time.sleep(61)\n",
        encoding="utf-8",
    )
    if os.name == "nt":
        wrapper = tmp_path / "gmgn-test.cmd"
        wrapper.write_text(f'@echo off\n"{sys.executable}" "{script}" "{pids}"\n', encoding="utf-8")
    else:
        wrapper = tmp_path / "gmgn-test"
        wrapper.write_text(
            f"#!/bin/sh\n{shlex.join([sys.executable, str(script), str(pids)])}\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o700)

    stop = tmp_path / "stop"
    stopped_at = []

    def stop_when_tree_is_live():
        until = time.monotonic() + 4
        while time.monotonic() < until and not (pids.exists() and pids.stat().st_size):
            time.sleep(0.01)
        stopped_at.append(time.monotonic())
        stop.touch()

    gmgn = GMGNEvidenceProviderV1(
        enabled=True, client=GMGNClient(str(wrapper), timeout_seconds=12),
        max_requests_per_minute=60,
    )
    acquirer, evidence, history = make_acquirer(
        tmp_path, gmgn, gmgn_cycle_seconds=20,
        cancelled=stop.exists if stop_in_transport else None,
    )
    stopper = Thread(target=stop_when_tree_is_live, daemon=True)
    try:
        started = time.monotonic()
        if stop_in_transport:
            stopper.start()
        rows = acquirer.acquire((candidate(),))
        finished = time.monotonic()
        assert len(rows) == 7
        health = gmgn.status()["health"]
        if stop_in_transport:
            assert health["requests_started"] == 1
            assert finished - stopped_at[0] < 1
            print(f"in-flight GMGN stop returned in {finished - stopped_at[0]:.3f}s")
        else:
            assert finished - started < 20.5
            assert health["requests_started"] == 2
            assert health["failure_kinds"] == {"TIMEOUT": 2}
            print(f"GMGN acquisition with a 12s timeout and 20s deadline returned in {finished - started:.3f}s")
        pids_seen = pids.read_text(encoding="ascii").split()
        assert len(pids_seen) == 2 * health["requests_started"]
        for pid in map(int, pids_seen):
            try:
                assert psutil.Process(pid).status() == psutil.STATUS_ZOMBIE
            except psutil.NoSuchProcess:
                pass
    finally:
        if stop_in_transport:
            stopper.join(4)
        evidence.close()
        history.close()

