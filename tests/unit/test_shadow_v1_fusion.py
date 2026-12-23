from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import sqlite3

import pytest

from m3m3.data_contract.observation import Availability, ObservationValue
from m3m3.data_contract.quality import QualityState
from m3m3.decision.materializers.activity_materializer_v1 import ACTIVITY_MATERIALIZER_POLICY_V1
from m3m3.decision.materializers.common_v1 import source_status_v1
from m3m3.decision.signal_contract_v1 import canonical_utc
from m3m3.fusion.projection_v1 import project_fused_v1
from m3m3.fusion.v1 import (
    DERIVED_FUSION_SOURCE_IDENTIFIER,
    TOKEN_INFO_SOURCE_IDENTIFIER,
    TRENCHES_SOURCE_IDENTIFIER,
    FusionPolicyV1,
    SourceObservation,
    fuse_campaign,
    fuse_observations,
)
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.ingestion.gecko.canonical_v1 import normalize_gecko_pool_v1
from m3m3.ingestion.gecko.normalizer import normalize_pool_payload
from m3m3.storage.fused_v1 import (
    append_fused_snapshot,
    load_shadow_source_observations,
    open_fused_v1,
    read_fused_snapshot,
)
from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1


BASE_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _timestamp(seconds: int) -> str:
    return (BASE_TIME + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def test_gecko_pool_fields_keep_their_versions_when_only_price_changes(tmp_path):
    def pool_resource(index, price):
        return {"id": f"sol_pool{index}", "type": "pool", "attributes": {
            "address": f"pool{index}", "base_token_price_usd": price,
            "reserve_in_usd": 20_000 * index, "market_cap_usd": 100_000,
            "volume_usd": {"h1": 1000 * index, "h24": 30000 * index},
            "transactions": {"h24": {"buys": 30 * index, "sells": 10 * index}},
        }, "relationships": {"base_token": {"data": {"id": "sol_token"}}}}

    db = open_shadow_v1(tmp_path / "market.sqlite3")
    try:
        for seconds, price in ((0, 1), (620, 2)):
            raw = {"data": [pool_resource(index, price * index) for index in (1, 2)]}
            for pool in normalize_pool_payload(
                raw, chain="solana", network="mainnet", view="new_pools" if not seconds else "trending_pools",
                observed_at_utc=_timestamp(seconds), raw_reference="fixture",
            ):
                append_shadow_observation(db, normalize_gecko_pool_v1(pool, raw_payload=raw))
            if not seconds:
                db.execute("""UPDATE shadow_v1_observations SET
                    normalized_json=json_remove(normalized_json,'$.provenance.source_stream_id')""")
        sources = load_shadow_source_observations(db)
    finally:
        db.close()
    policy = FusionPolicyV1(840)
    initial = fuse_observations(sources, fused_at_utc=_timestamp(0), policy=policy).snapshot
    later = fuse_observations(sources, fused_at_utc=_timestamp(620), policy=policy).snapshot
    assert later.features["price_usd"].value == 4
    assert later.features["price_usd"].source_observed_at == canonical_utc(_timestamp(620))
    for name in ("liquidity_usd", "buy_count_24h", "sell_count_24h", "swap_count_24h", "volume_24h_usd"):
        before, after = initial.features[name], later.features[name]
        assert (after.source_observation_id, after.source_observed_at) == (
            before.source_observation_id, canonical_utc(_timestamp(0)),
        )
    activity = project_fused_v1(later, "activity")
    assert source_status_v1(
        activity.observed_at_utc, evaluated_at_utc=_timestamp(620),
        stale_after_seconds=ACTIVITY_MATERIALIZER_POLICY_V1.stale_after_seconds,
    ) == "STALE"


def _observed(value, unit: str, *, path: str) -> ObservationValue:
    return ObservationValue.observed(value, unit=unit, source_path=path, observed_at=_timestamp(0))


def _unknown(unit: str, *, path: str) -> ObservationValue:
    return ObservationValue.unknown(unit=unit, source_path=path, observed_at=_timestamp(0))


def _invalid(unit: str, *, path: str) -> ObservationValue:
    return ObservationValue.invalid(unit=unit, source_path=path, quality_status="SOURCE_VALUE_INVALID")


def _features(*, liquidity: ObservationValue | None = None, volume_1h: ObservationValue | None = None,
              price: ObservationValue | None = None, market_cap: ObservationValue | None = None,
              buys: int = 3, sells: int = 1, swaps: int = 4, volume_24h: float = 100.0,
              holders: int = 10) -> dict[str, ObservationValue]:
    return {
        "liquidity_usd": liquidity or _observed(100.0, "USD", path="$.liquidity"),
        "holder_count": _observed(holders, "count", path="$.holder_count"),
        "volume_24h_usd": _observed(volume_24h, "USD", path="$.volume_24h"),
        "volume_1h_usd": volume_1h or _unknown("USD", path="$.volume_1h"),
        "buy_count_24h": _observed(buys, "count", path="$.buys_24h"),
        "sell_count_24h": _observed(sells, "count", path="$.sells_24h"),
        "swap_count_24h": _observed(swaps, "count", path="$.swaps_24h"),
        "price_usd": price or _observed(0.01, "USD", path="$.price"),
        "market_cap_usd": market_cap or _observed(1000.0, "USD", path="$.market_cap"),
    }


def _source(identifier: str, observation_id: str, seconds: int, *, chain: str = "sol",
            address: str = "TokenA", features: dict[str, ObservationValue] | None = None,
            raw_zero_features: frozenset[str] = frozenset()) -> SourceObservation:
    return SourceObservation(
        observation_id=observation_id,
        chain=chain,
        address=address,
        captured_at_utc=_timestamp(seconds),
        source_identifier=identifier,
        features=features if features is not None else {
            name: replace(value, observed_at=_timestamp(seconds)) for name, value in _features().items()
        },
        raw_zero_features=raw_zero_features,
    )


def _paired_sources():
    trenches = _source(
        TRENCHES_SOURCE_IDENTIFIER,
        "trench-a",
        0,
        features=_features(
            liquidity=_invalid("USD", path="$.liquidity"),
            volume_1h=_unknown("USD", path="$.volume_1h"),
            price=_invalid("USD", path="$.price"),
            market_cap=_invalid("USD", path="$.market_cap"),
        ),
        raw_zero_features=frozenset({"liquidity_usd"}),
    )
    token_info = _source(
        TOKEN_INFO_SOURCE_IDENTIFIER,
        "info-a",
        30,
        features=_features(
            liquidity=_observed(250.0, "USD", path="$.liquidity"),
            volume_1h=_observed(20.0, "USD", path="$.price.volume_1h"),
            price=_observed(0.02, "USD", path="$.price.price"),
            market_cap=_observed(2000.0, "USD", path="$.market_cap"),
            buys=5,
            sells=5,
            swaps=10,
            volume_24h=200.0,
            holders=12,
        ),
    )
    return trenches, token_info


def test_fusion_uses_same_token_sources_and_keeps_feature_provenance():
    trenches, token_info = _paired_sources()
    candidate = fuse_observations([trenches, token_info], fused_at_utc=token_info.captured_at_utc)
    snapshot = candidate.snapshot
    assert snapshot.validate() == ()
    assert candidate.quality.state is QualityState.ACCEPT
    assert snapshot.features["liquidity_usd"].value == 250.0
    assert snapshot.features["liquidity_usd"].source_identifier == TOKEN_INFO_SOURCE_IDENTIFIER
    assert snapshot.features["liquidity_usd"].source_observation_id == "info-a"
    assert snapshot.features["liquidity_usd"].source_path == "$.liquidity"
    assert snapshot.features["liquidity_usd"].age_seconds == 30.0
    assert candidate.liquidity_recovered_from_trenches_zero
    assert snapshot.features["volume_1h_usd"].source_identifier == TOKEN_INFO_SOURCE_IDENTIFIER
    assert snapshot.features["buy_tx_share_24h"].value == 0.5
    assert snapshot.features["average_swap_usd_24h"].value == 20.0
    assert snapshot.features["buy_tx_share_24h"].source_identifier == DERIVED_FUSION_SOURCE_IDENTIFIER
    assert snapshot.provenance.contributing_observation_ids == ("info-a", "trench-a")


def test_fusion_never_mixes_different_tokens_and_campaign_keeps_identities_separate():
    trenches, token_info = _paired_sources()
    other = _source(TOKEN_INFO_SOURCE_IDENTIFIER, "info-b", 30, address="TokenB")
    with pytest.raises(ValueError, match=r"exactly one chain \+ address"):
        fuse_observations([trenches, other], fused_at_utc=token_info.captured_at_utc)
    candidates = fuse_campaign([trenches, token_info, other])
    assert len(candidates) == 2
    assert {(item.snapshot.identity.chain, item.snapshot.identity.address) for item in candidates} == {
        ("sol", "TokenA"), ("sol", "TokenB"),
    }


def test_fusion_expires_old_sources_and_volume_1h_is_token_info_only():
    trenches, token_info = _paired_sources()
    stale_info = _source(
        TOKEN_INFO_SOURCE_IDENTIFIER,
        "info-stale",
        0,
        features=_features(volume_1h=_observed(20.0, "USD", path="$.price.volume_1h")),
    )
    newer_trenches = _source(
        TRENCHES_SOURCE_IDENTIFIER,
        "trench-new",
        120,
        features=_features(volume_1h=_observed(999.0, "USD", path="$.volume_1h")),
    )
    candidate = fuse_observations(
        [stale_info, newer_trenches],
        fused_at_utc=newer_trenches.captured_at_utc,
        policy=FusionPolicyV1(max_source_age_seconds=60),
    )
    assert candidate.snapshot.features["volume_1h_usd"].availability is Availability.UNKNOWN
    assert candidate.snapshot.features["volume_1h_usd"].source_identifier is None
    assert candidate.snapshot.features["holder_count"].source_observation_id == "trench-new"
    assert token_info.observation_id == "info-a"  # paired fixture remains unchanged by fusion.


def test_fusion_keeps_invalid_liquidity_when_both_sources_report_zero_and_unknown_price_or_market_cap():
    trenches = _source(
        TRENCHES_SOURCE_IDENTIFIER,
        "trench-zero",
        0,
        features=_features(
            liquidity=_invalid("USD", path="$.liquidity"),
            price=_invalid("USD", path="$.price"),
            market_cap=_invalid("USD", path="$.market_cap"),
        ),
        raw_zero_features=frozenset({"liquidity_usd"}),
    )
    token_info = _source(
        TOKEN_INFO_SOURCE_IDENTIFIER,
        "info-zero",
        10,
        features=_features(
            liquidity=_invalid("USD", path="$.liquidity"),
            price=_invalid("USD", path="$.price.price"),
            market_cap=_unknown("USD", path="$.market_cap"),
        ),
    )
    candidate = fuse_observations([trenches, token_info], fused_at_utc=token_info.captured_at_utc)
    snapshot = candidate.snapshot
    assert snapshot.features["liquidity_usd"].availability is Availability.INVALID
    assert snapshot.features["liquidity_usd"].source_observation_id == "info-zero"
    assert snapshot.features["price_usd"].availability is Availability.UNKNOWN
    assert snapshot.features["price_usd"].source_observation_id == "info-zero"
    assert snapshot.features["market_cap_usd"].availability is Availability.UNKNOWN
    assert snapshot.features["market_cap_usd"].value is None
    assert candidate.quality.state is QualityState.REJECT


def test_fusion_is_deterministic_and_persists_a_reconstructible_append_only_snapshot(tmp_path):
    trenches, token_info = _paired_sources()
    first = fuse_observations([trenches, token_info], fused_at_utc=token_info.captured_at_utc)
    second = fuse_observations([trenches, token_info], fused_at_utc=token_info.captured_at_utc)
    assert first.snapshot.identity.snapshot_id == second.snapshot.identity.snapshot_id
    assert first.snapshot.provenance.fusion_policy_hash == second.snapshot.provenance.fusion_policy_hash

    connection = open_fused_v1(tmp_path / "fused.sqlite")
    try:
        append_fused_snapshot(connection, first)
        connection.commit()
        restored = read_fused_snapshot(connection, first.snapshot.identity.snapshot_id)
        assert restored is not None
        assert restored.snapshot == first.snapshot
        assert restored.quality == first.quality
        with pytest.raises(sqlite3.IntegrityError):
            append_fused_snapshot(connection, first)
    finally:
        connection.close()


def test_source_loader_marks_only_explicit_trenches_liquidity_zero_from_immutable_raw_evidence(tmp_path):
    payload = {
        "chain": "sol",
        "address": "RawZeroToken",
        "liquidity": 0,
        "holder_count": 0,
        "volume_24h": 0,
        "volume_1h": None,
        "buys_24h": 0,
        "sells_24h": 0,
        "swaps_24h": 0,
        "price": 0,
        "market_cap": 0,
    }
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        append_shadow_observation(connection, normalize_gmgn_payload_v1(
            payload,
            captured_at_utc=_timestamp(0),
            ingested_at_utc=_timestamp(1),
            endpoint=TRENCHES_SOURCE_IDENTIFIER,
        ))
        connection.commit()
        loaded = load_shadow_source_observations(connection)
    finally:
        connection.close()
    assert len(loaded) == 1
    assert loaded[0].raw_zero_features == frozenset({"liquidity_usd"})
    assert loaded[0].features["liquidity_usd"].availability is Availability.INVALID
