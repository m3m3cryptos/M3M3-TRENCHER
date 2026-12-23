"""Canonical JSON codecs for typed signal-source history payloads."""
from __future__ import annotations

from dataclasses import asdict
from decimal import Decimal
import json
from typing import Any, Mapping

from m3m3.data_contract.observation import Availability
from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.live_downstream_lineage_v1 import LiveTokenLineageWatchV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1
from m3m3.events.wallet_performance_profile_v1 import (
    WalletHorizonPerformanceV1, WalletPerformanceProfileV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1
from m3m3.fusion.v1 import (
    CanonicalFusedSnapshotV1, FusedFeatureValue, FusedIdentity,
    FusedProvenance, FusedTime,
)
from m3m3.risk.contracts import RiskAssessment


PAYLOAD_CODEC_VERSION_V1 = "m3m3-signal-source-payload-codec/v1"


def _sequence(value: Any, accepted: type | tuple[type, ...]) -> tuple:
    rows = (value,) if isinstance(value, accepted) else tuple(value) if isinstance(value, (list, tuple)) else ()
    if not rows or any(not isinstance(row, accepted) for row in rows):
        raise ValueError("typed signal source sequence required")
    return rows


def _fused_payload(snapshot: CanonicalFusedSnapshotV1) -> dict[str, Any]:
    payload = snapshot.to_dict()
    payload["provenance"]["contributing_observation_ids"] = list(snapshot.provenance.contributing_observation_ids)
    return payload


def encode_signal_source_payload_v1(component: str, payload: Any) -> dict[str, Any]:
    if component == "wallet":
        if isinstance(payload, Mapping) and payload:
            data = dict(payload)
            payload_type = "WalletEvidenceV1"
        else:
            rows = sorted(
                _sequence(payload, WalletPerformanceProfileV1),
                key=lambda row: (row.chain, row.wallet_address),
            )
            data = [row.to_dict() for row in rows]
            payload_type = "WalletPerformanceProfileV1[]"
    elif component == "lineage":
        if isinstance(payload, Mapping) and payload:
            data = dict(payload)
            payload_type = "LineageEvidenceV1"
        else:
            rows = sorted(
                _sequence(payload, LiveTokenLineageWatchV1),
                key=lambda row: (row.chain, row.asset.identity, row.lineage_id),
            )
            data = [row.to_dict() for row in rows]
            payload_type = "LiveTokenLineageWatchV1[]"
    elif component == "activity":
        if isinstance(payload, Mapping):
            if not payload:
                raise ValueError("nonempty activity metric mapping required")
            data = dict(payload)
            payload_type = "ActivityMetricsV1"
        else:
            rows = sorted(
                _sequence(payload, (CanonicalWalletEventV1, CanonicalWalletTradeV1)),
                key=lambda row: (
                    row.block_timestamp_utc, row.schema_version, row.event_id,
                ),
            )
            data = [
                {
                    "kind": "event" if isinstance(row, CanonicalWalletEventV1) else "trade",
                    "value": row.to_dict(),
                }
                for row in rows
            ]
            payload_type = "CanonicalWalletActivityV1[]"
    elif component == "market_watch":
        rows = sorted(
            _sequence(payload, TargetedMarketWatchV1),
            key=lambda row: (row.chain, row.asset.identity, row.watch_id),
        )
        data = [row.to_dict() for row in rows]
        payload_type = "TargetedMarketWatchV1[]"
    elif component in {"market", "liquidity"}:
        if not isinstance(payload, CanonicalFusedSnapshotV1):
            raise ValueError("canonical fused snapshot required")
        data = _fused_payload(payload)
        payload_type = "CanonicalFusedSnapshotV1"
    elif component == "security":
        if isinstance(payload, RiskAssessment):
            data = asdict(payload)
            payload_type = "RiskAssessment"
        elif isinstance(payload, Mapping) and payload:
            data = dict(payload)
            payload_type = "ChainSecurityEvidenceV1"
        else:
            raise ValueError("RiskAssessment or chain security evidence required")
    elif component in {"holder", "developer"}:
        if not isinstance(payload, Mapping) or not payload:
            raise ValueError("nonempty source metric mapping required")
        data = dict(payload)
        payload_type = f"{component.title()}Metrics"
    elif component == "migration":
        rows = (payload,) if isinstance(payload, Mapping) else tuple(payload) if isinstance(payload, (list, tuple)) else ()
        if not rows or any(not isinstance(row, Mapping) for row in rows):
            raise ValueError("migration result mappings required")
        data = sorted(
            (dict(row) for row in rows),
            key=lambda row: json.dumps(
                row, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                allow_nan=False,
            ),
        )
        payload_type = "CapitalMigrationResult[]"
    else:
        raise ValueError("unsupported signal source component")
    return {
        "codec_version": PAYLOAD_CODEC_VERSION_V1,
        "payload_type": payload_type,
        "data": data,
    }


def _horizon(value: Mapping[str, Any]) -> WalletHorizonPerformanceV1:
    fields = dict(value)
    for name in (
        "median_directional_close_return_bps", "median_max_favorable_excursion_bps",
        "median_max_adverse_excursion_bps",
    ):
        if fields.get(name) is not None:
            fields[name] = Decimal(str(fields[name]))
    reasons = fields.get("reason_counts", {})
    fields["reason_counts"] = tuple(sorted(
        (str(name), int(count)) for name, count in dict(reasons).items()
    ))
    return WalletHorizonPerformanceV1(**fields)


def _profile(value: Mapping[str, Any]) -> WalletPerformanceProfileV1:
    fields = dict(value)
    fields["horizons"] = tuple(_horizon(row) for row in fields["horizons"])
    return WalletPerformanceProfileV1(**fields)


def _fused(value: Mapping[str, Any]) -> CanonicalFusedSnapshotV1:
    return CanonicalFusedSnapshotV1(
        FusedIdentity(**dict(value["identity"])),
        FusedTime(**dict(value["time"])),
        {
            name: FusedFeatureValue(
                **({**dict(feature), "availability": Availability(feature["availability"])})
            )
            for name, feature in dict(value["features"]).items()
        },
        FusedProvenance(**{
            **dict(value["provenance"]),
            "contributing_observation_ids": tuple(
                value["provenance"]["contributing_observation_ids"]
            ),
        }),
    )


def decode_signal_source_payload_v1(component: str, value: Mapping[str, Any]) -> Any:
    if value.get("codec_version") != PAYLOAD_CODEC_VERSION_V1:
        raise ValueError("unsupported signal source payload codec")
    data = value.get("data")
    if component == "wallet" and value.get("payload_type") == "WalletEvidenceV1":
        if not isinstance(data, Mapping) or not data:
            raise ValueError("wallet evidence mapping required")
        return dict(data)
    if component == "wallet":
        return tuple(_profile(row) for row in data)
    if component == "lineage" and value.get("payload_type") == "LineageEvidenceV1":
        if not isinstance(data, Mapping) or not data:
            raise ValueError("lineage evidence mapping required")
        return dict(data)
    if component == "lineage":
        return tuple(LiveTokenLineageWatchV1.from_dict(row) for row in data)
    if component == "activity" and value.get("payload_type") == "ActivityMetricsV1":
        if not isinstance(data, Mapping) or not data:
            raise ValueError("activity metric mapping required")
        return dict(data)
    if component == "activity":
        rows = []
        for row in data:
            if row.get("kind") == "event":
                rows.append(CanonicalWalletEventV1.from_dict(row["value"]))
            elif row.get("kind") == "trade":
                rows.append(CanonicalWalletTradeV1.from_dict(row["value"]))
            else:
                raise ValueError("unsupported canonical activity kind")
        return tuple(rows)
    if component == "market_watch":
        return tuple(TargetedMarketWatchV1.from_dict(row) for row in data)
    if component in {"market", "liquidity"}:
        return _fused(data)
    if component == "security" and value.get("payload_type") == "ChainSecurityEvidenceV1":
        if not isinstance(data, Mapping) or not data:
            raise ValueError("chain security evidence mapping required")
        return dict(data)
    if component == "security":
        fields = dict(data)
        for name in ("positive_factors", "negative_factors", "reject_reasons"):
            fields[name] = tuple(fields.get(name, ()))
        return RiskAssessment(**fields)
    if component in {"holder", "developer"}:
        return dict(data)
    if component == "migration":
        return tuple(dict(row) for row in data)
    raise ValueError("unsupported signal source component")


__all__ = [
    "PAYLOAD_CODEC_VERSION_V1", "decode_signal_source_payload_v1",
    "encode_signal_source_payload_v1",
]
