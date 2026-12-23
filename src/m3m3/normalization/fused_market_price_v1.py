"""Strict read-only adapter from Fused Snapshot V1 to exact market prices."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from datetime import datetime
from numbers import Real
import sqlite3

from m3m3.data_contract.observation import Availability
from m3m3.data_contract.quality import QualityState
from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.fusion.v1 import FusedSnapshotCandidate
from m3m3.storage.fused_v1 import iter_fused_snapshot_candidates

CHAIN_NAMES = {"SOL": "solana:mainnet", "ROBINHOOD": "robinhood:mainnet"}


def adapt_fused_market_price(candidate, *, diagnostics=None):
    """Return a normalized observation only when all required evidence is reliable."""
    if not isinstance(candidate, FusedSnapshotCandidate):
        raise ValueError("validated Fused Snapshot V1 candidate required")
    if candidate.quality.state is QualityState.REJECT:
        if diagnostics is not None:
            diagnostics["rejected_quality"] = diagnostics.get("rejected_quality", 0) + 1
        return None
    snapshot = candidate.snapshot
    feature = snapshot.features.get("price_usd")
    if (feature is None or feature.availability is not Availability.VALUE
            or feature.unit != "USD" or feature.source_observed_at is None
            or feature.source_identifier is None or feature.source_observation_id is None):
        if diagnostics is not None:
            diagnostics["rejected_missing_evidence"] = diagnostics.get("rejected_missing_evidence", 0) + 1
        return None
    if (isinstance(feature.value, bool)
            or not isinstance(feature.value, (Real, Decimal))):
        if diagnostics is not None:
            diagnostics["rejected_invalid_value"] = diagnostics.get("rejected_invalid_value", 0) + 1
        return None
    try:
        price = Decimal(str(feature.value))
    except (InvalidOperation, ValueError):
        if diagnostics is not None:
            diagnostics["rejected_decimal"] = diagnostics.get("rejected_decimal", 0) + 1
        return None
    if not price.is_finite() or price <= 0:
        if diagnostics is not None:
            diagnostics["rejected_nonpositive"] = diagnostics.get("rejected_nonpositive", 0) + 1
        return None
    observed_at = datetime.fromisoformat(feature.source_observed_at.replace("Z", "+00:00"))
    fused_at = datetime.fromisoformat(snapshot.time.fused_at_utc.replace("Z", "+00:00"))
    if observed_at > fused_at:
        if diagnostics is not None:
            diagnostics["rejected_future_observation"] = diagnostics.get("rejected_future_observation", 0) + 1
        return None
    chain = CHAIN_NAMES.get(snapshot.identity.chain.upper())
    if chain is None:
        if diagnostics is not None:
            diagnostics["rejected_unknown_chain"] = diagnostics.get("rejected_unknown_chain", 0) + 1
        return None
    return CanonicalMarketPriceObservationV1(
        chain=chain, asset=CanonicalAssetReferenceV1.token(snapshot.identity.address),
        observed_at_utc=feature.source_observed_at, price_value=price,
        valuation_unit="USD_REFERENCE", source_identifier="M3M3:fusion/v1",
        source_observation_id=snapshot.identity.snapshot_id,
        quality_status=candidate.quality.state.value,
    )


def load_fused_market_prices(connection, *, chain=None, asset_identifier=None,
                             diagnostics=None):
    """Load adapted prices without creating tables or changing the database."""
    if not isinstance(connection, sqlite3.Connection):
        raise ValueError("SQLite connection required")
    fused_chain = None
    if chain is not None:
        fused_chain = next((key for key, value in CHAIN_NAMES.items() if value == chain), None)
        if fused_chain is None:
            return ()
    observations = []
    if diagnostics is not None:
        diagnostics["selected_rows"] = 0
        diagnostics["adapted_rows"] = 0
        diagnostics["rejected_rows"] = 0
    for candidate in iter_fused_snapshot_candidates(
            connection, chain=fused_chain, asset_identifier=asset_identifier,
            order_by=False):
        if diagnostics is not None:
            diagnostics["selected_rows"] += 1
        observation = adapt_fused_market_price(candidate, diagnostics=diagnostics)
        if observation is not None:
            observations.append(observation)
            if diagnostics is not None:
                diagnostics["adapted_rows"] += 1
        elif diagnostics is not None:
            diagnostics["rejected_rows"] += 1
    if diagnostics is not None:
        diagnostics["final_rows"] = len(observations)
        diagnostics["sort_key"] = "observed_at_utc,observation_id"
    return tuple(sorted(observations, key=lambda item: (item.observed_at_utc, item.observation_id)))
