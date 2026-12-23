"""Canonical GMGN observation adapter.

This module composes the provider parsing/extraction boundary with deterministic
feature derivation and data-quality evidence. Risk assessment remains a
separate layer so acquisition never makes a trading decision.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Any

from m3m3.core.models import TokenSnapshot
from m3m3.normalization import normalize_observation

from .derived import build_derived
from .extractors import extract_all, safe_dict
from .parser import unwrap_data
from .quality import audit_raw, build_data_quality


def _merge_observation_sections(existing: dict[str, Any], fresh: dict[str, Any]) -> dict[str, Any]:
    """Overlay only actually observed fresh values on replayed legacy data."""
    merged = dict(existing)
    for key, value in fresh.items():
        if value is not None:
            merged[key] = value
    return merged


class GMGNAdapter:
    """Convert acquired GMGN payloads into canonical snapshots."""

    def __init__(self, *, source: str = "gmgn") -> None:
        self.source = source

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        chain: str,
        observed_at: str | None = None,
        raw_ref: str | None = None,
        now: float | None = None,
    ) -> TokenSnapshot:
        """Normalize one provider observation and retain source evidence."""
        data = unwrap_data(payload)
        if not isinstance(data, dict):
            raise TypeError("GMGN data must be a dict")

        raw_provider = safe_dict(data.get("raw"))
        source_data = raw_provider or data
        info = safe_dict(source_data.get("info"))
        security = safe_dict(source_data.get("security"))
        existing_normalized = safe_dict(data.get("normalized"))
        address = str(
            info.get("address")
            or data.get("address")
            or safe_dict(existing_normalized.get("identity")).get("address")
            or ""
        )

        extracted = extract_all(info, security, chain, address)
        normalized: dict[str, Any] = {}
        for section in extracted:
            normalized[section] = _merge_observation_sections(
                safe_dict(existing_normalized.get(section)),
                safe_dict(extracted.get(section)),
            )

        derived = build_derived(normalized, now=now)
        existing_derived = safe_dict(data.get("derived"))
        derived = _merge_observation_sections(existing_derived, derived)

        quality = build_data_quality(normalized, info, security)
        raw_audit = audit_raw(info, security)

        enriched = dict(data)
        enriched["normalized"] = normalized
        enriched["derived"] = derived
        enriched["data_quality"] = quality
        enriched["raw_audit"] = raw_audit
        if raw_provider:
            enriched["raw"] = raw_provider

        snapshot = normalize_observation(
            enriched,
            chain=chain,
            observed_at=observed_at,
            source=self.source,
            raw_ref=raw_ref,
        )

        # The normalization contract may backfill legacy flat fields from
        # ``info``, ``price`` and ``stat``. Recompute derived metrics from that
        # final canonical view so derived features see the same evidence.
        final_normalized = {
            "identity": {
                "chain": snapshot.identity.chain,
                "address": snapshot.identity.address,
                "symbol": snapshot.identity.symbol,
                "name": snapshot.identity.name,
                **safe_dict(normalized.get("identity")),
            },
            "market": snapshot.market,
            "flow": snapshot.flow,
            "pool": normalized.get("pool", {}),
            "creator": snapshot.creator,
            "wallets": snapshot.wallets,
            "launchpad": normalized.get("launchpad", {}),
            "social": normalized.get("social", {}),
            "security": snapshot.security,
            "fees": normalized.get("fees", {}),
        }
        final_derived = build_derived(final_normalized, now=now)
        final_derived = _merge_observation_sections(existing_derived, final_derived)
        return replace(snapshot, derived=final_derived)


def normalize_gmgn(
    payload: dict[str, Any],
    *,
    chain: str,
    observed_at: str | None = None,
    raw_ref: str | None = None,
    source: str = "gmgn",
    now: float | None = None,
) -> TokenSnapshot:
    """Functional entry point for callers that do not need an adapter object."""
    return GMGNAdapter(source=source).normalize(
        payload,
        chain=chain,
        observed_at=observed_at,
        raw_ref=raw_ref,
        now=now,
    )


__all__ = ["GMGNAdapter", "normalize_gmgn"]
