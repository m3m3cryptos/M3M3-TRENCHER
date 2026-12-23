"""Canonical GMGN data-quality and raw-audit helpers."""
from __future__ import annotations

from typing import Any


def flatten(value: Any, prefix: str = "") -> dict[str, Any]:
    """Flatten nested mappings while keeping lists as leaf observations."""
    result: dict[str, Any] = {}
    if isinstance(value, dict):
        for key, child in value.items():
            child_prefix = f"{prefix}.{key}" if prefix else str(key)
            result.update(flatten(child, child_prefix))
    elif isinstance(value, list):
        result[prefix] = value
    else:
        result[prefix] = value
    return result


def calculate_flow_coverage(flow: dict[str, Any]) -> dict[str, dict[str, float | int]]:
    """Measure completeness of the six core flow fields per time window."""
    windows = ("1m", "5m", "1h", "6h", "24h")
    metrics = ("volume", "buy_volume", "sell_volume", "buys", "sells", "swaps")
    coverage: dict[str, dict[str, float | int]] = {}
    for window in windows:
        present = sum(flow.get(f"{metric}_{window}") is not None for metric in metrics)
        total = len(metrics)
        coverage[window] = {
            "present": present,
            "total": total,
            "ratio": present / total if total else 0.0,
        }
    return coverage


def build_data_quality(normalized: dict[str, Any], info: dict[str, Any], security: dict[str, Any]) -> dict[str, Any]:
    """Return deterministic completeness and source-availability metrics."""
    flat = flatten(normalized)
    total = len(flat)
    present = sum(value is not None for value in flat.values())
    market = normalized.get("market") or {}
    flow = normalized.get("flow") or {}
    creator = normalized.get("creator") or {}
    wallets = normalized.get("wallets") or {}
    security_data = normalized.get("security") or {}
    pool = normalized.get("pool") or {}
    flow_coverage = calculate_flow_coverage(flow)
    ratios = [item["ratio"] for item in flow_coverage.values()]
    average_flow_coverage = sum(ratios) / len(ratios) if ratios else 0.0
    return {
        "normalized_fields": total,
        "present_fields": present,
        "missing_fields": total - present,
        "normalized_coverage": present / total if total else 0.0,
        "info_available": bool(info),
        "security_available": bool(security),
        "market_available": market.get("price") is not None,
        "market_cap_available": market.get("market_cap") is not None,
        "market_cap_source": market.get("market_cap_source"),
        "liquidity_available": market.get("liquidity") is not None,
        "flow_available": any(value is not None for value in flow.values()),
        "flow_coverage": flow_coverage,
        "average_flow_coverage": average_flow_coverage,
        "creator_available": creator.get("creator_address") is not None,
        "wallet_intelligence_available": any(value is not None for value in wallets.values()),
        "security_data_available": any(value is not None for value in security_data.values()),
        "pool_available": pool.get("pool_address") is not None,
    }


def audit_raw(info: dict[str, Any], security: dict[str, Any]) -> dict[str, Any]:
    """Describe raw GMGN field presence without copying or mutating payloads."""
    def keys(value: Any) -> list[str]:
        return list(value.keys()) if isinstance(value, dict) else []

    return {
        "info_top_level_fields": len(info),
        "security_top_level_fields": len(security),
        "info_top_level_keys": keys(info),
        "security_top_level_keys": keys(security),
        "price_fields": keys(info.get("price")),
        "pool_fields": keys(info.get("pool")),
        "dev_fields": keys(info.get("dev")),
        "stat_fields": keys(info.get("stat")),
        "wallet_fields": keys(info.get("wallet_tags_stat")),
        "link_fields": keys(info.get("link")),
        "security_lock_fields": keys(security.get("lock_summary")),
    }


__all__ = ["flatten", "calculate_flow_coverage", "build_data_quality", "audit_raw"]
