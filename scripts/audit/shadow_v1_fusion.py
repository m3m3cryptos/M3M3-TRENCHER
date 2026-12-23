"""Read-only sensitivity audit for source-aware shadow V1 fusion."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sqlite3
from statistics import fmean
from typing import Any

from m3m3.data_contract.features import CORE_FEATURE_NAMES
from m3m3.data_contract.observation import Availability
from m3m3.fusion.v1 import (
    DIRECT_FEATURE_NAMES,
    TOKEN_INFO_SOURCE_IDENTIFIER,
    TRENCHES_SOURCE_IDENTIFIER,
    FusionPolicyV1,
    fuse_campaign,
)
from m3m3.storage.fused_v1 import load_shadow_source_observations


AUDITED_FEATURES = (*DIRECT_FEATURE_NAMES, "buy_tx_share_24h", "average_swap_usd_24h")
SENSITIVITY_WINDOWS_SECONDS = (60, 120, 300)


def open_read_only(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(f"Shadow database not found: {path}")
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def _coverage(candidates: list[Any]) -> dict[str, dict[str, float | int]]:
    total = len(candidates)
    result: dict[str, dict[str, float | int]] = {}
    for name in AUDITED_FEATURES:
        states = Counter(candidate.snapshot.features[name].availability.value for candidate in candidates)
        result[name] = {
            "value_count": states[Availability.VALUE.value],
            "coverage_ratio": states[Availability.VALUE.value] / total if total else 0.0,
            "unknown_count": states[Availability.UNKNOWN.value],
            "invalid_count": states[Availability.INVALID.value],
            "not_applicable_count": states[Availability.NOT_APPLICABLE.value],
        }
    return result


def _source_distribution(candidates: list[Any]) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for name in AUDITED_FEATURES:
        counts = Counter()
        for candidate in candidates:
            value = candidate.snapshot.features[name]
            if value.availability is Availability.VALUE:
                label = value.source_identifier or "VALUE_WITHOUT_SOURCE"
            else:
                # An unavailable feature may retain a source pointer explaining
                # why the policy rejected it.  Keep that distinct from a source
                # that actually supplied a fused value.
                label = "NO_VALID_VALUE" if value.source_identifier is None else f"NO_VALID_VALUE:{value.source_identifier}"
            counts[label] += 1
        result[name] = dict(sorted(counts.items()))
    return result


def _age_summary(candidates: list[Any]) -> dict[str, dict[str, float | int | None]]:
    ages: dict[str, list[float]] = defaultdict(list)
    for candidate in candidates:
        for name, value in candidate.snapshot.features.items():
            if (
                value.availability is Availability.VALUE
                and value.source_observation_id is not None
                and value.age_seconds is not None
            ):
                ages[name].append(float(value.age_seconds))
    return {
        name: {
            "selected_features": len(ages[name]),
            "mean_age_seconds": fmean(ages[name]) if ages[name] else None,
            "max_age_seconds": max(ages[name]) if ages[name] else None,
        }
        for name in AUDITED_FEATURES
    }


def summarize_fusion(sources: list[Any], *, max_source_age_seconds: float) -> dict[str, Any]:
    """Run fusion entirely in memory and summarize one explicit source window."""
    policy = FusionPolicyV1(max_source_age_seconds=max_source_age_seconds)
    candidates = fuse_campaign(sources, policy=policy)
    quality = Counter(candidate.quality.state.value for candidate in candidates)
    core_coverage = [candidate.quality.core_feature_coverage_ratio for candidate in candidates]
    both_sources = 0
    for candidate in candidates:
        selected = {
            value.source_identifier
            for value in candidate.snapshot.features.values()
            if (
                value.availability is Availability.VALUE
                and value.source_identifier in {TRENCHES_SOURCE_IDENTIFIER, TOKEN_INFO_SOURCE_IDENTIFIER}
            )
        }
        if selected == {TRENCHES_SOURCE_IDENTIFIER, TOKEN_INFO_SOURCE_IDENTIFIER}:
            both_sources += 1
    coverage = _coverage(candidates)
    return {
        "fusion_version": "m3m3-fusion/v1",
        "fusion_policy_version": policy.policy_version,
        "fusion_policy_hash": policy.policy_hash,
        "max_source_age_seconds": float(max_source_age_seconds),
        "fused_snapshots": len(candidates),
        "quality_state_counts": {state: int(quality.get(state, 0)) for state in ("ACCEPT", "DEGRADED", "REJECT")},
        "accept_rate": quality["ACCEPT"] / len(candidates) if candidates else 0.0,
        "core_coverage_ratio_mean": fmean(core_coverage) if core_coverage else 0.0,
        "coverage_by_feature": coverage,
        "source_distribution_by_feature": _source_distribution(candidates),
        "age_by_feature": _age_summary(candidates),
        "snapshots_using_both_sources": both_sources,
        "liquidity_recovered_from_trenches_zero": sum(
            candidate.liquidity_recovered_from_trenches_zero for candidate in candidates
        ),
        "volume_1h_coverage": coverage["volume_1h_usd"],
        "price_coverage": coverage["price_usd"],
        "market_cap_coverage": coverage["market_cap_usd"],
        "selected_source_age_ceiling_seconds": float(max_source_age_seconds),
    }


def audit_campaign(connection: sqlite3.Connection) -> dict[str, Any]:
    """Read source rows once, then compare the specified fusion sensitivities."""
    sources = load_shadow_source_observations(connection)
    return {
        "source_observations_read": len(sources),
        "source_tokens_read": len({(source.chain, source.address) for source in sources}),
        "windows": {
            str(window): summarize_fusion(sources, max_source_age_seconds=window)
            for window in SENSITIVITY_WINDOWS_SECONDS
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only M3M3 shadow V1 fusion sensitivity audit")
    parser.add_argument("--db", required=True, help="SQLite file containing shadow_v1_* source observations")
    parser.add_argument("--json", action="store_true", help="Emit the complete report as JSON")
    args = parser.parse_args(argv)
    try:
        connection = open_read_only(Path(args.db))
        try:
            report = audit_campaign(connection)
        finally:
            connection.close()
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"ERROR: {exc}")
        return 2
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    print("M3M3 SHADOW V1 - FUSION AUDIT (READ ONLY)")
    print("Source observations:", report["source_observations_read"], "| tokens:", report["source_tokens_read"])
    for window, values in report["windows"].items():
        print(
            f"window={window}s snapshots={values['fused_snapshots']} quality={values['quality_state_counts']} "
            f"accept_rate={values['accept_rate']:.3f} core_coverage={values['core_coverage_ratio_mean']:.3f} "
            f"both_sources={values['snapshots_using_both_sources']} "
            f"liquidity_recovery={values['liquidity_recovered_from_trenches_zero']}"
        )
        print(
            "  coverage:",
            "volume_1h=%.3f" % values["volume_1h_coverage"]["coverage_ratio"],
            "price=%.3f" % values["price_coverage"]["coverage_ratio"],
            "market_cap=%.3f" % values["market_cap_coverage"]["coverage_ratio"],
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
