"""Read-only comparison of GMGN Trenches discovery price vs subsequent token/info price."""
from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sqlite3
from typing import Any, Sequence

from m3m3.core.config import DATA_DIR
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER,
    TRENCHES_SOURCE_IDENTIFIER,
)


SCHEMA_VERSION = "gmgn-discovery-price-semantics/v1"
DEFAULT_SHADOW_DB = (
    DATA_DIR / "prospective" / "cohort_gmgn_v1" / "shadow.sqlite3"
)
DEFAULT_MATCH_WINDOW_SECONDS = 300


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")


def _readonly(path: str | Path) -> sqlite3.Connection:
    target = Path(path).expanduser().resolve()
    if not target.is_file():
        raise FileNotFoundError(target)
    connection = sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def _require_table(connection: sqlite3.Connection, table: str) -> None:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone()
    if row is None:
        raise ValueError(f"required table missing: {table}")


def _positive_decimal(value_json: str | None) -> Decimal | None:
    if value_json is None:
        return None
    try:
        value = json.loads(value_json)
        if isinstance(value, bool):
            return None
        decimal = Decimal(str(value))
    except (ValueError, TypeError, InvalidOperation, json.JSONDecodeError):
        return None
    if not decimal.is_finite() or decimal <= 0:
        return None
    return decimal


def _raw_decimal(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return result if result.is_finite() else None


def _raw_integer(value: Any) -> int | None:
    decimal = _raw_decimal(value)
    if decimal is None or decimal != decimal.to_integral_value():
        return None
    integer = int(decimal)
    return integer if 0 <= integer <= 30 else None


def _difference_bps(left: Decimal, right: Decimal) -> int:
    if right <= 0:
        raise ValueError("reference price must be positive")
    return int(
        (
            abs(left - right) / right * Decimal(10_000)
        ).to_integral_value()
    )


def _percentile(values: list[int], numerator: int, denominator: int) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, (len(ordered) * numerator + denominator - 1) // denominator)
    return ordered[min(rank - 1, len(ordered) - 1)]


def _bps(numerator: int, denominator: int) -> int | None:
    if denominator <= 0:
        return None
    return numerator * 10_000 // denominator


def _abbreviate(value: str) -> str:
    return value if len(value) <= 12 else f"{value[:4]}...{value[-4:]}"


def _json_path(payload: Any, *parts: str) -> Any:
    current = payload
    for part in parts:
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _compact_raw_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            "type": "object",
            "keys": sorted(str(key) for key in value)[:20],
        }
    if isinstance(value, list):
        return {"type": "array", "length": len(value)}
    return value


def _raw_price_context(raw_json: str | None) -> dict[str, Any]:
    if not raw_json:
        return {}
    try:
        payload = json.loads(raw_json)
    except json.JSONDecodeError:
        return {}
    return {
        "top_price": _compact_raw_value(_json_path(payload, "price")),
        "nested_price_price": _json_path(payload, "price", "price"),
        "normalized_market_price": _compact_raw_value(
            _json_path(payload, "normalized", "market", "price")
        ),
        "normalized_market_price_price": _json_path(
            payload, "normalized", "market", "price", "price"
        ),
        "market_cap": _json_path(payload, "market_cap"),
        "mc": _json_path(payload, "mc"),
        "decimals": _json_path(payload, "decimals"),
        "circulating_supply": _json_path(payload, "circulating_supply"),
        "total_supply": _json_path(payload, "total_supply"),
        "symbol": _json_path(payload, "symbol"),
        "name": _json_path(payload, "name"),
        "launchpad": _json_path(payload, "launchpad"),
        "launchpad_status": _json_path(payload, "launchpad_status"),
        "launchpad_platform": _json_path(payload, "launchpad_platform"),
        "migrated_pool": _json_path(payload, "migrated_pool"),
        "biggest_pool_address": _json_path(payload, "biggest_pool_address"),
        "pool_exchange": _json_path(payload, "pool", "exchange"),
    }


def _price_rows(
    connection: sqlite3.Connection,
    source_identifier: str,
    *,
    now_utc: str,
) -> list[dict[str, Any]]:
    rows = connection.execute(
        """SELECT o.observation_id,o.chain,o.address,o.captured_at_utc,
                  o.quality_state,o.raw_schema_version,o.raw_reference,
                  f.value_json,f.availability,f.unit,f.observed_at,
                  f.source_path,r.canonical_raw_json
           FROM shadow_v1_observations AS o
           JOIN shadow_v1_feature_values AS f
             ON f.observation_id=o.observation_id
           LEFT JOIN shadow_v1_raw_evidence AS r
             ON r.raw_hash=o.raw_hash
           WHERE o.source_identifier=?
             AND o.quality_state IN ('ACCEPT','DEGRADED')
             AND f.canonical_name='price_usd'
             AND f.availability='VALUE'
             AND o.captured_at_utc<=?
           ORDER BY o.chain,o.address,o.captured_at_utc,o.observation_id""",
        (source_identifier, now_utc),
    ).fetchall()
    output: list[dict[str, Any]] = []
    for row in rows:
        price = _positive_decimal(row["value_json"])
        if price is None:
            continue
        unit = None if row["unit"] is None else str(row["unit"])
        if unit not in {None, "USD"}:
            continue
        output.append(
            {
                "observation_id": str(row["observation_id"]),
                "chain": str(row["chain"]),
                "address": str(row["address"]),
                "captured_at_utc": str(row["captured_at_utc"]),
                "observed_at": (
                    None if row["observed_at"] is None else str(row["observed_at"])
                ),
                "quality_state": str(row["quality_state"]),
                "raw_schema_version": str(row["raw_schema_version"]),
                "raw_reference": (
                    None if row["raw_reference"] is None
                    else str(row["raw_reference"])
                ),
                "source_path": (
                    None if row["source_path"] is None
                    else str(row["source_path"])
                ),
                "raw_price_context": _raw_price_context(
                    None if row["canonical_raw_json"] is None
                    else str(row["canonical_raw_json"])
                ),
                "price": price,
            }
        )
    return output


def _summary(matches: Sequence[dict[str, Any]], source_count: int) -> dict[str, Any]:
    diffs = [int(item["absolute_difference_bps"]) for item in matches]
    deltas = [int(item["capture_delta_seconds"]) for item in matches]
    return {
        "source_price_observation_count": source_count,
        "matched_observation_count": len(matches),
        "unmatched_observation_count": source_count - len(matches),
        "match_rate_bps": _bps(len(matches), source_count),
        "absolute_difference_bps": {
            "p50": _percentile(diffs, 50, 100),
            "p95": _percentile(diffs, 95, 100),
            "max": max(diffs) if diffs else None,
            "within_100_bps": sum(value <= 100 for value in diffs),
            "within_500_bps": sum(value <= 500 for value in diffs),
            "within_1000_bps": sum(value <= 1000 for value in diffs),
        },
        "capture_delta_seconds": {
            "p50": _percentile(deltas, 50, 100),
            "p95": _percentile(deltas, 95, 100),
            "max": max(deltas) if deltas else None,
        },
    }


def _comparison_cohorts(
    matches: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    grouped: dict[
        tuple[str, str, str | None, str | None], list[dict[str, Any]]
    ] = defaultdict(list)
    for item in matches:
        key = (
            str(item["chain"]),
            str(item["token_info_raw_schema_version"]),
            item["discovery_source_path"],
            item["token_info_source_path"],
        )
        grouped[key].append(item)

    cohorts: list[dict[str, Any]] = []
    for (
        chain,
        token_info_schema,
        discovery_path,
        token_info_path,
    ), rows in grouped.items():
        diffs = [int(item["absolute_difference_bps"]) for item in rows]
        deltas = [int(item["capture_delta_seconds"]) for item in rows]
        cohorts.append(
            {
                "chain": chain,
                "token_info_raw_schema_version": token_info_schema,
                "discovery_source_path": discovery_path,
                "token_info_source_path": token_info_path,
                "count": len(rows),
                "absolute_difference_bps": {
                    "p50": _percentile(diffs, 50, 100),
                    "p95": _percentile(diffs, 95, 100),
                    "max": max(diffs) if diffs else None,
                    "within_100_bps": sum(value <= 100 for value in diffs),
                    "within_500_bps": sum(value <= 500 for value in diffs),
                    "within_1000_bps": sum(value <= 1000 for value in diffs),
                },
                "capture_delta_seconds": {
                    "p50": _percentile(deltas, 50, 100),
                    "p95": _percentile(deltas, 95, 100),
                    "max": max(deltas) if deltas else None,
                },
            }
        )
    return sorted(
        cohorts,
        key=lambda item: (
            item["chain"],
            item["token_info_raw_schema_version"],
            str(item["discovery_source_path"]),
            str(item["token_info_source_path"]),
        ),
    )


def _decimal_scale_hypothesis(
    matches: Sequence[dict[str, Any]],
    *,
    chain: str,
) -> dict[str, Any]:
    rows = [
        item
        for item in matches
        if item["chain"] == chain
        and item["absolute_difference_bps_if_decimal_scaled"] is not None
    ]
    raw_diffs = [int(item["absolute_difference_bps"]) for item in rows]
    scaled_diffs = [
        int(item["absolute_difference_bps_if_decimal_scaled"])
        for item in rows
    ]
    internal = [
        int(item["discovery_price_vs_market_cap_implied_bps"])
        for item in rows
        if item["discovery_price_vs_market_cap_implied_bps"] is not None
    ]
    return {
        "chain": chain,
        "eligible_pair_count": len(rows),
        "raw_absolute_difference_bps": {
            "p50": _percentile(raw_diffs, 50, 100),
            "p95": _percentile(raw_diffs, 95, 100),
            "max": max(raw_diffs) if raw_diffs else None,
            "within_100_bps": sum(value <= 100 for value in raw_diffs),
            "within_500_bps": sum(value <= 500 for value in raw_diffs),
            "within_1000_bps": sum(value <= 1000 for value in raw_diffs),
        },
        "decimal_scaled_absolute_difference_bps": {
            "p50": _percentile(scaled_diffs, 50, 100),
            "p95": _percentile(scaled_diffs, 95, 100),
            "max": max(scaled_diffs) if scaled_diffs else None,
            "within_100_bps": sum(value <= 100 for value in scaled_diffs),
            "within_500_bps": sum(value <= 500 for value in scaled_diffs),
            "within_1000_bps": sum(value <= 1000 for value in scaled_diffs),
        },
        "discovery_price_vs_market_cap_implied_bps": {
            "count": len(internal),
            "p50": _percentile(internal, 50, 100),
            "p95": _percentile(internal, 95, 100),
            "max": max(internal) if internal else None,
        },
        "interpretation": (
            "Hypothesis only: multiply token/info price by 10^decimals before "
            "comparing with Trenches. No production normalization is changed."
        ),
    }


def _conditional_scale_summary(
    matches: Sequence[dict[str, Any]],
    *,
    chain: str,
) -> dict[str, Any]:
    rows = [
        item
        for item in matches
        if item["chain"] == chain
        and item["absolute_difference_bps_if_decimal_scaled"] is not None
    ]
    raw_better_or_equal = 0
    scaled_better = 0
    rescued_100 = 0
    rescued_500 = 0
    rescued_1000 = 0
    by_decimals: dict[int, dict[str, int]] = defaultdict(
        lambda: {
            "count": 0,
            "raw_within_1000_bps": 0,
            "scaled_within_1000_bps": 0,
            "scaled_better": 0,
            "scaled_rescue_within_1000_bps": 0,
        }
    )
    scaled_better_launchpad: Counter[str] = Counter()

    for item in rows:
        raw = int(item["absolute_difference_bps"])
        scaled = int(item["absolute_difference_bps_if_decimal_scaled"])
        decimals = item.get("token_decimals")
        if type(decimals) is int:
            bucket = by_decimals[decimals]
            bucket["count"] += 1
            bucket["raw_within_1000_bps"] += raw <= 1000
            bucket["scaled_within_1000_bps"] += scaled <= 1000

        if scaled < raw:
            scaled_better += 1
            if type(decimals) is int:
                by_decimals[decimals]["scaled_better"] += 1
            if raw > 100 and scaled <= 100:
                rescued_100 += 1
            if raw > 500 and scaled <= 500:
                rescued_500 += 1
            if raw > 1000 and scaled <= 1000:
                rescued_1000 += 1
                if type(decimals) is int:
                    by_decimals[decimals][
                        "scaled_rescue_within_1000_bps"
                    ] += 1
            context = item.get("token_info_raw_price_context") or {}
            launchpad = context.get("launchpad_platform") or context.get(
                "launchpad"
            )
            scaled_better_launchpad[str(launchpad or "UNKNOWN")] += 1
        else:
            raw_better_or_equal += 1

    return {
        "chain": chain,
        "eligible_pair_count": len(rows),
        "raw_better_or_equal_count": raw_better_or_equal,
        "scaled_better_count": scaled_better,
        "scaled_better_rate_bps": _bps(scaled_better, len(rows)),
        "scaled_rescue_within_100_bps": rescued_100,
        "scaled_rescue_within_500_bps": rescued_500,
        "scaled_rescue_within_1000_bps": rescued_1000,
        "by_decimals": {
            str(decimals): values
            for decimals, values in sorted(by_decimals.items())
        },
        "scaled_better_launchpad_counts": dict(
            scaled_better_launchpad.most_common()
        ),
        "interpretation": (
            "A rescue counts only when raw price misses the threshold and the "
            "10^decimals hypothesis enters it. This detects conditional provider "
            "anomalies without applying a global normalization transform."
        ),
    }


def evaluate_discovery_price_semantics(
    shadow_db: str | Path = DEFAULT_SHADOW_DB,
    *,
    now_utc: str | None = None,
    match_window_seconds: int = DEFAULT_MATCH_WINDOW_SECONDS,
    sample_limit: int = 10,
) -> dict[str, Any]:
    if type(match_window_seconds) is not int or match_window_seconds < 0:
        raise ValueError("match window must be an exact nonnegative integer")
    if type(sample_limit) is not int or sample_limit < 0:
        raise ValueError("sample limit must be an exact nonnegative integer")

    now_value = utc_timestamp(now_utc or _now())
    with closing(_readonly(shadow_db)) as connection:
        _require_table(connection, "shadow_v1_observations")
        _require_table(connection, "shadow_v1_feature_values")
        _require_table(connection, "shadow_v1_raw_evidence")
        trenches = _price_rows(
            connection,
            TRENCHES_SOURCE_IDENTIFIER,
            now_utc=now_value,
        )
        token_info = _price_rows(
            connection,
            TOKEN_INFO_SOURCE_IDENTIFIER,
            now_utc=now_value,
        )

    token_info_by_asset: dict[
        tuple[str, str], list[dict[str, Any]]
    ] = defaultdict(list)
    for row in token_info:
        token_info_by_asset[(row["chain"], row["address"])].append(row)

    token_times: dict[tuple[str, str], list[datetime]] = {
        key: [_dt(row["captured_at_utc"]) for row in rows]
        for key, rows in token_info_by_asset.items()
    }

    matches: list[dict[str, Any]] = []
    by_chain_source_count: dict[str, int] = defaultdict(int)
    by_chain_matches: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for discovery in trenches:
        chain = str(discovery["chain"])
        by_chain_source_count[chain] += 1
        key = (chain, str(discovery["address"]))
        candidates = token_info_by_asset.get(key)
        if not candidates:
            continue
        discovery_time = _dt(str(discovery["captured_at_utc"]))
        times = token_times[key]
        index = bisect_left(times, discovery_time)
        if index >= len(candidates):
            continue
        reference = candidates[index]
        delta = int(
            (
                _dt(str(reference["captured_at_utc"])) - discovery_time
            ).total_seconds()
        )
        if delta < 0 or delta > match_window_seconds:
            continue

        discovery_price = discovery["price"]
        reference_price = reference["price"]
        difference_bps = _difference_bps(
            discovery_price,
            reference_price,
        )
        token_decimals = _raw_integer(
            reference["raw_price_context"].get("decimals")
        )
        decimal_scaled_reference = (
            None
            if token_decimals is None
            else reference_price * (Decimal(10) ** token_decimals)
        )
        decimal_scaled_difference_bps = (
            None
            if decimal_scaled_reference is None
            or decimal_scaled_reference <= 0
            else _difference_bps(
                discovery_price,
                decimal_scaled_reference,
            )
        )

        discovery_market_cap = _raw_decimal(
            discovery["raw_price_context"].get("market_cap")
        )
        discovery_total_supply = _raw_decimal(
            discovery["raw_price_context"].get("total_supply")
        )
        discovery_implied_price = (
            None
            if discovery_market_cap is None
            or discovery_total_supply is None
            or discovery_market_cap <= 0
            or discovery_total_supply <= 0
            else discovery_market_cap / discovery_total_supply
        )
        discovery_internal_difference_bps = (
            None
            if discovery_implied_price is None
            else _difference_bps(
                discovery_price,
                discovery_implied_price,
            )
        )

        match = {
            "chain": chain,
            "address": str(discovery["address"]),
            "address_display": _abbreviate(str(discovery["address"])),
            "discovery_observation_id": str(discovery["observation_id"]),
            "token_info_observation_id": str(reference["observation_id"]),
            "discovery_captured_at_utc": str(discovery["captured_at_utc"]),
            "token_info_captured_at_utc": str(reference["captured_at_utc"]),
            "capture_delta_seconds": delta,
            "discovery_price": str(discovery_price),
            "token_info_price": str(reference_price),
            "absolute_difference_bps": difference_bps,
            "discovery_source_path": discovery["source_path"],
            "token_info_source_path": reference["source_path"],
            "discovery_raw_schema_version": discovery["raw_schema_version"],
            "token_info_raw_schema_version": reference["raw_schema_version"],
            "discovery_raw_price_context": discovery["raw_price_context"],
            "token_info_raw_price_context": reference["raw_price_context"],
            "token_decimals": token_decimals,
            "token_info_price_times_10_pow_decimals": (
                None
                if decimal_scaled_reference is None
                else str(decimal_scaled_reference)
            ),
            "absolute_difference_bps_if_decimal_scaled": (
                decimal_scaled_difference_bps
            ),
            "discovery_market_cap_implied_price": (
                None
                if discovery_implied_price is None
                else str(discovery_implied_price)
            ),
            "discovery_price_vs_market_cap_implied_bps": (
                discovery_internal_difference_bps
            ),
        }
        matches.append(match)
        by_chain_matches[chain].append(match)

    discovery_token_keys = {
        (row["chain"], row["address"]) for row in trenches
    }
    token_info_token_keys = {
        (row["chain"], row["address"]) for row in token_info
    }
    matched_token_keys = {
        (item["chain"], item["address"]) for item in matches
    }
    unique_discovery_tokens = len(discovery_token_keys)
    unique_token_info_tokens = len(token_info_token_keys)
    unique_matched_tokens = len(matched_token_keys)

    unique_by_chain: dict[str, dict[str, int | None]] = {}
    for chain in sorted({row["chain"] for row in trenches}):
        discovery_keys = {
            key for key in discovery_token_keys if key[0] == chain
        }
        matched_keys = {
            key for key in matched_token_keys if key[0] == chain
        }
        unique_by_chain[chain] = {
            "discovery_price_tokens": len(discovery_keys),
            "matched_tokens": len(matched_keys),
            "match_rate_bps": _bps(len(matched_keys), len(discovery_keys)),
        }

    worst = sorted(
        matches,
        key=lambda item: (
            item["absolute_difference_bps"],
            item["capture_delta_seconds"],
            item["discovery_observation_id"],
        ),
        reverse=True,
    )[:sample_limit]

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "OK",
        "read_only": True,
        "generated_at_utc": now_value,
        "match_window_seconds": match_window_seconds,
        "discovery_source_identifier": TRENCHES_SOURCE_IDENTIFIER,
        "reference_source_identifier": TOKEN_INFO_SOURCE_IDENTIFIER,
        "discovery_price_unique_tokens": unique_discovery_tokens,
        "token_info_price_unique_tokens": unique_token_info_tokens,
        "matched_unique_tokens": unique_matched_tokens,
        "unique_token_match_rate_bps": _bps(
            unique_matched_tokens,
            unique_discovery_tokens,
        ),
        "unique_token_match_by_chain": unique_by_chain,
        "overall": _summary(matches, len(trenches)),
        "by_chain": {
            chain: _summary(
                by_chain_matches.get(chain, ()),
                by_chain_source_count[chain],
            )
            for chain in sorted(by_chain_source_count)
        },
        "comparison_cohorts": _comparison_cohorts(matches),
        "decimal_scale_hypothesis": {
            chain: _decimal_scale_hypothesis(matches, chain=chain)
            for chain in sorted(by_chain_source_count)
        },
        "conditional_decimal_scale": {
            chain: _conditional_scale_summary(matches, chain=chain)
            for chain in sorted(by_chain_source_count)
        },
        "worst_difference_samples": worst,
        "interpretation": {
            "purpose": (
                "This is a retrospective source-semantics diagnostic. It tests "
                "whether a GMGN Trenches price resembles the next positive "
                "GMGN token/info price for the same token inside the configured "
                "window."
            ),
            "match_rates": (
                "Observation-level match rate counts repeated Trenches captures. "
                "Unique-token match rate is reported separately and should be "
                "used when discussing token coverage."
            ),
            "causality": (
                "A close price comparison does not prove identical provider "
                "semantics, execution availability, or suitability as a live "
                "trading price."
            ),
            "fusion": (
                "Fusion V1 already permits price_usd from any eligible source, "
                "including Trenches, but materialization currently uses "
                "GMGN token/info observations as snapshot anchors."
            ),
            "decimal_scale_hypothesis": (
                "The diagnostic reports a non-mutating hypothesis comparison "
                "using token/info price multiplied by 10^decimals. It does not "
                "change normalization or assert that scaling is provider-correct. "
                "Global scaling should be rejected when it worsens the cohort; "
                "conditional rescue counts are reported separately."
            ),
        },
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shadow-db", type=Path, default=DEFAULT_SHADOW_DB)
    parser.add_argument("--now-utc")
    parser.add_argument(
        "--match-window-seconds",
        type=int,
        default=DEFAULT_MATCH_WINDOW_SECONDS,
    )
    parser.add_argument("--sample-limit", type=int, default=10)
    parser.add_argument("--compact", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = evaluate_discovery_price_semantics(
            args.shadow_db,
            now_utc=args.now_utc,
            match_window_seconds=args.match_window_seconds,
            sample_limit=args.sample_limit,
        )
    except (FileNotFoundError, ValueError, sqlite3.Error):
        print(
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "REJECTED",
                    "reason": "invalid or unavailable shadow evidence",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 2
    print(
        json.dumps(
            report,
            sort_keys=True,
            separators=(",", ":") if args.compact else None,
            indent=None if args.compact else 2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
