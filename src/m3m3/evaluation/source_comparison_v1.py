"""Read-only GMGN vs Gecko source comparison V1.

The comparator never opens either source database in write mode. It measures
collector-observed coverage, prospective first-seen timing and point-in-time
market disagreement while preserving missing != zero.

"Lead" in this report means *first observed by our collectors*. It does not
claim to measure a provider's internal discovery timestamp.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import median
from typing import Any, Iterable

from m3m3.core.identity import abbreviate_address, canonical_chain


SCHEMA_VERSION = "gmgn-gecko-comparison/v1"
DEFAULT_GMGN_DB = Path("data/prospective/cohort_gmgn_v1/shadow.sqlite3")
DEFAULT_GECKO_DB = Path("data/prospective/gecko_shadow_v1.sqlite3")
DEFAULT_MAX_PAIR_SKEW_SECONDS = 180.0
DEFAULT_SAMPLE_LIMIT = 10
EVM_CHAINS = frozenset({"robinhood", "ethereum"})
GMGN_DISCOVERY_SOURCE = "GMGN:market/trenches"
GMGN_MARKET_SOURCE_PRIORITY = {
    "GMGN:token/info": 0,
    "GMGN:market/trenches": 1,
}

MARKET_METRICS = (
    "price_usd",
    "liquidity_usd",
    "market_cap_usd",
    "volume_1h_usd",
    "volume_24h_usd",
)


@dataclass(frozen=True)
class SourceObservation:
    source: str
    chain: str
    address: str
    observed_at_utc: str
    source_detail: str
    symbol: str | None = None
    pool_address: str | None = None
    price_usd: float | None = None
    liquidity_usd: float | None = None
    market_cap_usd: float | None = None
    volume_1h_usd: float | None = None
    volume_24h_usd: float | None = None

    @property
    def key(self) -> tuple[str, str]:
        return self.chain, self.address

    @property
    def epoch(self) -> float:
        return _timestamp(self.observed_at_utc).timestamp()


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _canonical_comparison_chain(value: str) -> str:
    text = str(value or "").strip().lower()
    aliases = {
        "solana:mainnet": "sol",
        "robinhood:mainnet": "robinhood",
    }
    return aliases.get(text, canonical_chain(text))


def _canonical_address(chain: str, address: str) -> str:
    value = str(address or "").strip()
    if not value:
        raise ValueError("source observation address is required")
    return value.lower() if chain in EVM_CHAINS else value


def _finite_number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _json_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        decoded = json.loads(value) if isinstance(value, str) else value
    except json.JSONDecodeError:
        return None
    return _finite_number(decoded)


def _readonly(path: str | Path) -> sqlite3.Connection:
    resolved = Path(path).expanduser().resolve()
    if not resolved.is_file():
        raise FileNotFoundError(resolved)
    connection = sqlite3.connect(
        f"file:{resolved.as_posix()}?mode=ro",
        uri=True,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def _require_table(connection: sqlite3.Connection, name: str) -> None:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (name,),
    ).fetchone()
    if row is None:
        raise ValueError(f"required source table is missing: {name}")


def _gmgn_feature_path_counts(
    connection: sqlite3.Connection,
) -> dict[str, dict[str, int]]:
    _require_table(connection, "shadow_v1_observations")
    _require_table(connection, "shadow_v1_feature_values")
    columns = {
        str(row["name"])
        for row in connection.execute(
            "PRAGMA table_info(shadow_v1_feature_values)"
        ).fetchall()
    }
    report: dict[str, dict[str, int]] = {}

    # Some historical/minimal research fixtures predate the source_path column.
    # Provenance diagnostics must degrade explicitly rather than breaking the
    # entire read-only comparison.
    if "source_path" not in columns:
        for metric in MARKET_METRICS:
            count = int(
                connection.execute(
                    """SELECT COUNT(*)
                       FROM shadow_v1_feature_values AS f
                       JOIN shadow_v1_observations AS o
                         ON o.observation_id=f.observation_id
                       WHERE o.source_provider='GMGN'
                         AND f.canonical_name=?""",
                    (metric,),
                ).fetchone()[0]
            )
            report[metric] = (
                {"<UNAVAILABLE_IN_SCHEMA>": count}
                if count
                else {}
            )
        return report

    for metric in MARKET_METRICS:
        rows = connection.execute(
            """SELECT COALESCE(f.source_path,'<NULL>') AS source_path,
                      COUNT(*) AS count
               FROM shadow_v1_feature_values AS f
               JOIN shadow_v1_observations AS o
                 ON o.observation_id=f.observation_id
               WHERE o.source_provider='GMGN'
                 AND f.canonical_name=?
               GROUP BY COALESCE(f.source_path,'<NULL>')
               ORDER BY count DESC,source_path""",
            (metric,),
        ).fetchall()
        report[metric] = {
            str(row["source_path"]): int(row["count"])
            for row in rows
        }
    return report


def _gmgn_rows(connection: sqlite3.Connection) -> tuple[SourceObservation, ...]:
    _require_table(connection, "shadow_v1_observations")
    _require_table(connection, "shadow_v1_feature_values")
    feature_names = ",".join("?" for _ in MARKET_METRICS)
    sql = f"""
        SELECT
            o.observation_id,
            o.chain,
            o.address,
            o.captured_at_utc,
            o.source_identifier,
            o.normalized_json,
            f.canonical_name,
            f.value_json,
            f.availability
        FROM shadow_v1_observations AS o
        LEFT JOIN shadow_v1_feature_values AS f
          ON f.observation_id=o.observation_id
         AND f.canonical_name IN ({feature_names})
        WHERE o.source_provider='GMGN'
        ORDER BY o.captured_at_utc,o.observation_id,f.canonical_name
    """
    grouped: dict[str, dict[str, Any]] = {}
    for row in connection.execute(sql, MARKET_METRICS):
        item = grouped.setdefault(
            str(row["observation_id"]),
            {
                "chain": row["chain"],
                "address": row["address"],
                "captured_at_utc": row["captured_at_utc"],
                "source_identifier": row["source_identifier"],
                "normalized_json": row["normalized_json"],
                "features": {},
            },
        )
        if row["canonical_name"] is not None and row["availability"] == "VALUE":
            item["features"][str(row["canonical_name"])] = _json_number(
                row["value_json"]
            )

    result: list[SourceObservation] = []
    for item in grouped.values():
        chain = _canonical_comparison_chain(item["chain"])
        try:
            normalized = json.loads(item["normalized_json"] or "{}")
        except json.JSONDecodeError:
            normalized = {}
        identity = normalized.get("identity") if isinstance(normalized, dict) else {}
        if not isinstance(identity, dict):
            identity = {}
        features = item["features"]
        result.append(
            SourceObservation(
                source="GMGN",
                chain=chain,
                address=_canonical_address(chain, item["address"]),
                observed_at_utc=str(item["captured_at_utc"]),
                source_detail=str(item["source_identifier"]),
                symbol=(
                    str(identity["symbol"])
                    if identity.get("symbol")
                    else None
                ),
                price_usd=features.get("price_usd"),
                liquidity_usd=features.get("liquidity_usd"),
                market_cap_usd=features.get("market_cap_usd"),
                volume_1h_usd=features.get("volume_1h_usd"),
                volume_24h_usd=features.get("volume_24h_usd"),
            )
        )
    return tuple(result)


def _gecko_rows(connection: sqlite3.Connection) -> tuple[SourceObservation, ...]:
    _require_table(connection, "gecko_shadow_v1_observations")
    rows = connection.execute(
        """
        SELECT chain,view,pool_address,base_token_address,base_token_symbol,
               observed_at_utc,base_token_price_usd,reserve_usd,market_cap_usd,
               volume_h1_usd,volume_h24_usd,freshness
        FROM gecko_shadow_v1_observations
        WHERE base_token_address IS NOT NULL
        ORDER BY observed_at_utc,observation_id
        """
    ).fetchall()
    result: list[SourceObservation] = []
    for row in rows:
        if row["freshness"] != "FRESH":
            continue
        chain = _canonical_comparison_chain(row["chain"])
        result.append(
            SourceObservation(
                source="GECKO",
                chain=chain,
                address=_canonical_address(chain, row["base_token_address"]),
                observed_at_utc=str(row["observed_at_utc"]),
                source_detail=str(row["view"]),
                symbol=(
                    str(row["base_token_symbol"])
                    if row["base_token_symbol"]
                    else None
                ),
                pool_address=str(row["pool_address"]),
                price_usd=_finite_number(row["base_token_price_usd"]),
                liquidity_usd=_finite_number(row["reserve_usd"]),
                market_cap_usd=_finite_number(row["market_cap_usd"]),
                volume_1h_usd=_finite_number(row["volume_h1_usd"]),
                volume_24h_usd=_finite_number(row["volume_h24_usd"]),
            )
        )
    return tuple(result)


def _group(rows: Iterable[SourceObservation]) -> dict[tuple[str, str], list[SourceObservation]]:
    grouped: dict[tuple[str, str], list[SourceObservation]] = defaultdict(list)
    for row in rows:
        grouped[row.key].append(row)
    for values in grouped.values():
        values.sort(key=lambda item: (item.epoch, item.source_detail))
    return dict(grouped)


def _span(rows: Iterable[SourceObservation]) -> tuple[str | None, str | None]:
    values = list(rows)
    if not values:
        return None, None
    ordered = sorted(values, key=lambda item: item.epoch)
    return ordered[0].observed_at_utc, ordered[-1].observed_at_utc


def _within(row: SourceObservation, start: float, end: float) -> bool:
    return start <= row.epoch <= end


def _first(rows: Iterable[SourceObservation]) -> SourceObservation | None:
    values = list(rows)
    return min(values, key=lambda item: item.epoch) if values else None


def _symbol_for(
    key: tuple[str, str],
    gmgn: dict[tuple[str, str], list[SourceObservation]],
    gecko: dict[tuple[str, str], list[SourceObservation]],
) -> str | None:
    for source in (gmgn.get(key, ()), gecko.get(key, ())):
        for row in source:
            if row.symbol:
                return row.symbol
    return None


def _label(
    key: tuple[str, str],
    gmgn: dict[tuple[str, str], list[SourceObservation]],
    gecko: dict[tuple[str, str], list[SourceObservation]],
) -> str:
    symbol = _symbol_for(key, gmgn, gecko) or "TOKEN"
    return f"{symbol} {abbreviate_address(key[1])}"


def _sample_keys(
    keys: Iterable[tuple[str, str]],
    gmgn: dict[tuple[str, str], list[SourceObservation]],
    gecko: dict[tuple[str, str], list[SourceObservation]],
    limit: int,
) -> list[dict[str, str]]:
    return [
        {"chain": chain, "token": _label((chain, address), gmgn, gecko)}
        for chain, address in sorted(keys)[:limit]
    ]


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * q
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def _symmetric_pct_delta(left: float, right: float) -> float:
    denominator = (abs(left) + abs(right)) / 2.0
    if denominator == 0:
        return 0.0
    return abs(left - right) / denominator * 100.0


def _deepest_gecko_pool(rows: Iterable[SourceObservation]) -> str | None:
    grouped: dict[str, list[SourceObservation]] = defaultdict(list)
    for row in rows:
        if row.pool_address:
            grouped[row.pool_address].append(row)
    if not grouped:
        return None

    def score(item: tuple[str, list[SourceObservation]]):
        pool, observations = item
        reserves = [
            row.liquidity_usd
            for row in observations
            if row.liquidity_usd is not None
        ]
        max_reserve = max(reserves) if reserves else -1.0
        latest = max(row.epoch for row in observations)
        return (max_reserve, latest, pool)

    return max(grouped.items(), key=score)[0]


def _best_metric_pair(
    gmgn_rows: Iterable[SourceObservation],
    gecko_rows: Iterable[SourceObservation],
    metric: str,
    *,
    max_skew_seconds: float,
    allowed_gmgn_sources: frozenset[str] | None = None,
) -> tuple[SourceObservation, SourceObservation, float] | None:
    left = [
        row for row in gmgn_rows
        if getattr(row, metric) is not None
        and (
            allowed_gmgn_sources is None
            or row.source_detail in allowed_gmgn_sources
        )
    ]
    gecko_candidates = list(gecko_rows)
    pool = _deepest_gecko_pool(gecko_candidates)
    right = [
        row for row in gecko_candidates
        if (pool is None or row.pool_address == pool)
        and getattr(row, metric) is not None
    ]
    candidates = []
    for gmgn_row in left:
        priority = GMGN_MARKET_SOURCE_PRIORITY.get(gmgn_row.source_detail, 2)
        for gecko_row in right:
            skew = abs(gmgn_row.epoch - gecko_row.epoch)
            if skew > max_skew_seconds:
                continue
            latest = max(gmgn_row.epoch, gecko_row.epoch)
            candidates.append(
                (priority, skew, -latest, gmgn_row, gecko_row)
            )
    if not candidates:
        return None
    _, skew, _, gmgn_row, gecko_row = min(
        candidates,
        key=lambda item: item[:3],
    )
    return gmgn_row, gecko_row, skew


def _inventory_by_chain(keys: Iterable[tuple[str, str]]) -> dict[str, int]:
    counts: dict[str, int] = defaultdict(int)
    for chain, _ in keys:
        counts[chain] += 1
    return dict(sorted(counts.items()))


def _filtered_market_agreement_report(
    *,
    overlap: set[tuple[str, str]],
    gmgn_market_grouped: dict[
        tuple[str, str], list[SourceObservation]
    ],
    gmgn_label_grouped: dict[
        tuple[str, str], list[SourceObservation]
    ],
    gecko_grouped: dict[
        tuple[str, str], list[SourceObservation]
    ],
    common_start: float,
    common_end: float,
    max_pair_skew_seconds: float,
    sample_limit: int,
    allowed_gmgn_sources: frozenset[str],
) -> dict[str, Any]:
    metric_report: dict[str, Any] = {}
    disagreement_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for metric in MARKET_METRICS:
        differences: list[float] = []
        skews: list[float] = []
        for key in sorted(overlap):
            gmgn_market = [
                row for row in gmgn_market_grouped.get(key, ())
                if _within(row, common_start, common_end)
            ]
            gecko_market = [
                row for row in gecko_grouped.get(key, ())
                if _within(row, common_start, common_end)
            ]
            pair = _best_metric_pair(
                gmgn_market,
                gecko_market,
                metric,
                max_skew_seconds=max_pair_skew_seconds,
                allowed_gmgn_sources=allowed_gmgn_sources,
            )
            if pair is None:
                continue

            gmgn_row, gecko_row, skew = pair
            gmgn_value = getattr(gmgn_row, metric)
            gecko_value = getattr(gecko_row, metric)
            assert gmgn_value is not None and gecko_value is not None

            delta = _symmetric_pct_delta(gmgn_value, gecko_value)
            differences.append(delta)
            skews.append(skew)
            disagreement_rows[metric].append(
                {
                    "chain": key[0],
                    "token": _label(
                        key,
                        gmgn_label_grouped,
                        gecko_grouped,
                    ),
                    "gmgn": gmgn_value,
                    "gecko": gecko_value,
                    "symmetric_pct_delta": delta,
                    "pair_skew_seconds": skew,
                    "gmgn_source": gmgn_row.source_detail,
                    "gecko_view": gecko_row.source_detail,
                    "gecko_pool": (
                        abbreviate_address(gecko_row.pool_address)
                        if gecko_row.pool_address
                        else None
                    ),
                }
            )

        semantic_status = (
            "SEMANTICS_UNVERIFIED"
            if metric == "liquidity_usd"
            else "INSUFFICIENT"
            if not differences
            else "COMPARABLE_WITH_CAVEATS"
        )
        metric_report[metric] = {
            "comparison_status": semantic_status,
            "usable_for_source_conclusions": (
                semantic_status == "COMPARABLE_WITH_CAVEATS"
            ),
            "paired_tokens": len(differences),
            "coverage_of_overlap": (
                len(differences) / len(overlap) if overlap else 0.0
            ),
            "median_abs_symmetric_pct_delta": (
                median(differences) if differences else None
            ),
            "p95_abs_symmetric_pct_delta": _percentile(
                differences,
                0.95,
            ),
            "median_pair_skew_seconds": (
                median(skews) if skews else None
            ),
            "over_10pct": sum(value > 10.0 for value in differences),
            "over_25pct": sum(value > 25.0 for value in differences),
            "over_50pct": sum(value > 50.0 for value in differences),
            "largest_disagreements": sorted(
                disagreement_rows[metric],
                key=lambda item: (
                    -item["symmetric_pct_delta"],
                    item["chain"],
                    item["token"],
                ),
            )[:sample_limit],
        }

    return metric_report


def compare_sources(
    gmgn_db: str | Path,
    gecko_db: str | Path,
    *,
    max_pair_skew_seconds: float = DEFAULT_MAX_PAIR_SKEW_SECONDS,
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
) -> dict[str, Any]:
    """Compare two already-collected source databases without mutating either."""
    if max_pair_skew_seconds < 0:
        raise ValueError("max_pair_skew_seconds must be >= 0")
    if sample_limit < 0:
        raise ValueError("sample_limit must be >= 0")

    with closing(_readonly(gmgn_db)) as gmgn_connection, closing(
        _readonly(gecko_db)
    ) as gecko_connection:
        gmgn_rows = _gmgn_rows(gmgn_connection)
        gmgn_feature_paths = _gmgn_feature_path_counts(gmgn_connection)
        gecko_rows = _gecko_rows(gecko_connection)

    gmgn_discovery = tuple(
        row for row in gmgn_rows
        if row.source_detail == GMGN_DISCOVERY_SOURCE
    )
    gmgn_grouped = _group(gmgn_discovery)
    gmgn_market_grouped = _group(gmgn_rows)
    gecko_grouped = _group(gecko_rows)

    gmgn_span = _span(gmgn_discovery)
    gecko_span = _span(gecko_rows)
    all_gmgn_keys = set(gmgn_grouped)
    all_gecko_keys = set(gecko_grouped)

    if not gmgn_discovery or not gecko_rows:
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "INSUFFICIENT",
            "read_only": True,
            "reason": "both GMGN discovery and Gecko observations are required",
            "inventory": {
                "gmgn_tokens": len(all_gmgn_keys),
                "gecko_tokens": len(all_gecko_keys),
                "overlap_tokens": len(all_gmgn_keys & all_gecko_keys),
            },
            "source_spans": {
                "gmgn": {"first": gmgn_span[0], "last": gmgn_span[1]},
                "gecko": {"first": gecko_span[0], "last": gecko_span[1]},
            },
        }

    gmgn_start = _timestamp(gmgn_span[0]).timestamp()
    gmgn_end = _timestamp(gmgn_span[1]).timestamp()
    gecko_start = _timestamp(gecko_span[0]).timestamp()
    gecko_end = _timestamp(gecko_span[1]).timestamp()
    common_start = max(gmgn_start, gecko_start)
    common_end = min(gmgn_end, gecko_end)

    if common_start > common_end:
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "INSUFFICIENT",
            "read_only": True,
            "reason": "source observation windows do not overlap",
            "inventory": {
                "gmgn_tokens": len(all_gmgn_keys),
                "gecko_tokens": len(all_gecko_keys),
                "overlap_tokens": len(all_gmgn_keys & all_gecko_keys),
            },
            "source_spans": {
                "gmgn": {"first": gmgn_span[0], "last": gmgn_span[1]},
                "gecko": {"first": gecko_span[0], "last": gecko_span[1]},
            },
        }

    gmgn_window_keys = {
        row.key for row in gmgn_discovery if _within(row, common_start, common_end)
    }
    gecko_window_keys = {
        row.key for row in gecko_rows if _within(row, common_start, common_end)
    }
    overlap = gmgn_window_keys & gecko_window_keys
    gmgn_only = gmgn_window_keys - gecko_window_keys
    gecko_only = gecko_window_keys - gmgn_window_keys
    union = gmgn_window_keys | gecko_window_keys

    prospective_overlap: list[tuple[tuple[str, str], float]] = []
    for key in sorted(overlap):
        gmgn_first = _first(gmgn_grouped[key])
        gecko_first = _first(gecko_grouped[key])
        if gmgn_first is None or gecko_first is None:
            continue
        if not (
            common_start <= gmgn_first.epoch <= common_end
            and common_start <= gecko_first.epoch <= common_end
        ):
            continue
        prospective_overlap.append(
            (key, gecko_first.epoch - gmgn_first.epoch)
        )

    deltas = [delta for _, delta in prospective_overlap]
    gmgn_first_count = sum(delta > 1.0 for delta in deltas)
    gecko_first_count = sum(delta < -1.0 for delta in deltas)
    ties = len(deltas) - gmgn_first_count - gecko_first_count

    metric_report: dict[str, Any] = {}
    disagreement_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for metric in MARKET_METRICS:
        differences: list[float] = []
        skews: list[float] = []
        for key in sorted(overlap):
            gmgn_market = [
                row for row in gmgn_market_grouped.get(key, ())
                if _within(row, common_start, common_end)
            ]
            gecko_market = [
                row for row in gecko_grouped.get(key, ())
                if _within(row, common_start, common_end)
            ]
            pair = _best_metric_pair(
                gmgn_market,
                gecko_market,
                metric,
                max_skew_seconds=max_pair_skew_seconds,
            )
            if pair is None:
                continue
            gmgn_row, gecko_row, skew = pair
            gmgn_value = getattr(gmgn_row, metric)
            gecko_value = getattr(gecko_row, metric)
            assert gmgn_value is not None and gecko_value is not None
            delta = _symmetric_pct_delta(gmgn_value, gecko_value)
            differences.append(delta)
            skews.append(skew)
            disagreement_rows[metric].append(
                {
                    "chain": key[0],
                    "token": _label(key, gmgn_grouped, gecko_grouped),
                    "gmgn": gmgn_value,
                    "gecko": gecko_value,
                    "symmetric_pct_delta": delta,
                    "pair_skew_seconds": skew,
                    "gmgn_source": gmgn_row.source_detail,
                    "gecko_view": gecko_row.source_detail,
                    "gecko_pool": (
                        abbreviate_address(gecko_row.pool_address)
                        if gecko_row.pool_address
                        else None
                    ),
                }
            )

        semantic_status = (
            "SEMANTICS_UNVERIFIED"
            if metric == "liquidity_usd"
            else "INSUFFICIENT"
            if not differences
            else "COMPARABLE_WITH_CAVEATS"
        )
        metric_report[metric] = {
            "comparison_status": semantic_status,
            "usable_for_source_conclusions": (
                semantic_status == "COMPARABLE_WITH_CAVEATS"
            ),
            "paired_tokens": len(differences),
            "coverage_of_overlap": (
                len(differences) / len(overlap) if overlap else 0.0
            ),
            "median_abs_symmetric_pct_delta": (
                median(differences) if differences else None
            ),
            "p95_abs_symmetric_pct_delta": _percentile(differences, 0.95),
            "median_pair_skew_seconds": (
                median(skews) if skews else None
            ),
            "over_10pct": sum(value > 10.0 for value in differences),
            "over_25pct": sum(value > 25.0 for value in differences),
            "over_50pct": sum(value > 50.0 for value in differences),
            "largest_disagreements": sorted(
                disagreement_rows[metric],
                key=lambda item: (
                    -item["symmetric_pct_delta"],
                    item["chain"],
                    item["token"],
                ),
            )[:sample_limit],
        }

    trenches_metric_report = _filtered_market_agreement_report(
        overlap=overlap,
        gmgn_market_grouped=gmgn_market_grouped,
        gmgn_label_grouped=gmgn_grouped,
        gecko_grouped=gecko_grouped,
        common_start=common_start,
        common_end=common_end,
        max_pair_skew_seconds=max_pair_skew_seconds,
        sample_limit=sample_limit,
        allowed_gmgn_sources=frozenset({GMGN_DISCOVERY_SOURCE}),
    )
    trenches_metric_report_by_chain = {
        chain: _filtered_market_agreement_report(
            overlap={
                key for key in overlap
                if key[0] == chain
            },
            gmgn_market_grouped=gmgn_market_grouped,
            gmgn_label_grouped=gmgn_grouped,
            gecko_grouped=gecko_grouped,
            common_start=common_start,
            common_end=common_end,
            max_pair_skew_seconds=max_pair_skew_seconds,
            sample_limit=sample_limit,
            allowed_gmgn_sources=frozenset({GMGN_DISCOVERY_SOURCE}),
        )
        for chain in sorted({key[0] for key in overlap})
    }

    gecko_view_report: dict[str, Any] = {}
    for view in ("new_pools", "trending_pools", "top_pools"):
        keys = {
            row.key for row in gecko_rows
            if row.source_detail == view
            and _within(row, common_start, common_end)
        }
        view_overlap = keys & gmgn_window_keys
        gecko_view_report[view] = {
            "tokens": len(keys),
            "gmgn_overlap_tokens": len(view_overlap),
            "gmgn_overlap_ratio": len(view_overlap) / len(keys) if keys else 0.0,
        }

    prospective_samples = sorted(
        (
            {
                "chain": key[0],
                "token": _label(key, gmgn_grouped, gecko_grouped),
                "gecko_minus_gmgn_seconds": delta,
                "first": (
                    "GMGN" if delta > 1.0
                    else "GECKO" if delta < -1.0
                    else "TIE"
                ),
            }
            for key, delta in prospective_overlap
        ),
        key=lambda item: (
            abs(item["gecko_minus_gmgn_seconds"]),
            item["chain"],
            item["token"],
        ),
        reverse=True,
    )[:sample_limit]

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "OK",
        "read_only": True,
        "source_spans": {
            "gmgn": {"first": gmgn_span[0], "last": gmgn_span[1]},
            "gecko": {"first": gecko_span[0], "last": gecko_span[1]},
        },
        "common_window": {
            "start": datetime.fromtimestamp(
                common_start, tz=timezone.utc
            ).isoformat().replace("+00:00", "Z"),
            "end": datetime.fromtimestamp(
                common_end, tz=timezone.utc
            ).isoformat().replace("+00:00", "Z"),
            "duration_seconds": max(0.0, common_end - common_start),
        },
        "inventory": {
            "all_time": {
                "gmgn_tokens": len(all_gmgn_keys),
                "gecko_tokens": len(all_gecko_keys),
                "overlap_tokens": len(all_gmgn_keys & all_gecko_keys),
            },
            "common_window": {
                "gmgn_tokens": len(gmgn_window_keys),
                "gecko_tokens": len(gecko_window_keys),
                "overlap_tokens": len(overlap),
                "gmgn_only_tokens": len(gmgn_only),
                "gecko_only_tokens": len(gecko_only),
                "jaccard_overlap": len(overlap) / len(union) if union else 0.0,
                "gmgn_by_chain": _inventory_by_chain(gmgn_window_keys),
                "gecko_by_chain": _inventory_by_chain(gecko_window_keys),
                "gmgn_only_sample": _sample_keys(
                    gmgn_only, gmgn_grouped, gecko_grouped, sample_limit
                ),
                "gecko_only_sample": _sample_keys(
                    gecko_only, gmgn_grouped, gecko_grouped, sample_limit
                ),
            },
        },
        "gecko_views": gecko_view_report,
        "prospective_lead": {
            "eligible_overlap_tokens": len(deltas),
            "gmgn_first": gmgn_first_count,
            "gecko_first": gecko_first_count,
            "ties_within_1s": ties,
            "median_gecko_minus_gmgn_seconds": median(deltas) if deltas else None,
            "p25_gecko_minus_gmgn_seconds": _percentile(deltas, 0.25),
            "p75_gecko_minus_gmgn_seconds": _percentile(deltas, 0.75),
            "samples": prospective_samples,
            "interpretation": (
                "positive gecko_minus_gmgn_seconds means M3M3 observed the token "
                "through GMGN first; negative means Gecko first. This metric is "
                "collector-cadence dependent and is not a provider-internal timestamp."
            ),
        },
        "source_semantics": {
            "gmgn_feature_paths": gmgn_feature_paths,
            "liquidity_usd": {
                "status": "SEMANTICS_UNVERIFIED",
                "gmgn_contract": "liquidity_usd from GMGN liquidity field",
                "gecko_contract": "reserve_usd from Gecko pool",
                "rule": (
                    "Raw disagreement is retained for diagnosis, but liquidity "
                    "must not be used to rank or choose a source until units and "
                    "scope are verified against raw provider evidence."
                ),
            },
        },
        "market_agreement": {
            "max_pair_skew_seconds": max_pair_skew_seconds,
            "gecko_pool_policy": "deepest_observed_reserve_pool",
            "gmgn_source_priority": [
                "GMGN:token/info",
                "GMGN:market/trenches",
            ],
            "metrics": metric_report,
        },
        "trenches_vs_gecko_market_agreement": {
            "max_pair_skew_seconds": max_pair_skew_seconds,
            "gecko_pool_policy": "deepest_observed_reserve_pool",
            "gmgn_sources": [GMGN_DISCOVERY_SOURCE],
            "metrics": trenches_metric_report,
            "by_chain": {
                chain: {"metrics": metrics}
                for chain, metrics in trenches_metric_report_by_chain.items()
            },
            "interpretation": (
                "This section deliberately excludes GMGN token/info so "
                "Trenches market evidence can be checked against an "
                "independent provider."
            ),
        },
        "outcome_linkage": {
            "status": "NOT_IMPLEMENTED",
            "reason": (
                "V1 establishes fair source overlap, lead and disagreement. "
                "Prospective candidate-outcome linkage is the next comparison layer."
            ),
        },
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gmgn-db", type=Path, default=DEFAULT_GMGN_DB)
    parser.add_argument("--gecko-db", type=Path, default=DEFAULT_GECKO_DB)
    parser.add_argument(
        "--max-pair-skew-seconds",
        type=float,
        default=DEFAULT_MAX_PAIR_SKEW_SECONDS,
    )
    parser.add_argument("--sample-limit", type=int, default=DEFAULT_SAMPLE_LIMIT)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = compare_sources(
            args.gmgn_db,
            args.gecko_db,
            max_pair_skew_seconds=args.max_pair_skew_seconds,
            sample_limit=args.sample_limit,
        )
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "REJECTED",
                    "reason": str(exc),
                },
                sort_keys=True,
            )
        )
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] == "OK" else 2


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "DEFAULT_GECKO_DB",
    "DEFAULT_GMGN_DB",
    "SCHEMA_VERSION",
    "SourceObservation",
    "compare_sources",
]
