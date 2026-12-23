"""Read-only multi-source audit for the normalized-observation V1 shadow DB."""
from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path
import sqlite3
from typing import Any, Mapping

from m3m3.data_contract.features import CORE_FEATURE_NAMES


TRENCHES_SOURCE = "GMGN:market/trenches"
TOKEN_INFO_SOURCE = "GMGN:token/info"
COMPARED_FEATURES = ("liquidity_usd", "price_usd", "market_cap_usd")
AUDITED_FEATURES = (*CORE_FEATURE_NAMES, "price_usd", "market_cap_usd")


def open_read_only(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(f"Shadow database not found: {path}")
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def _timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _numeric_status(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return "UNKNOWN" if value is None else "INVALID"
    if isinstance(value, str) and not value.strip():
        return "UNKNOWN"
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "INVALID"
    if numeric != numeric or numeric in {float("inf"), float("-inf")}:
        return "INVALID"
    return "ZERO" if numeric == 0 else "POSITIVE" if numeric > 0 else "INVALID"


def _trench_zero(payload: Mapping[str, Any], feature: str) -> bool:
    field = {
        "liquidity_usd": "liquidity",
        "price_usd": "price",
        "market_cap_usd": "market_cap",
    }[feature]
    return _numeric_status(payload.get(field)) == "ZERO"


def _token_info_status(payload: Mapping[str, Any], feature: str) -> str:
    if feature == "liquidity_usd":
        return _numeric_status(payload.get("liquidity"))
    if feature == "price_usd":
        price = payload.get("price")
        return _numeric_status(price.get("price") if isinstance(price, Mapping) else price)
    market_cap = payload.get("market_cap") if "market_cap" in payload else payload.get("mc")
    return _numeric_status(market_cap)


def _nearest(timeline: list[tuple[datetime, Any]], target: datetime) -> tuple[datetime, Any] | None:
    if not timeline:
        return None
    positions = [item[0] for item in timeline]
    index = bisect_left(positions, target)
    candidates = timeline[max(0, index - 1):index + 1]
    return min(candidates, key=lambda item: abs((item[0] - target).total_seconds()))


def _feature_coverage(connection: sqlite3.Connection) -> dict[str, dict[str, dict[str, float | int]]]:
    totals: Counter[str] = Counter()
    states: dict[str, dict[str, Counter[str]]] = defaultdict(lambda: defaultdict(Counter))
    for row in connection.execute("SELECT source_identifier, COUNT(*) AS count FROM shadow_v1_observations GROUP BY source_identifier"):
        totals[str(row["source_identifier"])] = int(row["count"])
    for row in connection.execute(
        """
        SELECT o.source_identifier, f.canonical_name, f.availability, COUNT(*) AS count
        FROM shadow_v1_observations o
        JOIN shadow_v1_feature_values f ON f.observation_id=o.observation_id
        WHERE f.canonical_name IN ({})
        GROUP BY o.source_identifier, f.canonical_name, f.availability
        """.format(",".join("?" for _ in AUDITED_FEATURES)),
        AUDITED_FEATURES,
    ):
        states[str(row["source_identifier"])][str(row["canonical_name"])][str(row["availability"])] = int(row["count"])
    result: dict[str, dict[str, dict[str, float | int]]] = {}
    for source, source_states in states.items():
        result[source] = {}
        for feature in AUDITED_FEATURES:
            counts = source_states[feature]
            total = totals[source]
            result[source][feature] = {
                "value_count": counts["VALUE"],
                "coverage_ratio": counts["VALUE"] / total if total else 0.0,
                "unknown_count": counts["UNKNOWN"],
                "invalid_count": counts["INVALID"],
                "not_applicable_count": counts["NOT_APPLICABLE"],
            }
    return result


def _temporal_pairs(connection: sqlite3.Connection) -> dict[str, float | int | None]:
    timelines: dict[tuple[str, str], dict[str, list[datetime]]] = defaultdict(lambda: {"trenches": [], "token_info": []})
    for row in connection.execute(
        """
        SELECT chain, address, captured_at_utc, source_identifier
        FROM shadow_v1_observations
        WHERE source_identifier IN (?, ?)
        """,
        (TRENCHES_SOURCE, TOKEN_INFO_SOURCE),
    ):
        key = (str(row["chain"]), str(row["address"]))
        kind = "trenches" if row["source_identifier"] == TRENCHES_SOURCE else "token_info"
        timelines[key][kind].append(_timestamp(str(row["captured_at_utc"])))
    deltas: list[float] = []
    paired_tokens = 0
    paired_token_info_observations = 0
    for endpoints in timelines.values():
        trenches = sorted(endpoints["trenches"])
        token_info = sorted(endpoints["token_info"])
        if not trenches or not token_info:
            continue
        paired_tokens += 1
        for observed_at in token_info:
            nearest = _nearest([(value, value) for value in trenches], observed_at)
            if nearest is not None:
                paired_token_info_observations += 1
                deltas.append(abs((nearest[0] - observed_at).total_seconds()))
    return {
        "paired_tokens": paired_tokens,
        "paired_token_info_observations": paired_token_info_observations,
        "delta_seconds_min": min(deltas) if deltas else None,
        "delta_seconds_max": max(deltas) if deltas else None,
        "delta_seconds_mean": sum(deltas) / len(deltas) if deltas else None,
    }


def _zero_comparisons(connection: sqlite3.Connection) -> dict[str, dict[str, float | int | None]]:
    info_by_feature: dict[tuple[str, str, str], list[tuple[datetime, str]]] = defaultdict(list)
    for row in connection.execute(
        """
        SELECT o.chain, o.address, o.captured_at_utc, r.canonical_raw_json
        FROM shadow_v1_observations o
        JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
        WHERE o.source_identifier=?
        """,
        (TOKEN_INFO_SOURCE,),
    ):
        try:
            payload = json.loads(row["canonical_raw_json"])
        except (TypeError, ValueError):
            continue
        if not isinstance(payload, Mapping):
            continue
        observed_at = _timestamp(str(row["captured_at_utc"]))
        for feature in COMPARED_FEATURES:
            info_by_feature[(str(row["chain"]), str(row["address"]), feature)].append(
                (observed_at, _token_info_status(payload, feature))
            )
    for timeline in info_by_feature.values():
        timeline.sort(key=lambda item: item[0])

    results: dict[str, dict[str, float | int | None]] = {}
    zero_rows = connection.execute(
        """
        SELECT o.chain, o.address, o.captured_at_utc, r.canonical_raw_json
        FROM shadow_v1_observations o
        JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
        WHERE o.source_identifier=?
        """,
        (TRENCHES_SOURCE,),
    )
    candidates: dict[str, list[tuple[str, str, datetime]]] = defaultdict(list)
    for row in zero_rows:
        try:
            payload = json.loads(row["canonical_raw_json"])
        except (TypeError, ValueError):
            continue
        if not isinstance(payload, Mapping):
            continue
        for feature in COMPARED_FEATURES:
            if _trench_zero(payload, feature):
                candidates[feature].append((str(row["chain"]), str(row["address"]), _timestamp(str(row["captured_at_utc"]))))

    for feature in COMPARED_FEATURES:
        outcome = Counter()
        deltas: list[float] = []
        for chain, address, captured_at in candidates[feature]:
            nearest = _nearest(info_by_feature.get((chain, address, feature), []), captured_at)
            if nearest is None:
                outcome["unpaired"] += 1
                continue
            deltas.append(abs((nearest[0] - captured_at).total_seconds()))
            outcome[nearest[1].lower()] += 1
        results[feature] = {
            "trenches_zero": len(candidates[feature]),
            "paired": len(deltas),
            "token_info_positive": outcome["positive"],
            "token_info_zero": outcome["zero"],
            "token_info_unknown": outcome["unknown"],
            "token_info_invalid": outcome["invalid"],
            "unpaired": outcome["unpaired"],
            "delta_seconds_min": min(deltas) if deltas else None,
            "delta_seconds_max": max(deltas) if deltas else None,
            "delta_seconds_mean": sum(deltas) / len(deltas) if deltas else None,
        }
    return results


def summarize_sources(connection: sqlite3.Connection) -> dict[str, Any]:
    """Build a read-only multi-endpoint report; it never creates or updates tables."""
    source_counts = [
        {"source_identifier": str(row["source_identifier"]), "observations": int(row["count"])}
        for row in connection.execute(
            "SELECT source_identifier, COUNT(*) AS count FROM shadow_v1_observations GROUP BY source_identifier ORDER BY source_identifier"
        )
    ]
    quality = [
        {
            "source_identifier": str(row["source_identifier"]), "chain": str(row["chain"]),
            "quality_state": str(row["quality_state"]), "observations": int(row["count"]),
        }
        for row in connection.execute(
            """
            SELECT source_identifier, chain, quality_state, COUNT(*) AS count
            FROM shadow_v1_observations
            GROUP BY source_identifier, chain, quality_state
            ORDER BY source_identifier, chain, quality_state
            """
        )
    ]
    return {
        "observations_by_source_identifier": source_counts,
        "feature_coverage_by_source": _feature_coverage(connection),
        "quality_by_source_and_chain": quality,
        "paired_observations": _temporal_pairs(connection),
        "zero_comparisons": _zero_comparisons(connection),
        "volume_1h_coverage_by_source": {
            source: features.get("volume_1h_usd", {})
            for source, features in _feature_coverage(connection).items()
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only M3M3 shadow V1 multi-source audit")
    parser.add_argument("--db", required=True, help="SQLite file containing shadow_v1_* tables")
    parser.add_argument("--json", action="store_true", help="Emit the complete report as JSON")
    args = parser.parse_args(argv)
    try:
        connection = open_read_only(Path(args.db))
    except (OSError, sqlite3.Error) as exc:
        print(f"ERROR: {exc}")
        return 2
    try:
        report = summarize_sources(connection)
    except (ValueError, sqlite3.Error) as exc:
        print(f"ERROR: {exc}")
        return 2
    finally:
        connection.close()
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    print("M3M3 SHADOW V1 - MULTI-SOURCE AUDIT")
    print("Sources:", ", ".join(f"{item['source_identifier']}={item['observations']}" for item in report["observations_by_source_identifier"]))
    pairs = report["paired_observations"]
    print("Paired tokens:", pairs["paired_tokens"], "| token/info observations:", pairs["paired_token_info_observations"], "| delta seconds:", {key: pairs[key] for key in ("delta_seconds_min", "delta_seconds_mean", "delta_seconds_max")})
    for feature, values in report["zero_comparisons"].items():
        print(feature, values)
    for source, values in report["volume_1h_coverage_by_source"].items():
        print(source, "volume_1h_usd", values)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
