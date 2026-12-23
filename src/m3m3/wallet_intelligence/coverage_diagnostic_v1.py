"""Read-only diagnostics for prospective wallet outcome coverage.

Coverage Diagnostic V1 explains why matured canonical wallet trades are or are
not evaluable at each outcome horizon. It combines canonical trades, fused
market-price observations and targeted-market-watch provenance without mutating
any source database.

Associations between watch activity and missing outcome evidence are diagnostic
only. They do not prove causality.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterable, Sequence

from m3m3.core.config import DATA_DIR
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.normalization.fused_market_price_v1 import CHAIN_NAMES
from m3m3.wallet_intelligence.performance_profile_v1 import (
    DEFAULT_SHADOW_DB,
    DEFAULT_TRADES_DB,
    load_canonical_trades_readonly,
    load_fused_prices_readonly,
)
from m3m3.wallet_intelligence.trade_outcome_v1 import (
    DEFAULT_ANCHOR_MAX_AGE_SECONDS,
    DEFAULT_HORIZON_TOLERANCE_SECONDS,
    DEFAULT_HORIZONS_SECONDS,
    evaluate_trade_market_outcome,
)


SCHEMA_VERSION = "wallet-outcome-coverage-diagnostic/v1"
DEFAULT_WATCH_DB = (
    DATA_DIR / "prospective" / "cohort_gmgn_v1" / "market_watches.sqlite3"
)


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))


def _ratio_bps(numerator: int, denominator: int) -> int | None:
    if denominator <= 0:
        return None
    return numerator * 10_000 // denominator


def _abbreviate(value: str | None) -> str | None:
    if value is None:
        return None
    if len(value) <= 12:
        return value
    return f"{value[:4]}...{value[-4:]}"


def _readonly(path: str | Path) -> sqlite3.Connection:
    target = Path(path).expanduser().resolve()
    if not target.is_file():
        raise FileNotFoundError(target)
    connection = sqlite3.connect(f"{target.as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def _require_table(connection: sqlite3.Connection, table: str) -> None:
    exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone()
    if exists is None:
        raise ValueError(f"required table missing: {table}")


def load_watch_provenance_readonly(
    path: str | Path,
) -> tuple[dict[str, dict[str, Any]], dict[str, tuple[dict[str, Any], ...]]]:
    """Load canonical-trade triggers and attempts without initializing schema."""
    with closing(_readonly(path)) as connection:
        _require_table(connection, "targeted_market_watch_trigger")
        _require_table(connection, "targeted_market_watch_attempt")
        trigger_rows = connection.execute(
            """SELECT watch_id,trigger_type,trigger_id,registered_at_utc
               FROM targeted_market_watch_trigger
               ORDER BY registered_at_utc,watch_trigger_id"""
        ).fetchall()
        attempt_rows = connection.execute(
            """SELECT watch_id,due_at_utc,attempted_at_utc,status,reason_code,
                      resulting_shadow_observation_id
               FROM targeted_market_watch_attempt
               ORDER BY attempted_at_utc,attempt_id"""
        ).fetchall()

    history_by_watch: dict[str, list[dict[str, Any]]] = defaultdict(list)
    triggers: dict[str, dict[str, Any]] = {}
    for row in trigger_rows:
        watch_id = str(row["watch_id"])
        trigger_type = str(row["trigger_type"])
        trigger_id = str(row["trigger_id"])
        registered_at = str(row["registered_at_utc"])
        history_by_watch[watch_id].append(
            {
                "trigger_type": trigger_type,
                "trigger_id": trigger_id,
                "registered_at_utc": registered_at,
            }
        )
        if trigger_type == "CANONICAL_TRADE":
            triggers[trigger_id] = {
                "watch_id": watch_id,
                "registered_at_utc": registered_at,
            }

    for trigger in triggers.values():
        trigger["watch_trigger_history"] = tuple(
            history_by_watch.get(str(trigger["watch_id"]), ())
        )

    attempts: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in attempt_rows:
        attempts[str(row["watch_id"])].append(
            {
                "due_at_utc": str(row["due_at_utc"]),
                "attempted_at_utc": str(row["attempted_at_utc"]),
                "status": str(row["status"]),
                "reason_code": (
                    None if row["reason_code"] is None else str(row["reason_code"])
                ),
                "resulting_shadow_observation_id": (
                    None
                    if row["resulting_shadow_observation_id"] is None
                    else str(row["resulting_shadow_observation_id"])
                ),
            }
        )
    return triggers, {key: tuple(value) for key, value in attempts.items()}


def _table_exists(connection: sqlite3.Connection, table: str) -> bool:
    return connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone() is not None


def load_observation_trace_readonly(
    path: str | Path,
) -> dict[str, dict[str, Any]]:
    """Trace targeted shadow observations through price extraction and fusion."""
    with closing(_readonly(path)) as connection:
        _require_table(connection, "shadow_v1_observations")
        _require_table(connection, "shadow_v1_feature_values")
        rows = connection.execute(
            """SELECT o.observation_id,o.captured_at_utc,o.source_identifier,
                      o.quality_state,f.availability AS price_availability,
                      f.value_json AS price_value_json,
                      f.quality_status AS price_quality_status
               FROM shadow_v1_observations o
               LEFT JOIN shadow_v1_feature_values f
                 ON f.observation_id=o.observation_id
                AND f.canonical_name='price_usd'
               ORDER BY o.observation_id"""
        ).fetchall()

        contributor_counts: dict[str, int] = {}
        if _table_exists(connection, "fused_v1_contributors"):
            contributor_counts = {
                str(row["source_observation_id"]): int(row["count"])
                for row in connection.execute(
                    """SELECT source_observation_id,COUNT(*) AS count
                       FROM fused_v1_contributors
                       GROUP BY source_observation_id"""
                )
            }

        selected_price_counts: dict[str, int] = {}
        if _table_exists(connection, "fused_v1_feature_values"):
            selected_price_counts = {
                str(row["source_observation_id"]): int(row["count"])
                for row in connection.execute(
                    """SELECT source_observation_id,COUNT(*) AS count
                       FROM fused_v1_feature_values
                       WHERE canonical_name='price_usd'
                         AND source_observation_id IS NOT NULL
                         AND availability='VALUE'
                       GROUP BY source_observation_id"""
                )
            }

    traces: dict[str, dict[str, Any]] = {}
    for row in rows:
        observation_id = str(row["observation_id"])
        traces[observation_id] = {
            "captured_at_utc": str(row["captured_at_utc"]),
            "source_identifier": str(row["source_identifier"]),
            "quality_state": str(row["quality_state"]),
            "price_availability": (
                None
                if row["price_availability"] is None
                else str(row["price_availability"])
            ),
            "price_value_present": row["price_value_json"] is not None,
            "price_quality_status": (
                None
                if row["price_quality_status"] is None
                else str(row["price_quality_status"])
            ),
            "fused_contributor_count": contributor_counts.get(observation_id, 0),
            "fused_price_source_count": selected_price_counts.get(
                observation_id,
                0,
            ),
        }
    return traces


def load_discovery_observations_readonly(
    path: str | Path,
) -> dict[tuple[str, str], tuple[dict[str, Any], ...]]:
    """Load eligible GMGN discovery observations without mutating Shadow."""
    with closing(_readonly(path)) as connection:
        _require_table(connection, "shadow_v1_observations")
        rows = connection.execute(
            """SELECT observation_id,chain,address,captured_at_utc,quality_state
               FROM shadow_v1_observations
               WHERE source_identifier='GMGN:market/trenches'
                 AND quality_state IN ('ACCEPT','DEGRADED')
               ORDER BY captured_at_utc,observation_id"""
        ).fetchall()

    reverse_chain_names = {
        key.upper(): value for key, value in CHAIN_NAMES.items()
    }
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        raw_chain = str(row["chain"])
        canonical_chain = reverse_chain_names.get(
            raw_chain.upper(),
            raw_chain.lower(),
        )
        asset_identity = CanonicalAssetReferenceV1.token(
            str(row["address"])
        ).identity
        grouped[(canonical_chain, asset_identity)].append(
            {
                "observation_id": str(row["observation_id"]),
                "captured_at_utc": str(row["captured_at_utc"]),
                "quality_state": str(row["quality_state"]),
            }
        )
    return {
        key: tuple(value)
        for key, value in grouped.items()
    }


def _group_observations(
    observations: Iterable[CanonicalMarketPriceObservationV1],
    *,
    now: datetime,
) -> dict[tuple[str, str], tuple[CanonicalMarketPriceObservationV1, ...]]:
    groups: dict[
        tuple[str, str],
        list[CanonicalMarketPriceObservationV1],
    ] = defaultdict(list)
    for item in observations:
        if not isinstance(item, CanonicalMarketPriceObservationV1):
            raise ValueError("validated canonical market observations required")
        if _dt(item.observed_at_utc) > now:
            continue
        groups[(item.chain, item.asset.identity)].append(item)
    return {
        key: tuple(
            sorted(
                values,
                key=lambda item: (item.observed_at_utc, item.observation_id),
            )
        )
        for key, values in groups.items()
    }


def _primary_reason(reason_codes: Sequence[str]) -> str:
    reasons = set(reason_codes)
    for reason in (
        "NO_ANCHOR_PRICE",
        "NO_FORWARD_OBSERVATIONS",
        "HORIZON_PRICE_MISSING",
        "VALUATION_UNIT_MISMATCH",
        "PRICE_SOURCE_QUALITY_REJECTED",
        "DEGRADED_PRICE_SOURCE",
    ):
        if reason in reasons:
            return reason
    return "OTHER"


PRETRADE_TRIGGER_TYPES = frozenset({"DISCOVERY", "MANUAL", "CME", "SMART_MONEY"})


def _discovery_diagnostics(
    trade: CanonicalWalletTradeV1,
    discovery_by_asset: dict[tuple[str, str], tuple[dict[str, Any], ...]],
    *,
    trade_time: datetime,
    lookback_seconds: int,
) -> dict[str, Any]:
    start = trade_time - timedelta(seconds=lookback_seconds)
    rows = discovery_by_asset.get(
        (trade.chain, trade.target.asset.identity),
        (),
    )
    before = [
        row
        for row in rows
        if start <= _dt(str(row["captured_at_utc"])) <= trade_time
    ]
    latest = (
        None
        if not before
        else max(
            _dt(str(row["captured_at_utc"]))
            for row in before
        )
    )
    return {
        "lookback_seconds": lookback_seconds,
        "seen_in_lookback_before_trade": bool(before),
        "observation_count_in_lookback": len(before),
        "latest_discovery_delta_seconds": (
            None
            if latest is None
            else int((latest - trade_time).total_seconds())
        ),
    }


def _prewatch_diagnostics(
    trigger: dict[str, Any] | None,
    *,
    trade_time: datetime,
    prewatch_duration_seconds: int,
) -> dict[str, Any]:
    if trigger is None:
        return {
            "linkage_known": False,
            "trigger_count_before_trade": 0,
            "latest_registration_delta_seconds": None,
            "latest_registration_within_prewatch_duration": False,
            "prewatch_duration_seconds": prewatch_duration_seconds,
        }
    history = trigger.get("watch_trigger_history", ())
    before = [
        item
        for item in history
        if item.get("trigger_type") in PRETRADE_TRIGGER_TYPES
        and _dt(str(item["registered_at_utc"])) <= trade_time
    ]
    latest = (
        None
        if not before
        else max(_dt(str(item["registered_at_utc"])) for item in before)
    )
    latest_delta = (
        None
        if latest is None
        else int((latest - trade_time).total_seconds())
    )
    return {
        "linkage_known": True,
        "trigger_count_before_trade": len(before),
        "latest_registration_delta_seconds": latest_delta,
        "latest_registration_within_prewatch_duration": (
            latest_delta is not None
            and -prewatch_duration_seconds <= latest_delta <= 0
        ),
        "prewatch_duration_seconds": prewatch_duration_seconds,
    }


def _attempt_diagnostics(
    attempts: Sequence[dict[str, Any]],
    *,
    trade_time: datetime,
    endpoint: datetime,
    observation_trace_by_id: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    statuses = Counter(str(item["status"]) for item in attempts)
    successful_attempts = [
        item for item in attempts if item["status"] == "SUCCESS"
    ]
    attempt_times = [
        _dt(str(item["attempted_at_utc"]))
        for item in successful_attempts
    ]
    all_attempt_times = [
        _dt(str(item["attempted_at_utc"])) for item in attempts
    ]
    anchor_start = trade_time - timedelta(
        seconds=DEFAULT_ANCHOR_MAX_AGE_SECONDS
    )
    close_end = endpoint + timedelta(
        seconds=DEFAULT_HORIZON_TOLERANCE_SECONDS
    )
    attempts_in_anchor = [
        item
        for item in attempts
        if anchor_start
        <= _dt(str(item["attempted_at_utc"]))
        <= trade_time
    ]
    due_in_anchor = [
        item
        for item in attempts
        if item.get("due_at_utc") is not None
        and anchor_start <= _dt(str(item["due_at_utc"])) <= trade_time
    ]
    due_in_anchor_attempted_after_trade = [
        item
        for item in due_in_anchor
        if _dt(str(item["attempted_at_utc"])) > trade_time
    ]
    successful_before_trade = [
        _dt(str(item["attempted_at_utc"]))
        for item in successful_attempts
        if _dt(str(item["attempted_at_utc"])) <= trade_time
    ]
    attempts_before_trade = [
        _dt(str(item["attempted_at_utc"]))
        for item in attempts
        if _dt(str(item["attempted_at_utc"])) <= trade_time
    ]

    traced = []
    for item in successful_attempts:
        observation_id = item.get("resulting_shadow_observation_id")
        trace = (
            observation_trace_by_id.get(str(observation_id))
            if observation_id is not None
            else None
        )
        if trace is not None:
            traced.append(trace)

    capture_times = [_dt(str(item["captured_at_utc"])) for item in traced]
    anchor_traces = [
        item
        for item in traced
        if anchor_start <= _dt(str(item["captured_at_utc"])) <= trade_time
    ]
    price_anchor_traces = [
        item
        for item in anchor_traces
        if item["price_availability"] == "VALUE"
        and item["price_value_present"]
    ]

    return {
        "attempt_count": len(attempts),
        "status_counts": dict(sorted(statuses.items())),
        "success_count": len(successful_attempts),
        "attempt_count_in_pretrade_anchor_window": len(attempts_in_anchor),
        "attempt_status_counts_in_pretrade_anchor_window": dict(
            sorted(Counter(
                str(item["status"]) for item in attempts_in_anchor
            ).items())
        ),
        "due_count_in_pretrade_anchor_window": len(due_in_anchor),
        "due_in_anchor_attempted_after_trade": len(
            due_in_anchor_attempted_after_trade
        ),
        "due_status_counts_in_pretrade_anchor_window": dict(
            sorted(Counter(
                str(item["status"]) for item in due_in_anchor
            ).items())
        ),
        "success_in_pretrade_anchor_window": sum(
            anchor_start <= value <= trade_time for value in attempt_times
        ),
        "success_posttrade_through_close_tolerance": sum(
            trade_time < value <= close_end for value in attempt_times
        ),
        "first_success_delta_seconds": (
            None
            if not attempt_times
            else int((min(attempt_times) - trade_time).total_seconds())
        ),
        "last_success_delta_seconds": (
            None
            if not attempt_times
            else int((max(attempt_times) - trade_time).total_seconds())
        ),
        "last_attempt_before_trade_delta_seconds": (
            None
            if not attempts_before_trade
            else int(
                (max(attempts_before_trade) - trade_time).total_seconds()
            )
        ),
        "last_success_before_trade_delta_seconds": (
            None
            if not successful_before_trade
            else int(
                (max(successful_before_trade) - trade_time).total_seconds()
            )
        ),
        "max_due_lag_seconds": max(
            (
                int(
                    (
                        _dt(str(item["attempted_at_utc"]))
                        - _dt(str(item["due_at_utc"]))
                    ).total_seconds()
                )
                for item in attempts
                if item.get("due_at_utc") is not None
            ),
            default=None,
        ),
        "traced_shadow_observation_count": len(traced),
        "missing_shadow_observation_count": (
            len(successful_attempts) - len(traced)
        ),
        "captured_in_pretrade_anchor_window": len(anchor_traces),
        "captured_with_price_value_in_anchor_window": len(
            price_anchor_traces
        ),
        "captured_anchor_contributor_to_fusion_count": sum(
            item["fused_contributor_count"] > 0 for item in anchor_traces
        ),
        "captured_anchor_selected_as_fused_price_count": sum(
            item["fused_price_source_count"] > 0 for item in anchor_traces
        ),
        "first_capture_delta_seconds": (
            None
            if not capture_times
            else int((min(capture_times) - trade_time).total_seconds())
        ),
        "last_capture_delta_seconds": (
            None
            if not capture_times
            else int((max(capture_times) - trade_time).total_seconds())
        ),
    }


def _price_window_diagnostics(
    observations: Sequence[CanonicalMarketPriceObservationV1],
    *,
    trade_time: datetime,
    endpoint: datetime,
) -> dict[str, Any]:
    anchor_start = trade_time - timedelta(
        seconds=DEFAULT_ANCHOR_MAX_AGE_SECONDS
    )
    close_start = endpoint - timedelta(
        seconds=DEFAULT_HORIZON_TOLERANCE_SECONDS
    )
    close_end = endpoint + timedelta(
        seconds=DEFAULT_HORIZON_TOLERANCE_SECONDS
    )
    anchor = [
        item
        for item in observations
        if anchor_start <= _dt(item.observed_at_utc) <= trade_time
        and item.quality_status != "REJECT"
    ]
    forward = [
        item
        for item in observations
        if trade_time < _dt(item.observed_at_utc) <= endpoint
        and item.quality_status != "REJECT"
    ]
    close = [
        item
        for item in observations
        if close_start <= _dt(item.observed_at_utc) <= close_end
        and _dt(item.observed_at_utc) > trade_time
        and item.quality_status != "REJECT"
    ]
    rejected_anchor = [
        item
        for item in observations
        if anchor_start <= _dt(item.observed_at_utc) <= trade_time
        and item.quality_status == "REJECT"
    ]
    return {
        "asset_price_observation_count": len(observations),
        "valid_anchor_window_count": len(anchor),
        "rejected_anchor_window_count": len(rejected_anchor),
        "valid_forward_count": len(forward),
        "valid_close_tolerance_count": len(close),
        "first_observation_delta_seconds": (
            None
            if not observations
            else int(
                (
                    min(_dt(item.observed_at_utc) for item in observations)
                    - trade_time
                ).total_seconds()
            )
        ),
        "last_observation_delta_seconds": (
            None
            if not observations
            else int(
                (
                    max(_dt(item.observed_at_utc) for item in observations)
                    - trade_time
                ).total_seconds()
            )
        ),
    }


def _diagnostic_flags(
    *,
    coverage_status: str,
    reasons: Sequence[str],
    trigger: dict[str, Any] | None,
    prewatch_info: dict[str, Any],
    price_window: dict[str, Any],
    attempt_info: dict[str, Any],
) -> tuple[str, ...]:
    flags: set[str] = set()
    if trigger is None:
        flags.add("NO_CANONICAL_WATCH_TRIGGER")
    else:
        flags.add("CANONICAL_WATCH_TRIGGER_PRESENT")
    if prewatch_info["linkage_known"]:
        if prewatch_info["trigger_count_before_trade"] > 0:
            flags.add("PREWATCH_TRIGGER_BEFORE_TRADE")
        else:
            flags.add("NO_PREWATCH_TRIGGER_BEFORE_TRADE")
    else:
        flags.add("PREWATCH_LINKAGE_UNKNOWN")
    if attempt_info["success_count"] == 0:
        flags.add("NO_SUCCESSFUL_WATCH_ATTEMPT")
    else:
        flags.add("SUCCESSFUL_WATCH_ATTEMPT_PRESENT")
    if attempt_info["success_in_pretrade_anchor_window"] > 0:
        flags.add("SUCCESSFUL_WATCH_ATTEMPT_IN_ANCHOR_WINDOW")
    if attempt_info["captured_in_pretrade_anchor_window"] > 0:
        flags.add("SHADOW_CAPTURE_IN_ANCHOR_WINDOW")
    if attempt_info["captured_with_price_value_in_anchor_window"] > 0:
        flags.add("SHADOW_PRICE_VALUE_IN_ANCHOR_WINDOW")
    if attempt_info["captured_anchor_contributor_to_fusion_count"] > 0:
        flags.add("ANCHOR_SHADOW_CONTRIBUTED_TO_FUSION")
    if attempt_info["captured_anchor_selected_as_fused_price_count"] > 0:
        flags.add("ANCHOR_SHADOW_SELECTED_AS_FUSED_PRICE")
    if price_window["valid_anchor_window_count"] == 0:
        flags.add("NO_VALID_PRETRADE_ANCHOR_OBSERVATION")
    if price_window["valid_forward_count"] == 0:
        flags.add("NO_VALID_FORWARD_OBSERVATION")
    if price_window["valid_close_tolerance_count"] == 0:
        flags.add("NO_VALID_CLOSE_TOLERANCE_OBSERVATION")
    if "NO_ANCHOR_PRICE" in reasons:
        flags.add("OUTCOME_BLOCKED_AT_ANCHOR")
    if coverage_status != "INSUFFICIENT":
        flags.add("OUTCOME_EVALUABLE")
    return tuple(sorted(flags))


def build_coverage_diagnostic(
    trades: Sequence[CanonicalWalletTradeV1],
    observations: Sequence[CanonicalMarketPriceObservationV1],
    triggers: dict[str, dict[str, Any]],
    attempts_by_watch: dict[str, tuple[dict[str, Any], ...]],
    *,
    observation_trace_by_id: dict[str, dict[str, Any]] | None = None,
    discovery_by_asset: dict[
        tuple[str, str], tuple[dict[str, Any], ...]
    ] | None = None,
    discovery_lookback_seconds: int = 300,
    prewatch_duration_seconds: int = 300,
    horizons: Sequence[int] = DEFAULT_HORIZONS_SECONDS,
    now_utc: str | None = None,
    trade_since_utc: str | None = None,
    sample_limit: int = 10,
) -> dict[str, Any]:
    if type(sample_limit) is not int or sample_limit < 0:
        raise ValueError("sample_limit must be an exact nonnegative integer")
    if not horizons or len(set(horizons)) != len(horizons):
        raise ValueError("horizons must be nonempty and unique")
    if any(type(item) is not int or item <= 0 for item in horizons):
        raise ValueError("horizons must be positive exact integer seconds")
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in trades):
        raise ValueError("validated canonical wallet trades required")
    if type(discovery_lookback_seconds) is not int or discovery_lookback_seconds < 1:
        raise ValueError("discovery lookback must be a positive exact integer")
    if type(prewatch_duration_seconds) is not int or prewatch_duration_seconds < 1:
        raise ValueError("prewatch duration must be a positive exact integer")

    now_value = utc_timestamp(
        now_utc
        or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )
    now = _dt(now_value)
    trade_since = None if trade_since_utc is None else _dt(trade_since_utc)
    observation_trace_by_id = observation_trace_by_id or {}
    discovery_by_asset = discovery_by_asset or {}
    observation_groups = _group_observations(observations, now=now)

    horizon_rows: dict[int, list[dict[str, Any]]] = defaultdict(list)
    wallet_rows: dict[tuple[int, str, str], Counter[str]] = defaultdict(Counter)
    scoped_trades: list[CanonicalWalletTradeV1] = []

    for trade in sorted(
        trades,
        key=lambda item: (
            item.block_timestamp_utc,
            item.event_id,
        ),
    ):
        trade_time = _dt(trade.block_timestamp_utc)
        if trade_since is not None and trade_time < trade_since:
            continue
        scoped_trades.append(trade)
        asset_observations = observation_groups.get(
            (trade.chain, trade.target.asset.identity),
            (),
        )
        trigger = triggers.get(trade.event_id)
        watch_attempts = (
            attempts_by_watch.get(str(trigger["watch_id"]), ())
            if trigger is not None
            else ()
        )
        discovery_info = _discovery_diagnostics(
            trade,
            discovery_by_asset,
            trade_time=trade_time,
            lookback_seconds=discovery_lookback_seconds,
        )

        for horizon in sorted(horizons):
            endpoint = trade_time + timedelta(seconds=horizon)
            if now < endpoint:
                continue

            outcome = evaluate_trade_market_outcome(
                trade,
                asset_observations,
                horizon,
            )
            price_window = _price_window_diagnostics(
                asset_observations,
                trade_time=trade_time,
                endpoint=endpoint,
            )
            attempt_info = _attempt_diagnostics(
                watch_attempts,
                trade_time=trade_time,
                endpoint=endpoint,
                observation_trace_by_id=observation_trace_by_id,
            )
            prewatch_info = _prewatch_diagnostics(
                trigger,
                trade_time=trade_time,
                prewatch_duration_seconds=prewatch_duration_seconds,
            )
            registration_delay = (
                None
                if trigger is None
                else int(
                    (
                        _dt(str(trigger["registered_at_utc"]))
                        - trade_time
                    ).total_seconds()
                )
            )
            flags = _diagnostic_flags(
                coverage_status=outcome.coverage_status,
                reasons=outcome.reason_codes,
                trigger=trigger,
                prewatch_info=prewatch_info,
                price_window=price_window,
                attempt_info=attempt_info,
            )
            row = {
                "event_id": trade.event_id,
                "chain": trade.chain,
                "wallet_address": trade.wallet_address,
                "wallet_display": _abbreviate(trade.wallet_address),
                "trade_type": trade.trade_type,
                "target_asset": trade.target.asset.identity,
                "target_display": _abbreviate(trade.target.asset.identifier),
                "trade_timestamp_utc": trade.block_timestamp_utc,
                "horizon_seconds": horizon,
                "coverage_status": outcome.coverage_status,
                "reason_codes": list(outcome.reason_codes),
                "primary_reason": (
                    "EVALUABLE"
                    if outcome.coverage_status != "INSUFFICIENT"
                    else _primary_reason(outcome.reason_codes)
                ),
                "canonical_watch_trigger": trigger is not None,
                "watch_id": None if trigger is None else trigger["watch_id"],
                "watch_registration_delay_seconds": registration_delay,
                "prewatch": prewatch_info,
                "discovery": discovery_info,
                "watch_attempts": attempt_info,
                "price_window": price_window,
                "diagnostic_flags": list(flags),
            }
            horizon_rows[horizon].append(row)

            key = (horizon, trade.chain, trade.wallet_address)
            wallet_rows[key]["matured"] += 1
            if outcome.coverage_status == "INSUFFICIENT":
                wallet_rows[key]["insufficient"] += 1
            else:
                wallet_rows[key]["evaluable"] += 1
            if "NO_ANCHOR_PRICE" in outcome.reason_codes:
                wallet_rows[key]["no_anchor"] += 1
            if trigger is None:
                wallet_rows[key]["no_canonical_trigger"] += 1

    horizon_summary: dict[str, Any] = {}
    failure_samples: dict[str, list[dict[str, Any]]] = {}

    for horizon in sorted(horizons):
        rows = horizon_rows.get(horizon, [])
        insufficient = [
            row for row in rows if row["coverage_status"] == "INSUFFICIENT"
        ]
        reason_counts = Counter(
            reason
            for row in rows
            for reason in row["reason_codes"]
        )
        primary_counts = Counter(row["primary_reason"] for row in rows)
        flag_counts = Counter(
            flag
            for row in insufficient
            for flag in row["diagnostic_flags"]
        )
        with_trigger = sum(
            row["canonical_watch_trigger"] for row in insufficient
        )
        with_success = sum(
            row["watch_attempts"]["success_count"] > 0
            for row in insufficient
        )
        with_anchor_window = sum(
            row["price_window"]["valid_anchor_window_count"] > 0
            for row in insufficient
        )
        with_prewatch = sum(
            row["prewatch"]["linkage_known"]
            and row["prewatch"]["trigger_count_before_trade"] > 0
            for row in insufficient
        )
        without_prewatch = sum(
            row["prewatch"]["linkage_known"]
            and row["prewatch"]["trigger_count_before_trade"] == 0
            for row in insufficient
        )
        unknown_prewatch = sum(
            not row["prewatch"]["linkage_known"]
            for row in insufficient
        )
        with_anchor_attempt = sum(
            row["watch_attempts"]["success_in_pretrade_anchor_window"] > 0
            for row in insufficient
        )
        with_anchor_capture = sum(
            row["watch_attempts"]["captured_in_pretrade_anchor_window"] > 0
            for row in insufficient
        )
        with_anchor_price_value = sum(
            row["watch_attempts"][
                "captured_with_price_value_in_anchor_window"
            ] > 0
            for row in insufficient
        )
        with_anchor_fusion_contributor = sum(
            row["watch_attempts"][
                "captured_anchor_contributor_to_fusion_count"
            ] > 0
            for row in insufficient
        )
        with_anchor_fused_price = sum(
            row["watch_attempts"][
                "captured_anchor_selected_as_fused_price_count"
            ] > 0
            for row in insufficient
        )
        prewatch_rows = [
            row
            for row in rows
            if row["prewatch"]["linkage_known"]
            and row["prewatch"]["trigger_count_before_trade"] > 0
        ]
        prewatch_insufficient = [
            row
            for row in prewatch_rows
            if row["coverage_status"] == "INSUFFICIENT"
        ]
        scoped_count = len(scoped_trades)
        horizon_summary[str(horizon)] = {
            "trade_count": scoped_count,
            "matured_count": len(rows),
            "pending_count": scoped_count - len(rows),
            "evaluable_count": len(rows) - len(insufficient),
            "insufficient_count": len(insufficient),
            "evaluable_bps": _ratio_bps(
                len(rows) - len(insufficient),
                len(rows),
            ),
            "reason_counts": dict(sorted(reason_counts.items())),
            "primary_reason_counts": dict(sorted(primary_counts.items())),
            "insufficient_watch_linkage": {
                "with_canonical_watch_trigger": with_trigger,
                "without_canonical_watch_trigger": len(insufficient) - with_trigger,
                "with_any_successful_watch_attempt": with_success,
                "without_successful_watch_attempt": len(insufficient) - with_success,
                "with_prewatch_trigger_before_trade": with_prewatch,
                "without_prewatch_trigger_before_trade": without_prewatch,
                "unknown_prewatch_linkage": unknown_prewatch,
                "with_successful_watch_attempt_in_anchor_window": (
                    with_anchor_attempt
                ),
                "with_shadow_capture_in_anchor_window": with_anchor_capture,
                "with_shadow_price_value_in_anchor_window": (
                    with_anchor_price_value
                ),
                "with_anchor_shadow_contributor_to_fusion": (
                    with_anchor_fusion_contributor
                ),
                "with_anchor_shadow_selected_as_fused_price": (
                    with_anchor_fused_price
                ),
                "with_valid_pretrade_anchor_observation": with_anchor_window,
                "without_valid_pretrade_anchor_observation": (
                    len(insufficient) - with_anchor_window
                ),
            },
            "prewatch_failure_diagnostics": {
                "prewatch_matured_count": len(prewatch_rows),
                "prewatch_insufficient_count": len(prewatch_insufficient),
                "latest_registration_inside_anchor_window": sum(
                    row["prewatch"]["latest_registration_delta_seconds"]
                    is not None
                    and -DEFAULT_ANCHOR_MAX_AGE_SECONDS
                    <= row["prewatch"]["latest_registration_delta_seconds"]
                    <= 0
                    for row in prewatch_insufficient
                ),
                "latest_registration_older_than_anchor_window": sum(
                    row["prewatch"]["latest_registration_delta_seconds"]
                    is not None
                    and row["prewatch"]["latest_registration_delta_seconds"]
                    < -DEFAULT_ANCHOR_MAX_AGE_SECONDS
                    for row in prewatch_insufficient
                ),
                "latest_registration_within_prewatch_duration": sum(
                    row["prewatch"][
                        "latest_registration_within_prewatch_duration"
                    ]
                    for row in prewatch_insufficient
                ),
                "latest_registration_older_than_prewatch_duration": sum(
                    row["prewatch"]["trigger_count_before_trade"] > 0
                    and not row["prewatch"][
                        "latest_registration_within_prewatch_duration"
                    ]
                    for row in prewatch_insufficient
                ),
                "with_any_successful_watch_attempt": sum(
                    row["watch_attempts"]["success_count"] > 0
                    for row in prewatch_insufficient
                ),
                "with_any_attempt_in_anchor_window": sum(
                    row["watch_attempts"][
                        "attempt_count_in_pretrade_anchor_window"
                    ] > 0
                    for row in prewatch_insufficient
                ),
                "with_due_tick_in_anchor_window": sum(
                    row["watch_attempts"][
                        "due_count_in_pretrade_anchor_window"
                    ] > 0
                    for row in prewatch_insufficient
                ),
                "with_due_tick_attempted_after_trade": sum(
                    row["watch_attempts"][
                        "due_in_anchor_attempted_after_trade"
                    ] > 0
                    for row in prewatch_insufficient
                ),
                "with_successful_watch_attempt_in_anchor_window": sum(
                    row["watch_attempts"][
                        "success_in_pretrade_anchor_window"
                    ] > 0
                    for row in prewatch_insufficient
                ),
                "with_shadow_capture_in_anchor_window": sum(
                    row["watch_attempts"][
                        "captured_in_pretrade_anchor_window"
                    ] > 0
                    for row in prewatch_insufficient
                ),
                "with_valid_pretrade_anchor_observation": sum(
                    row["price_window"]["valid_anchor_window_count"] > 0
                    for row in prewatch_insufficient
                ),
                "registration_delta_seconds": [
                    row["prewatch"]["latest_registration_delta_seconds"]
                    for row in prewatch_insufficient
                    if row["prewatch"][
                        "latest_registration_delta_seconds"
                    ] is not None
                ],
                "last_attempt_before_trade_delta_seconds": [
                    row["watch_attempts"][
                        "last_attempt_before_trade_delta_seconds"
                    ]
                    for row in prewatch_insufficient
                    if row["watch_attempts"][
                        "last_attempt_before_trade_delta_seconds"
                    ] is not None
                ],
                "last_success_before_trade_delta_seconds": [
                    row["watch_attempts"][
                        "last_success_before_trade_delta_seconds"
                    ]
                    for row in prewatch_insufficient
                    if row["watch_attempts"][
                        "last_success_before_trade_delta_seconds"
                    ] is not None
                ],
                "max_due_lag_seconds": [
                    row["watch_attempts"]["max_due_lag_seconds"]
                    for row in prewatch_insufficient
                    if row["watch_attempts"]["max_due_lag_seconds"]
                    is not None
                ],
            },
            "discovery_reach": {
                "prewatched_matured_count": sum(
                    row["prewatch"]["linkage_known"]
                    and row["prewatch"]["trigger_count_before_trade"] > 0
                    for row in rows
                ),
                "prewatched_and_discovered_matured_count": sum(
                    row["discovery"]["seen_in_lookback_before_trade"]
                    and row["prewatch"]["linkage_known"]
                    and row["prewatch"]["trigger_count_before_trade"] > 0
                    for row in rows
                ),
                "discovered_in_lookback_matured_count": sum(
                    row["discovery"]["seen_in_lookback_before_trade"]
                    for row in rows
                ),
                "discovered_but_not_prewatched_count": sum(
                    row["discovery"]["seen_in_lookback_before_trade"]
                    and row["prewatch"]["linkage_known"]
                    and row["prewatch"]["trigger_count_before_trade"] == 0
                    for row in rows
                ),
                "not_discovered_in_lookback_count": sum(
                    not row["discovery"]["seen_in_lookback_before_trade"]
                    for row in rows
                ),
            },
            "without_prewatch_discovery_split": {
                "discovery_available": {
                    "matured_count": sum(
                        row["discovery"]["seen_in_lookback_before_trade"]
                        and row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] == 0
                        for row in rows
                    ),
                    "evaluable_count": sum(
                        row["discovery"]["seen_in_lookback_before_trade"]
                        and row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] == 0
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
                "no_discovery_available": {
                    "matured_count": sum(
                        not row["discovery"]["seen_in_lookback_before_trade"]
                        and row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] == 0
                        for row in rows
                    ),
                    "evaluable_count": sum(
                        not row["discovery"]["seen_in_lookback_before_trade"]
                        and row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] == 0
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
            },
            "coverage_by_recent_prewatch_registration": {
                "within_configured_duration": {
                    "matured_count": sum(
                        row["prewatch"][
                            "latest_registration_within_prewatch_duration"
                        ]
                        for row in rows
                    ),
                    "evaluable_count": sum(
                        row["prewatch"][
                            "latest_registration_within_prewatch_duration"
                        ]
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
                "historical_only": {
                    "matured_count": sum(
                        row["prewatch"]["trigger_count_before_trade"] > 0
                        and not row["prewatch"][
                            "latest_registration_within_prewatch_duration"
                        ]
                        for row in rows
                    ),
                    "evaluable_count": sum(
                        row["prewatch"]["trigger_count_before_trade"] > 0
                        and not row["prewatch"][
                            "latest_registration_within_prewatch_duration"
                        ]
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
            },
            "coverage_by_prewatch": {
                "with_prewatch_before_trade": {
                    "matured_count": sum(
                        row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] > 0
                        for row in rows
                    ),
                    "evaluable_count": sum(
                        row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] > 0
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
                "without_prewatch_before_trade": {
                    "matured_count": sum(
                        row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] == 0
                        for row in rows
                    ),
                    "evaluable_count": sum(
                        row["prewatch"]["linkage_known"]
                        and row["prewatch"]["trigger_count_before_trade"] == 0
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
                "unknown_prewatch_linkage": {
                    "matured_count": sum(
                        not row["prewatch"]["linkage_known"] for row in rows
                    ),
                    "evaluable_count": sum(
                        not row["prewatch"]["linkage_known"]
                        and row["coverage_status"] != "INSUFFICIENT"
                        for row in rows
                    ),
                },
            },
            "insufficient_flag_counts": dict(sorted(flag_counts.items())),
        }
        for group in horizon_summary[str(horizon)]["coverage_by_prewatch"].values():
            group["evaluable_bps"] = _ratio_bps(
                group["evaluable_count"],
                group["matured_count"],
            )
        for group in horizon_summary[str(horizon)][
            "coverage_by_recent_prewatch_registration"
        ].values():
            group["evaluable_bps"] = _ratio_bps(
                group["evaluable_count"],
                group["matured_count"],
            )
        discovery = horizon_summary[str(horizon)]["discovery_reach"]
        discovery["prewatch_reach_of_discovered_bps"] = _ratio_bps(
            discovery["prewatched_and_discovered_matured_count"],
            discovery["discovered_in_lookback_matured_count"],
        )
        for group in horizon_summary[str(horizon)][
            "without_prewatch_discovery_split"
        ].values():
            group["evaluable_bps"] = _ratio_bps(
                group["evaluable_count"],
                group["matured_count"],
            )
        failure_samples[str(horizon)] = insufficient[:sample_limit]

    wallets = []
    for (horizon, chain, wallet), counts in sorted(wallet_rows.items()):
        wallets.append(
            {
                "horizon_seconds": horizon,
                "chain": chain,
                "wallet_address": wallet,
                "wallet_display": _abbreviate(wallet),
                "matured_count": counts["matured"],
                "evaluable_count": counts["evaluable"],
                "insufficient_count": counts["insufficient"],
                "evaluable_bps": _ratio_bps(
                    counts["evaluable"],
                    counts["matured"],
                ),
                "no_anchor_count": counts["no_anchor"],
                "no_canonical_trigger_count": counts["no_canonical_trigger"],
            }
        )

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "OK",
        "read_only": True,
        "generated_at_utc": now_value,
        "horizons_seconds": list(sorted(horizons)),
        "scope": {
            "trade_since_utc": (
                None
                if trade_since is None
                else trade_since.isoformat(timespec="microseconds").replace(
                    "+00:00", "Z"
                )
            ),
            "scoped_trade_count": len(scoped_trades),
            "first_trade_at_utc": (
                None
                if not scoped_trades
                else scoped_trades[0].block_timestamp_utc
            ),
            "last_trade_at_utc": (
                None
                if not scoped_trades
                else scoped_trades[-1].block_timestamp_utc
            ),
        },
        "summary_by_horizon": horizon_summary,
        "wallet_breakdown": wallets,
        "failure_samples": failure_samples,
        "interpretation": {
            "watch_linkage": (
                "Watch linkage is diagnostic association, not proof that the "
                "watch scheduler caused a missing market outcome."
            ),
            "anchor": (
                f"A valid anchor must be at or before the trade and no more than "
                f"{DEFAULT_ANCHOR_MAX_AGE_SECONDS}s old."
            ),
            "close": (
                f"The horizon close permits ±{DEFAULT_HORIZON_TOLERANCE_SECONDS}s "
                "around the endpoint, while excursions use only observations "
                "after the trade and no later than the endpoint."
            ),
            "future_data": (
                "Observations after generated_at_utc are excluded."
            ),
            "discovery_reach": (
                "Discovery reach reports whether an eligible GMGN trenches "
                "observation existed in the configured pre-trade lookback. "
                "Seen-but-not-prewatched is diagnostic association, not proof "
                "that the selector would have selected that asset at the exact "
                "runtime cycle before the trade."
            ),
            "prewatch_history": (
                "A historical prewatch trigger is not equivalent to a live "
                "prewatch at trade time. The recent-registration split uses "
                "the configured prewatch duration as a bounded approximation; "
                "attempt due/actual timing is reported separately."
            ),
        },
    }


def evaluate_databases(
    trades_db: str | Path = DEFAULT_TRADES_DB,
    shadow_db: str | Path = DEFAULT_SHADOW_DB,
    watch_db: str | Path = DEFAULT_WATCH_DB,
    *,
    horizons: Sequence[int] = DEFAULT_HORIZONS_SECONDS,
    now_utc: str | None = None,
    trade_since_utc: str | None = None,
    sample_limit: int = 10,
) -> dict[str, Any]:
    trades = load_canonical_trades_readonly(trades_db)
    observations = load_fused_prices_readonly(shadow_db)
    traces = load_observation_trace_readonly(shadow_db)
    discovery = load_discovery_observations_readonly(shadow_db)
    triggers, attempts = load_watch_provenance_readonly(watch_db)
    return build_coverage_diagnostic(
        trades,
        observations,
        triggers,
        attempts,
        observation_trace_by_id=traces,
        discovery_by_asset=discovery,
        horizons=horizons,
        now_utc=now_utc,
        trade_since_utc=trade_since_utc,
        sample_limit=sample_limit,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades-db", type=Path, default=DEFAULT_TRADES_DB)
    parser.add_argument("--shadow-db", type=Path, default=DEFAULT_SHADOW_DB)
    parser.add_argument("--watch-db", type=Path, default=DEFAULT_WATCH_DB)
    parser.add_argument("--horizon", action="append", type=int)
    parser.add_argument("--now-utc")
    parser.add_argument("--trade-since-utc")
    parser.add_argument("--sample-limit", type=int, default=10)
    parser.add_argument("--summary-only", action="store_true")
    parser.add_argument("--compact", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    horizons = (
        tuple(args.horizon)
        if args.horizon
        else DEFAULT_HORIZONS_SECONDS
    )
    try:
        report = evaluate_databases(
            args.trades_db,
            args.shadow_db,
            args.watch_db,
            horizons=horizons,
            now_utc=args.now_utc,
            trade_since_utc=args.trade_since_utc,
            sample_limit=args.sample_limit,
        )
    except (
        FileNotFoundError,
        ValueError,
        sqlite3.Error,
        json.JSONDecodeError,
    ) as exc:
        print(
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "REJECTED",
                    "read_only": True,
                    "reason": str(exc),
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 2

    if args.summary_only:
        report = {
            key: value
            for key, value in report.items()
            if key not in {"wallet_breakdown", "failure_samples"}
        }

    print(
        json.dumps(
            report,
            indent=None if args.compact else 2,
            sort_keys=True,
            separators=(",", ":") if args.compact else None,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "DEFAULT_WATCH_DB",
    "SCHEMA_VERSION",
    "build_coverage_diagnostic",
    "evaluate_databases",
    "load_discovery_observations_readonly",
    "load_observation_trace_readonly",
    "load_watch_provenance_readonly",
]
