"""Read-only live/recent diagnostics for Targeted Market Watch scheduler pressure."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any, Sequence

from m3m3.core.config import DATA_DIR
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.market_watch.pressure_v1 import evaluate_pretrade_pressure
from m3m3.market_watch.targeted_v1 import (
    PRETRADE_TRIGGER_TYPES,
    market_watch_queue_metrics,
    select_due_market_watches,
)


SCHEMA_VERSION = "market-watch-queue-diagnostic/v1"
DEFAULT_WATCH_DB = (
    DATA_DIR / "prospective" / "cohort_gmgn_v1" / "market_watches.sqlite3"
)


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


def _lane(trigger_type: str) -> str:
    return "pretrade" if trigger_type in PRETRADE_TRIGGER_TYPES else "canonical"


def _abbreviate(value: str | None) -> str | None:
    if value is None or len(value) <= 12:
        return value
    return f"{value[:4]}...{value[-4:]}"


def _percentile(values: list[int], numerator: int, denominator: int) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, (len(ordered) * numerator + denominator - 1) // denominator)
    return ordered[min(rank - 1, len(ordered) - 1)]


def _lag_summary(values: list[int]) -> dict[str, Any]:
    return {
        "count": len(values),
        "p50_seconds": _percentile(values, 50, 100),
        "p95_seconds": _percentile(values, 95, 100),
        "max_seconds": max(values) if values else None,
        "gt_60_seconds": sum(value > 60 for value in values),
        "gt_120_seconds": sum(value > 120 for value in values),
    }


def _trigger_lane_at(
    history: Sequence[dict[str, str]],
    timestamp: datetime,
) -> str:
    eligible = [
        item
        for item in history
        if _dt(item["registered_at_utc"]) <= timestamp
    ]
    if not eligible:
        return "unknown"
    return _lane(eligible[-1]["trigger_type"])


def evaluate_queue_database(
    watch_db: str | Path = DEFAULT_WATCH_DB,
    *,
    now_utc: str | None = None,
    attempt_since_utc: str | None = None,
    max_attempts_per_cycle: int = 10,
    recent_window_seconds: int = 1800,
    sample_limit: int = 10,
) -> dict[str, Any]:
    if type(max_attempts_per_cycle) is not int or max_attempts_per_cycle < 1:
        raise ValueError("max attempts per cycle must be a positive exact integer")
    if type(recent_window_seconds) is not int or recent_window_seconds < 1:
        raise ValueError("recent window must be a positive exact integer")
    if type(sample_limit) is not int or sample_limit < 0:
        raise ValueError("sample limit must be an exact nonnegative integer")

    now_value = utc_timestamp(now_utc or _now())
    now = _dt(now_value)
    window_start = now - timedelta(seconds=recent_window_seconds)
    attempt_since_value = (
        None
        if attempt_since_utc is None
        else utc_timestamp(attempt_since_utc)
    )
    if attempt_since_value is not None:
        attempt_since = _dt(attempt_since_value)
        if attempt_since > now:
            raise ValueError("attempt-since timestamp cannot be after now")
        attempt_window_start = max(window_start, attempt_since)
    else:
        attempt_window_start = window_start
    attempt_window_start_value = (
        attempt_window_start.isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )

    with closing(_readonly(watch_db)) as connection:
        for table in (
            "targeted_market_watch",
            "targeted_market_watch_trigger",
            "targeted_market_watch_attempt",
        ):
            _require_table(connection, table)

        watches = tuple(
            TargetedMarketWatchV1.from_dict(json.loads(row["payload_json"]))
            for row in connection.execute(
                """SELECT payload_json
                   FROM targeted_market_watch
                   ORDER BY next_due_at_utc,watch_id"""
            )
        )
        trigger_rows = connection.execute(
            """SELECT watch_id,trigger_type,trigger_id,registered_at_utc,
                      watch_trigger_id
               FROM targeted_market_watch_trigger
               ORDER BY registered_at_utc,watch_trigger_id"""
        ).fetchall()
        attempt_rows = connection.execute(
            """SELECT watch_id,due_at_utc,attempted_at_utc,status,reason_code
               FROM targeted_market_watch_attempt
               WHERE julianday(attempted_at_utc)>=julianday(?)
                 AND julianday(attempted_at_utc)<=julianday(?)
               ORDER BY attempted_at_utc,attempt_id""",
            (
                attempt_window_start_value,
                now_value,
            ),
        ).fetchall()

    active = tuple(item for item in watches if item.state == "ACTIVE")
    queue = market_watch_queue_metrics(active, now_value)
    selected = select_due_market_watches(
        active,
        now_value,
        max_attempts_per_cycle,
    )
    selected_pretrade = sum(
        item.trigger_type in PRETRADE_TRIGGER_TYPES for item in selected
    )
    selected_canonical = len(selected) - selected_pretrade

    due = [
        item
        for item in active
        if item.next_due_at_utc <= now_value < item.expires_at_utc
    ]
    due_pretrade = [
        item for item in due if item.trigger_type in PRETRADE_TRIGGER_TYPES
    ]
    due_canonical = [
        item for item in due if item.trigger_type not in PRETRADE_TRIGGER_TYPES
    ]

    def oldest_seconds(rows: Sequence[TargetedMarketWatchV1]) -> int | None:
        if not rows:
            return None
        oldest = min(_dt(item.next_due_at_utc) for item in rows)
        return max(0, int((now - oldest).total_seconds()))

    history_by_watch: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in trigger_rows:
        history_by_watch[str(row["watch_id"])].append(
            {
                "trigger_type": str(row["trigger_type"]),
                "trigger_id": str(row["trigger_id"]),
                "registered_at_utc": str(row["registered_at_utc"]),
                "watch_trigger_id": str(row["watch_trigger_id"]),
            }
        )

    attempt_status = Counter()
    lag_by_lane: dict[str, list[int]] = defaultdict(list)
    lag_by_lane_status: dict[tuple[str, str], list[int]] = defaultdict(list)
    recent_samples: list[dict[str, Any]] = []
    for row in attempt_rows:
        attempted = _dt(str(row["attempted_at_utc"]))
        due_at = _dt(str(row["due_at_utc"]))
        lag = int((attempted - due_at).total_seconds())
        lane = _trigger_lane_at(
            history_by_watch.get(str(row["watch_id"]), ()),
            attempted,
        )
        status = str(row["status"])
        attempt_status[status] += 1
        lag_by_lane[lane].append(lag)
        lag_by_lane_status[(lane, status)].append(lag)
        recent_samples.append(
            {
                "watch_id": str(row["watch_id"]),
                "lane_at_attempt": lane,
                "due_at_utc": str(row["due_at_utc"]),
                "attempted_at_utc": str(row["attempted_at_utc"]),
                "due_lag_seconds": lag,
                "status": status,
                "reason_code": (
                    None if row["reason_code"] is None else str(row["reason_code"])
                ),
            }
        )

    recent_samples.sort(
        key=lambda item: (
            item["due_lag_seconds"],
            item["attempted_at_utc"],
            item["watch_id"],
        ),
        reverse=True,
    )

    current_samples = sorted(
        (
            {
                "watch_id": item.watch_id,
                "lane": _lane(item.trigger_type),
                "asset_display": _abbreviate(item.asset.identifier),
                "due_age_seconds": max(
                    0,
                    int((now - _dt(item.next_due_at_utc)).total_seconds()),
                ),
                "next_due_at_utc": item.next_due_at_utc,
                "expires_at_utc": item.expires_at_utc,
            }
            for item in due
        ),
        key=lambda item: (
            item["due_age_seconds"],
            item["watch_id"],
        ),
        reverse=True,
    )

    active_pretrade = sum(
        item.trigger_type in PRETRADE_TRIGGER_TYPES for item in active
    )
    active_canonical = len(active) - active_pretrade

    current_queue = {
        **queue,
        "oldest_due_pretrade_seconds": oldest_seconds(due_pretrade),
        "oldest_due_canonical_seconds": oldest_seconds(due_canonical),
        "selected": len(selected),
        "selected_pretrade": selected_pretrade,
        "selected_canonical": selected_canonical,
        "deferred_total": queue["due_total"] - len(selected),
        "deferred_pretrade": queue["due_pretrade"] - selected_pretrade,
        "deferred_canonical": queue["due_canonical"] - selected_canonical,
        "max_attempts_per_cycle": max_attempts_per_cycle,
    }

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "OK",
        "read_only": True,
        "generated_at_utc": now_value,
        "recent_window_seconds": recent_window_seconds,
        "attempt_since_utc": attempt_since_value,
        "attempt_window_start_utc": attempt_window_start_value,
        "active": {
            "total": len(active),
            "pretrade": active_pretrade,
            "canonical": active_canonical,
        },
        "current_queue": current_queue,
        "pretrade_pressure_snapshot": evaluate_pretrade_pressure(current_queue),
        "recent_attempts": {
            "count": len(attempt_rows),
            "status_counts": dict(sorted(attempt_status.items())),
            "due_lag_all": _lag_summary(
                [
                    value
                    for values in lag_by_lane.values()
                    for value in values
                ]
            ),
            "due_lag_pretrade": _lag_summary(lag_by_lane["pretrade"]),
            "due_lag_canonical": _lag_summary(lag_by_lane["canonical"]),
            "due_lag_unknown": _lag_summary(lag_by_lane["unknown"]),
            "due_lag_success_pretrade": _lag_summary(
                lag_by_lane_status[("pretrade", "SUCCESS")]
            ),
            "due_lag_success_canonical": _lag_summary(
                lag_by_lane_status[("canonical", "SUCCESS")]
            ),
            "due_lag_expired_pretrade": _lag_summary(
                lag_by_lane_status[("pretrade", "SKIPPED_EXPIRED")]
            ),
            "due_lag_expired_canonical": _lag_summary(
                lag_by_lane_status[("canonical", "SKIPPED_EXPIRED")]
            ),
        },
        "current_due_samples": current_samples[:sample_limit],
        "recent_late_attempt_samples": recent_samples[:sample_limit],
        "interpretation": {
            "lane": (
                "Recent-attempt lane is reconstructed from the latest trigger "
                "registered at or before each attempt."
            ),
            "due_lag": (
                "due_lag_seconds is attempted_at_utc minus due_at_utc. "
                "Positive values indicate late servicing. Aggregate lane lag "
                "includes SKIPPED_EXPIRED rows, while success-only lag isolates "
                "successful provider servicing."
            ),
            "snapshot": (
                "Current queue metrics are a point-in-time read-only snapshot; "
                "recent attempt lag summarizes the effective attempt window."
            ),
            "attempt_window": (
                "When attempt_since_utc is provided, recent attempts begin at "
                "the later of that cutoff and the configured trailing-window "
                "start. Current queue state is never filtered by the cutoff."
            ),
            "pressure_snapshot": (
                "The pressure state is an instantaneous diagnostic classification "
                "evaluated from NORMAL. Runtime hysteresis is not persisted or "
                "used to change scheduling in Queue Diagnostic V1."
            ),
        },
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch-db", type=Path, default=DEFAULT_WATCH_DB)
    parser.add_argument("--now-utc")
    parser.add_argument("--attempt-since-utc")
    parser.add_argument("--max-attempts-per-cycle", type=int, default=10)
    parser.add_argument("--recent-window-seconds", type=int, default=1800)
    parser.add_argument("--sample-limit", type=int, default=10)
    parser.add_argument("--compact", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = evaluate_queue_database(
            args.watch_db,
            now_utc=args.now_utc,
            attempt_since_utc=args.attempt_since_utc,
            max_attempts_per_cycle=args.max_attempts_per_cycle,
            recent_window_seconds=args.recent_window_seconds,
            sample_limit=args.sample_limit,
        )
    except (FileNotFoundError, ValueError, sqlite3.Error):
        print(
            json.dumps(
                {
                    "schema_version": SCHEMA_VERSION,
                    "status": "REJECTED",
                    "reason": "invalid or unavailable watch evidence",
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
