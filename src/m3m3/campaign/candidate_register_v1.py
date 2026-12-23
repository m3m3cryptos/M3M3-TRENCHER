"""Bounded append-only candidate journal and campaign-owned mint supply evidence."""
from __future__ import annotations

import atexit
from collections.abc import Sized
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import sqlite3
import stat
import time
from threading import Lock
from uuid import uuid4

from m3m3.campaign.admission_market_v1 import CURVE_VENUES, age_stratum, cap_band, number, pool_age
from m3m3.campaign.discard_sample_v1 import (
    SCHEMA as SAMPLE_SCHEMA, VERSION as SAMPLE_VERSION, campaign_seed, journal_version, persist_draws,
)
from m3m3.campaign.curve_supply_v1 import SOURCE as MINT_SUPPLY_SOURCE, SUPPLY_BASIS
from m3m3.campaign.outcome_reference_v1 import readonly
from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc


REGISTER_ENV = "M3M3_SHADOW_CANDIDATE_REGISTER"
REGISTER_FILENAME = "candidate-register.sqlite3"
REGISTER_INCOMPLETE = "CANDIDATE_REGISTER_INCOMPLETE"
ADMISSION_PAGE_SIZE = 1024
CLOSE_ADMISSION_PAGES = 2048
BUSY_TIMEOUT_SECONDS = 5
# The 24-hour Solana run filled 256 MiB in about 13 hours. At that rate
# seven days need about 3.3 GiB. Keep a finite ceiling with room for bursts.
STORE_MAX_BYTES = 8 * 1024**3
_drop_lock = Lock()
_drops = {}
_active_writers = set()
_unpublished = set()
_process_instance = uuid4().hex
SCHEMA = """
CREATE TABLE IF NOT EXISTS candidate_events (
    sequence INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    stage TEXT NOT NULL, cycle TEXT NOT NULL, chain TEXT NOT NULL,
    token TEXT, pool TEXT, source TEXT NOT NULL, recorded_at TEXT NOT NULL,
    observation_id TEXT, snapshot_id TEXT, decision TEXT NOT NULL,
    reason TEXT, rank INTEGER, payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS candidate_observation ON candidate_events(observation_id,stage);
CREATE INDEX IF NOT EXISTS candidate_snapshot ON candidate_events(snapshot_id,stage);
CREATE TABLE IF NOT EXISTS admission_cursor (chain TEXT PRIMARY KEY, sequence INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS mint_supply (
    observation_id TEXT PRIMARY KEY, token TEXT NOT NULL, observed_at TEXT NOT NULL, available_at TEXT NOT NULL,
    slot INTEGER NOT NULL, raw_amount TEXT NOT NULL, decimals INTEGER NOT NULL, source TEXT NOT NULL,
    supply_basis TEXT NOT NULL, content_digest TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS mint_supply_at ON mint_supply(token,observed_at,available_at);
CREATE TABLE IF NOT EXISTS mint_supply_probe (
    started_at TEXT PRIMARY KEY, token TEXT NOT NULL, snapshot_id TEXT NOT NULL
) WITHOUT ROWID;
"""


def _open(path):
    db = sqlite3.connect(path, timeout=BUSY_TIMEOUT_SECONDS)
    try:
        if (db.execute("PRAGMA journal_mode").fetchone()[0] != "wal"
                and db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal"):
            raise sqlite3.OperationalError("candidate register requires WAL")
        db.execute("PRAGMA cache_spill=OFF")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        db.execute(f"PRAGMA max_page_count={STORE_MAX_BYTES // page_size}")
        db.executescript(SCHEMA)
    except Exception:
        db.close()
        raise
    return db


def _drop_directory(path):
    return Path(path).with_suffix(".drops")


def _receipt_path(path):
    return _drop_directory(path) / f"{os.getpid()}-{_process_instance}.json"


def _mark_writer(path):
    target = _receipt_path(path)
    with _drop_lock:
        if target not in _active_writers:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.with_suffix(".pending").touch()
            _active_writers.add(target)


@atexit.register
def _seal_writer_receipts():
    for target in _active_writers - _unpublished:
        if not target.name.startswith(f"{os.getpid()}-"):
            continue
        try:
            target.with_suffix(".pending").unlink(missing_ok=True)
        except OSError:
            pass


def record_drop(path, operation, error, count=1):
    """Persist attempted-write losses by operation, including retried batches."""
    pid = os.getpid()
    directory = _drop_directory(path)
    target = _receipt_path(path)
    temporary = target.with_suffix(".tmp")
    logger = logging.getLogger(__name__)
    with _drop_lock:
        now = canonical_utc(datetime.now(timezone.utc).isoformat())
        receipt = _drops.get(target)
        if receipt is None:
            receipt = _drops[target] = {
                "pid": pid, "dropped_writes": 0, "operations": {},
                "first_error": {"operation": operation, "type": type(error).__name__, "message": str(error)[:500]},
            }
        by_operation = receipt["operations"]
        if operation not in by_operation:
            by_operation[operation] = {"dropped_writes": 0, "failures": 0, "first_at_utc": now}
            logger.warning("candidate register loss in %s (%s): %s", operation, type(error).__name__, error)
        counters = by_operation[operation]
        counters["dropped_writes"] += count
        counters["failures"] += 1
        counters["last_at_utc"] = now
        receipt["dropped_writes"] += count
        _unpublished.add(target)
        try:
            directory.mkdir(parents=True, exist_ok=True)
            with temporary.open("w", encoding="utf-8") as stream:
                json.dump(receipt, stream)
                stream.flush()
                os.fsync(stream.fileno())
            replace_with_retry(temporary, target, max_total_seconds=0.25)
            _unpublished.discard(target)
        except Exception as exc:
            logger.warning("candidate register loss receipt could not be published: %s", exc)


def _seal_close_writer(path):
    """Retire only this manager's marker after its last register write."""
    target = _receipt_path(path)
    with _drop_lock:
        if target not in _active_writers or target in _unpublished:
            return
        # Take ownership from atexit even on failure. Never retry an unlink
        # after capture, and let the report retain any failure as evidence.
        _active_writers.remove(target)
        marker = target.with_suffix(".pending")
        if marker.parent.resolve(strict=True) != marker.parent.absolute():
            raise ValueError("redirected writer directory")
        info = marker.lstat()
        if not stat.S_ISREG(info.st_mode) or getattr(info, "st_reparse_tag", 0) or info.st_size:
            raise ValueError("invalid writer marker")
        marker.unlink()


def drop_receipts_clear(path):
    """Recheck the zero-loss proof, including writers appearing after sync."""
    target = _receipt_path(path)
    with _drop_lock:
        if target in _active_writers or target in _drops:
            return False
        try:
            # Every entry is either a loss receipt or unresolved evidence.
            return not any(target.parent.iterdir())
        except FileNotFoundError:
            return True


def close_report(path, sync, *, seal_writer=False):
    directory = _drop_directory(path)
    receipts = {}
    receipt_errors = []
    if seal_writer:
        try:
            _seal_close_writer(path)
        except (OSError, ValueError, RuntimeError) as exc:
            receipt_errors.append(f"writer seal: {type(exc).__name__}")
    try:
        for target in sorted(directory.iterdir()) if directory.exists() else ():
            try:
                if not seal_writer and target == _receipt_path(path).with_suffix(".pending"):
                    continue
                if target.suffix != ".json":
                    receipt_errors.append(f"{target.name}: unsealed writer receipt")
                    continue
                row = json.loads(target.read_text(encoding="utf-8"))
                if (type(row.get("dropped_writes")) is not int or row["dropped_writes"] < 1
                        or not isinstance(row.get("first_error"), dict)):
                    raise ValueError("invalid drop receipt")
                if "operations" in row:
                    operations = row["operations"]
                    if (not isinstance(operations, dict)
                            or any(not isinstance(value, dict)
                                   or type(value.get("dropped_writes")) is not int
                                   or value["dropped_writes"] < 1 for value in operations.values())
                            or sum(value["dropped_writes"] for value in operations.values()) != row["dropped_writes"]):
                        raise ValueError("invalid operation totals")
                receipts[target] = row
            except (OSError, ValueError, AttributeError) as exc:
                receipt_errors.append(f"{target.name}: {type(exc).__name__}")
    except OSError as exc:
        receipt_errors.append(type(exc).__name__)
    with _drop_lock:
        receipts.update({target: deepcopy(row) for target, row in _drops.items() if target.parent == directory})
    dropped_writes = sum(row["dropped_writes"] for row in receipts.values())
    dropped_by_operation: dict[str, int] = {}
    unattributed_drops = 0
    for row in receipts.values():
        if "operations" not in row:
            unattributed_drops += row["dropped_writes"]
        for operation, counters in row.get("operations", {}).items():
            dropped_by_operation[operation] = dropped_by_operation.get(operation, 0) + counters["dropped_writes"]
    return {
        **sync, "status": "COMPLETE" if sync["sync_complete"] and not dropped_writes and not receipt_errors else "INCOMPLETE",
        "dropped_writes": dropped_writes, "dropped_by_operation": dropped_by_operation,
        "unattributed_drops": unattributed_drops, "writer_drops": list(receipts.values()), "receipt_errors": receipt_errors,
    }


def candidate_register_usable(campaign_root):
    try:
        final = json.loads((campaign_root / "reports/final-report.json").read_text(encoding="utf-8"))
        register = final.get("candidate_register") or {}
        return (register.get("status") == "COMPLETE" and register.get("sync_complete") is True
                and type(register.get("dropped_writes")) is int and register["dropped_writes"] == 0
                and register.get("receipt_errors") == []
                and (campaign_root / REGISTER_FILENAME).is_file())
    except (OSError, ValueError, AttributeError):
        return False


def open_candidate_register(campaign_root):
    """Open a complete closed register for evaluation with a read-only connection."""
    root = Path(campaign_root)
    if not candidate_register_usable(root):
        raise ValueError(REGISTER_INCOMPLETE)
    lifecycle = json.loads((root / "lifecycle.json").read_text(encoding="utf-8"))
    if lifecycle.get("state") != "CLOSED":
        raise ValueError(REGISTER_INCOMPLETE)
    return readonly(root / REGISTER_FILENAME)


def _write(db, rows):
    db.executemany("""INSERT INTO candidate_events (
        event_id,stage,cycle,chain,token,pool,source,recorded_at,observation_id,snapshot_id,decision,reason,rank,payload_json
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING""", (
        (canonical_digest([stage, cycle, chain, token, pool, source, stamp, observation, snapshot, rank]),
         stage, cycle, chain, token, pool, source, stamp, observation, snapshot, decision, reason, rank,
         json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False))
        for stage, cycle, chain, token, pool, source, stamp, observation, snapshot, decision, reason, rank, payload in rows
    ))
    persist_draws(db)


def enable_discard_sample(path, campaign_id, *, expected_version=None):
    """Freeze the draw seed before any candidate writer starts."""
    with closing(_open(path)) as db:
        db.executescript(SAMPLE_SCHEMA)
        with db:
            db.execute("BEGIN IMMEDIATE")
            state = db.execute("SELECT seed FROM discard_sample_state").fetchone()
            if state is None and not db.execute("SELECT 1 FROM candidate_events LIMIT 1").fetchone():
                version = expected_version or SAMPLE_VERSION
                state = (campaign_seed(campaign_id, version),)
                db.execute("INSERT INTO discard_sample_state VALUES(1,?,0)", state)
                db.execute("INSERT INTO discard_sample_policy VALUES(1,?)", (version,))
            if state != (campaign_seed(campaign_id, journal_version(db, expected=expected_version)),):
                raise ValueError("DISCARD_SAMPLE_REGISTER_SEED_MISMATCH")


def record(rows, path=None, *, count=None, operation="candidate_events"):
    path = path or os.getenv(REGISTER_ENV)
    if not path or not rows:
        return
    try:
        if count is None and isinstance(rows, Sized):
            count = len(rows)
        _mark_writer(path)
        rows = rows() if callable(rows) else rows
        if not rows:
            return
        with closing(_open(path)) as db, db:
            _write(db, rows)
    except Exception as exc:
        record_drop(path, operation, exc, count or 1)


def record_mint_supplies(path, samples, available_at):
    """Retain a confirmed mint total with its RPC clock and conservative drain time."""
    if not samples:
        return
    source = MINT_SUPPLY_SOURCE
    try:
        _mark_writer(path)
        with closing(_open(path)) as db, db:
            db.executemany("INSERT INTO mint_supply VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(observation_id) DO NOTHING", (
                (sample.identity, mint, sample.observed_at_utc, available_at, slot, amount, decimals,
                 source, SUPPLY_BASIS, canonical_digest([source, mint, slot, amount, decimals]))
                for mint, sample, amount, decimals, slot in samples
            ))
    except Exception as exc:
        count = len(samples) if isinstance(samples, Sized) else 1
        record_drop(path, "mint_supply", exc, count)


def initialize_register(path):
    with closing(_open(path)):
        pass


def reserve_mint_supply_probe(path, token, snapshot, at):
    """Spend at most one extra attempt per rolling minute, including after restart."""
    earlier = canonical_utc((parse_utc(at) - timedelta(minutes=1)).isoformat())
    _mark_writer(path)
    with closing(_open(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM mint_supply_probe WHERE started_at>? LIMIT 1", (earlier,)).fetchone():
            return False
        db.execute("INSERT INTO mint_supply_probe VALUES(?,?,?)", (at, token, snapshot))
        return True


def gecko_candidate(row, *, cycle, received, rank, cap, duplicate=False, failure=None):
    age = pool_age(row.pool_created_at, parse_utc(row.observed_at_utc))
    swaps = row.buys_h24 + row.sells_h24 if row.buys_h24 is not None and row.sells_h24 is not None else None
    cap_value = number(row.market_cap_usd)
    reason = ("CANDIDATE_CAP" if rank > cap else "MISSING_TOKEN" if not row.base_token_address
              else failure or ("DUPLICATE" if duplicate else None))
    return ("discovery", str(cycle), row.chain, row.base_token_address, row.pool_address,
            f"GECKOTERMINAL:{row.view}", received, row.observation_id, None,
            "DISCARDED" if reason else "FORWARDED", reason, rank, {
                "observed_at": row.observed_at_utc, "raw_hash": row.raw_hash,
                "liquidity_usd": number(row.reserve_usd), "liquidity_basis": "discovered pool reserve",
                "market_cap_usd": cap_value, "market_cap_basis": "GeckoTerminal circulating supply × price",
                "fdv_usd": number(row.fdv_usd), "fdv_basis": "GeckoTerminal fully diluted supply × price",
                "volume_1h_usd": number(row.volume_h1_usd), "swap_count_24h": number(swaps),
                "pool_age_seconds": age, "pool_created_at": row.pool_created_at,
                "age_stratum": age_stratum(age), "market_cap_band": cap_band(cap_value),
                "venue": row.dex_id, "venue_class": "launch_curve" if row.dex_id in CURVE_VENUES else "other_pool",
                "budget": {"per_view_cap": cap, "remaining_before_rank": max(0, cap - rank + 1)},
            })


def gmgn_candidate(row, *, cycle, chain, received, rank, cap, observation=None):
    created = number(row.get("created_timestamp"))
    try:
        created_at = datetime.fromtimestamp(created, tz=timezone.utc).isoformat() if created else None
    except (OSError, OverflowError, ValueError):
        created_at = None
    curve = bool(row.get("launchpad") and row.get("launchpad_status") == 0)
    age = pool_age(created_at, parse_utc(received)) if curve else None
    reason = "CANDIDATE_CAP" if rank > cap else "INVALID_OBSERVATION" if observation is None else None
    price, supply = (number(row.get(field)) for field in ("price", "total_supply"))
    observed_fdv = number(row.get("fdv"))
    fdv = observed_fdv if observed_fdv is not None else number(price * supply) if price is not None and supply is not None else None
    address, pool = (row.get(field) if isinstance(row.get(field), str) else None for field in ("address", "pool_address"))
    return ("discovery", str(cycle), chain, address, pool, "GMGN:market/trenches", received,
            observation[0] if observation else None, None, "DISCARDED" if reason else "FORWARDED", reason, rank, {
                "observed_at": received, "raw_hash": observation[1] if observation else None,
                "category": row.get("_gmgn_category"), "liquidity_usd": number(row.get("liquidity")),
                "liquidity_basis": "GMGN discovery reported liquidity", "market_cap_usd": None,
                "provider_valuation_usd": number(row.get("market_cap")), "market_cap_basis": "unverified circulating supply",
                "fdv_usd": fdv, "fdv_basis": "GMGN reported FDV" if observed_fdv else "GMGN total supply × price",
                "volume_1h_usd": number(row.get("volume_1h")), "swap_count_24h": number(row.get("swaps_24h")),
                "pool_age_seconds": age, "pool_age_basis": "curve creation time" if curve else None,
                "token_created_at": created_at, "age_stratum": age_stratum(age),
                "venue_class": "launch_curve" if curve else None,
                "budget": {"per_view_cap": cap, "remaining_before_rank": max(0, cap - rank + 1)},
            })


def acquisition_market_facts(market, snapshot, token, at):
    """Project the fused price's Gecko pool, using only observations available at the event."""
    row = market.execute("""
        SELECT g.pool_address,g.observation_id,g.dex_id,g.fdv_usd,g.pool_created_at,
               g.observed_at_utc,o.captured_at_utc,o.ingested_at_utc,g.raw_hash
        FROM fused_v1_feature_values f
        JOIN gecko_shadow_v1_observations g ON g.observation_id=f.source_observation_id
        JOIN shadow_v1_observations o ON o.observation_id=g.observation_id AND o.raw_hash=g.raw_hash
        WHERE f.snapshot_id=? AND f.canonical_name='price_usd' AND f.availability='VALUE'
          AND g.chain='sol' AND g.base_token_address=? AND o.address=g.base_token_address AND o.chain=g.chain
          AND o.source_identifier='GECKO:pool'
        """, (snapshot, token)).fetchone()
    if row:
        pool, observation, venue, fdv, created, observed, captured, ingested, raw_hash = row
        instant = parse_utc(at)
        if parse_utc(observed) <= parse_utc(captured) <= parse_utc(ingested) <= instant:
            return pool, observation, {
                "venue": venue, "venue_class": "launch_curve" if venue in CURVE_VENUES else None,
                "fdv_usd": fdv, "pool_age_seconds": pool_age(created, instant),
                "observed_at": observed, "raw_hash": raw_hash,
            }
    return None, None, {}


def sync_admission(path, feeds, *, max_pages=4, deadline=None):
    """Copy frozen admission dispositions by source sequence, transactionally per page."""
    backlog = dict.fromkeys(feeds)
    if deadline is not None and deadline - time.monotonic() < BUSY_TIMEOUT_SECONDS:
        return {"sync_complete": False, "admission_backlog": backlog}
    try:
        _mark_writer(path)
        with closing(_open(path)) as db:
            for chain, feed in feeds.items():
                if not Path(feed).is_file():
                    backlog[chain] = 0
                    continue
                with closing(readonly(feed)) as source:
                    if not source.execute("SELECT 1 FROM sqlite_master WHERE name='decision_intake_admission_v1'").fetchone():
                        backlog[chain] = 0
                        continue
                    cursor = db.execute("SELECT sequence FROM admission_cursor WHERE chain=?", (chain,)).fetchone()
                    sequence = cursor[0] if cursor else 0
                    for _ in range(max_pages):
                        if deadline is not None and deadline - time.monotonic() < BUSY_TIMEOUT_SECONDS:
                            break
                        rows = source.execute("""
                            SELECT sequence,source_name,token_address,available_at_utc,payload_json
                            FROM decision_intake_admission_v1 WHERE sequence>? ORDER BY sequence LIMIT ?
                            """, (sequence, ADMISSION_PAGE_SIZE)).fetchall()
                        if not rows:
                            break
                        events = []
                        dropped = 0
                        first_error = None
                        for row in rows:
                            if row[1] != "FUSED_SNAPSHOTS":
                                continue
                            try:
                                events.append(_admission_row(chain, row))
                            except Exception as exc:
                                dropped += 1
                                if first_error is None:
                                    first_error = exc
                        if dropped:
                            record_drop(path, "admission_payload", first_error, dropped)
                        try:
                            with db:
                                _write(db, events)
                                db.execute("INSERT OR REPLACE INTO admission_cursor VALUES(?,?)", (chain, rows[-1][0]))
                        except Exception as exc:
                            record_drop(path, "admission_page", exc, max(1, len(events)))
                            break
                        sequence = rows[-1][0]
                        if len(rows) < ADMISSION_PAGE_SIZE:
                            break
                    backlog[chain] = source.execute(
                        "SELECT COUNT(*) FROM decision_intake_admission_v1 WHERE sequence>?", (sequence,),
                    ).fetchone()[0]
    except Exception as exc:
        record_drop(path, "admission_sync", exc)
    return {"sync_complete": all(count == 0 for count in backlog.values()), "admission_backlog": backlog}


def _admission_row(chain, row):
    sequence, source, token, stamp, raw = row
    data = json.loads(raw)
    verdict = data.get("verdict") or {}
    rules = verdict.get("rules") or []
    fields = {rule["field"]: rule["evidence"] for rule in rules} | verdict.get("market_facts", {})
    selected = verdict.get("primary_rule")
    if selected is not None and (type(selected) is not int or not 1 <= selected <= len(rules)):
        raise ValueError(f"invalid primary admission rule at sequence {sequence}")
    snapshot = data.get("market_snapshot_id") or data.get("source_row_id")
    state, reason = verdict.get("state"), verdict.get("reason")
    if not snapshot or not state or not reason:
        raise ValueError(f"missing admission snapshot or verdict at sequence {sequence}")
    liquidity = fields.get("liquidity_usd", {})
    market_cap = fields.get("market_cap_usd", {}).get("value")
    age = fields.get("pool_age_seconds", {}).get("value")
    return ("admission", str(sequence), chain, token, liquidity.get("pool_address"), source, stamp,
            liquidity.get("observation_id"), snapshot, state, reason, None, {
                "primary_rule": rules[selected - 1].get("field") if selected is not None else None,
                "profile_digest": data.get("profile_digest"), "fields": fields,
                **({"market_state": verdict["market_state"]} if "market_state" in verdict else {}),
                "age_stratum": age_stratum(age), "market_cap_band": cap_band(market_cap),
            })
