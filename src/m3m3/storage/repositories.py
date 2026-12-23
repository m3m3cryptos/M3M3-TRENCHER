"""Canonical repositories for Trencher SQLite persistence."""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from typing import Any


def upsert_token(connection: sqlite3.Connection, token: dict[str, Any], seen_at: str | None = None) -> int:
    chain = token.get("chain")
    address = token.get("address")
    if not chain or not address:
        raise ValueError("Token necesita chain y address.")
    seen = seen_at or datetime.now().isoformat()
    row = connection.execute(
        "SELECT id FROM tokens WHERE chain=? AND address=?", (chain, address)
    ).fetchone()
    if row:
        token_id = int(row[0])
        connection.execute(
            """UPDATE tokens SET symbol=COALESCE(?,symbol), name=COALESCE(?,name),
               creator=COALESCE(?,creator), launchpad=COALESCE(?,launchpad),
               launchpad_platform=COALESCE(?,launchpad_platform),
               created_timestamp=COALESCE(?,created_timestamp) WHERE id=?""",
            (token.get("symbol"), token.get("name"), token.get("creator"),
             token.get("launchpad"), token.get("launchpad_platform"),
             token.get("created_timestamp"), token_id),
        )
        return token_id
    cursor = connection.execute(
        """INSERT INTO tokens
           (chain,address,symbol,name,creator,launchpad,launchpad_platform,first_seen,created_timestamp)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        (chain, address, token.get("symbol"), token.get("name"), token.get("creator"),
         token.get("launchpad"), token.get("launchpad_platform"), seen,
         token.get("created_timestamp")),
    )
    return int(cursor.lastrowid)


def save_snapshot(connection: sqlite3.Connection, token: dict[str, Any], timestamp: str | None = None) -> int | None:
    snapshot_time = timestamp or datetime.now().isoformat()
    token_id = upsert_token(connection, token, snapshot_time)
    existing = {row[1] for row in connection.execute("PRAGMA table_info(snapshots)")}
    values = {k: v for k, v in token.items() if k in existing and k not in {"id", "token_id", "timestamp"}}
    columns = ["token_id", "timestamp", *values]
    params = [token_id, snapshot_time, *values.values()]
    try:
        cursor = connection.execute(
            f"INSERT INTO snapshots ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
            params,
        )
    except sqlite3.IntegrityError:
        return None
    return int(cursor.lastrowid)


def save_score(connection: sqlite3.Connection, token: dict[str, Any], scoring: dict[str, Any]) -> int:
    token_id = upsert_token(connection, token)
    components = scoring.get("component_scores", {})
    cursor = connection.execute(
        """INSERT INTO scores
           (token_id,timestamp,score,risk,decision,hard_kill,liquidity_score,activity_score,
            buy_pressure_score,smart_money_score,holders_score,creator_score,kill_reasons)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (token_id, datetime.now().isoformat(), scoring.get("score"), scoring.get("risk"),
         scoring.get("decision"), 1 if scoring.get("hard_kill") else 0,
         components.get("liquidity"), components.get("activity"), components.get("buy_pressure"),
         components.get("smart_money"), components.get("holders"), components.get("creator"),
         _json(scoring.get("kill_reasons", []))),
    )
    return int(cursor.lastrowid)


def save_ai_decision(connection: sqlite3.Connection, token: dict[str, Any], model: str,
                     decision: str, confidence: int | None, risk: int | None,
                     reasons: Any, raw_response: str | None = None) -> int:
    token_id = upsert_token(connection, token)
    cursor = connection.execute(
        """INSERT INTO ai_decisions
           (token_id,timestamp,model,decision,confidence,risk,reasons,raw_response)
           VALUES (?,?,?,?,?,?,?,?)""",
        (token_id, datetime.now().isoformat(), model, decision, confidence, risk,
         _json(reasons), raw_response),
    )
    return int(cursor.lastrowid)


def save_paper_trade(connection: sqlite3.Connection, token: dict[str, Any], entry_time: str,
                     entry_price: float | None, entry_market_cap: float | None,
                     position_size: float | None, status: str = "OPEN") -> int:
    token_id = upsert_token(connection, token, entry_time)
    cursor = connection.execute(
        """INSERT INTO paper_trades
           (token_id,chain,entry_time,entry_price,entry_market_cap,position_size,status)
           VALUES (?,?,?,?,?,?,?)""",
        (token_id, token.get("chain"), entry_time, entry_price, entry_market_cap, position_size, status),
    )
    return int(cursor.lastrowid)


def save_snapshot_evidence(connection: sqlite3.Connection, snapshot_id: int, source: str, payload: Any) -> None:
    connection.execute(
        """INSERT OR REPLACE INTO snapshot_evidence
           (snapshot_id,source,payload_json,captured_at) VALUES (?,?,?,?)""",
        (snapshot_id, source, _json(payload) or "{}", datetime.now().isoformat()),
    )


def save_wallet_event(connection: sqlite3.Connection, event: dict[str, Any]) -> int | None:
    event_type = str(event.get("event_type", "")).upper()
    allowed = {"BUY", "SELL", "TRANSFER_IN", "TRANSFER_OUT", "FUNDING", "MINT", "BURN", "LP_ADD", "LP_REMOVE"}
    if event_type not in allowed:
        raise ValueError(f"Unsupported wallet event type: {event_type}")
    required = ("chain", "timestamp", "wallet", "token", "source")
    missing = [key for key in required if not event.get(key)]
    if missing:
        raise ValueError(f"Wallet event missing: {', '.join(missing)}")
    cursor = connection.execute(
        """INSERT OR IGNORE INTO wallet_events
           (chain,timestamp,wallet,token,event_type,counterparty,amount,amount_usd,tx_hash,block_number,source,confidence,evidence_json,created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (event["chain"], event["timestamp"], event["wallet"], event["token"], event_type,
         event.get("counterparty"), event.get("amount"), event.get("amount_usd"), event.get("tx_hash"),
         event.get("block_number"), event["source"], event.get("confidence"), _json(event.get("evidence")),
         datetime.now().isoformat()),
    )
    return int(cursor.lastrowid) if cursor.rowcount else None


def save_wallet_relation(connection: sqlite3.Connection, relation: dict[str, Any]) -> int | None:
    required = ("chain", "source_wallet", "target_wallet", "relation_type", "first_seen", "last_seen", "source")
    missing = [key for key in required if not relation.get(key)]
    if missing:
        raise ValueError(f"Wallet relation missing: {', '.join(missing)}")
    # SQLite unique constraints consider NULL values distinct.  Relations that
    # are not token-scoped therefore require an explicit lookup to remain
    # idempotent across repeated observations.
    token = relation.get("token")
    existing = connection.execute(
        """SELECT id FROM wallet_relations
           WHERE chain=? AND source_wallet=? AND target_wallet=?
             AND relation_type=? AND token IS ?""",
        (relation["chain"], relation["source_wallet"], relation["target_wallet"], relation["relation_type"], token),
    ).fetchone()
    if existing:
        relation_id = int(existing[0])
        connection.execute(
            """UPDATE wallet_relations
               SET last_seen=?, observation_count=observation_count+1,
                   confidence=COALESCE(?, confidence), evidence_json=?
               WHERE id=?""",
            (relation["last_seen"], relation.get("confidence"), _json(relation.get("evidence")), relation_id),
        )
        return relation_id
    cursor = connection.execute(
        """INSERT INTO wallet_relations
           (chain,source_wallet,target_wallet,relation_type,token,evidence_json,confidence,first_seen,last_seen,observation_count,source)
           VALUES (?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(chain,source_wallet,target_wallet,relation_type,token) DO UPDATE SET
             last_seen=excluded.last_seen,
             observation_count=wallet_relations.observation_count+1,
             confidence=COALESCE(excluded.confidence,wallet_relations.confidence),
             evidence_json=excluded.evidence_json""",
        (relation["chain"], relation["source_wallet"], relation["target_wallet"], relation["relation_type"],
         token, _json(relation.get("evidence")), relation.get("confidence"),
         relation["first_seen"], relation["last_seen"], relation.get("observation_count", 1), relation["source"]),
    )
    return int(cursor.lastrowid) if cursor.lastrowid else None


def save_capital_migration(connection: sqlite3.Connection, migration: dict[str, Any]) -> int | None:
    required = ("chain", "source_token", "destination_token", "window_start", "window_end")
    missing = [key for key in required if not migration.get(key)]
    if missing:
        raise ValueError(f"Capital migration missing: {', '.join(missing)}")
    cursor = connection.execute(
        """INSERT OR IGNORE INTO capital_migrations
           (chain,source_token,destination_token,window_start,window_end,wallet_count,overlap_ratio,capital_usd,cluster_overlap,time_delta_seconds,repetition_count,confidence,evidence_json,created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (migration["chain"], migration["source_token"], migration["destination_token"],
         migration["window_start"], migration["window_end"], migration.get("wallet_count", 0),
         migration.get("overlap_ratio"), migration.get("capital_usd"), migration.get("cluster_overlap"),
         migration.get("time_delta_seconds"), migration.get("repetition_count", 1), migration.get("confidence"),
         _json(migration.get("evidence")), datetime.now().isoformat()),
    )
    return int(cursor.lastrowid) if cursor.rowcount else None


def _json(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)
    except Exception:
        return str(value)
