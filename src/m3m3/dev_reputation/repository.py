"""Persistence and reputation queries for developer history.

The repository records observations and explicit outcome labels. It never
infers a token outcome from a score or from a future-looking feature.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import sqlite3
from typing import Any

from m3m3.storage.schema import ensure_canonical_schema
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.local_evidence_v1 import source_time_utc

from .contracts import DEV_OUTCOMES, DevTokenOutcome


def ensure_schema(connection: sqlite3.Connection) -> None:
    """Create developer-history tables on an existing Trencher database."""
    ensure_canonical_schema(connection)


def upsert_dev(
    connection: sqlite3.Connection,
    *,
    chain: str,
    address: str,
    observed_at: str,
) -> int:
    """Create/update a developer entity and return its stable id."""
    if not chain or not address or not observed_at:
        raise ValueError("developer identity and observed_at are required")
    row = connection.execute(
        "SELECT id FROM dev_entities WHERE chain=? AND address=?",
        (chain, address),
    ).fetchone()
    if row:
        dev_id = int(row[0])
        connection.execute("UPDATE dev_entities SET last_seen=? WHERE id=?", (observed_at, dev_id))
        return dev_id
    cur = connection.execute(
        "INSERT INTO dev_entities(chain,address,first_seen,last_seen) VALUES(?,?,?,?)",
        (chain, address, observed_at, observed_at),
    )
    return int(cur.lastrowid)


def link_token(
    connection: sqlite3.Connection,
    *,
    dev_id: int,
    token_id: int,
    observed_at: str,
    role: str = "creator",
    available_at: str | None = None,
    identity_type: str | None = None,
) -> int:
    """Create/update the developer-token relationship without labeling it."""
    row = connection.execute(
        "SELECT id FROM dev_tokens WHERE dev_id=? AND token_id=? AND role=?",
        (dev_id, token_id, role),
    ).fetchone()
    if row:
        relation_id = int(row[0])
        connection.execute("UPDATE dev_tokens SET last_seen=? WHERE id=?", (observed_at, relation_id))
        return relation_id
    cur = connection.execute(
        "INSERT INTO dev_tokens(dev_id,token_id,role,first_seen,last_seen) VALUES(?,?,?,?,?)",
        (dev_id, token_id, role, observed_at, observed_at),
    )
    relation_id = int(cur.lastrowid)
    if available_at is not None:
        connection.execute("INSERT INTO dev_link_intake VALUES(?,?,?)", (
            relation_id, utc_timestamp(available_at), identity_type,
        ))
    return relation_id


def record_outcome(
    connection: sqlite3.Connection,
    *,
    dev_token_id: int,
    outcome: DevTokenOutcome,
    available_at: str | None = None,
) -> None:
    """Attach an explicit historical outcome to a developer-token link."""
    value = outcome.normalized()
    fields = (value.outcome, value.confidence, value.reason, value.source, value.labeled_at)
    available = utc_timestamp(available_at or datetime.now(timezone.utc).isoformat())
    # Acquire the writer before checking the previous version. Both the
    # reporting head and the point-in-time version commit together.
    connection.execute(
        """UPDATE dev_tokens
           SET outcome=?, outcome_confidence=?, outcome_reason=?, outcome_source=?, labeled_at=?
           WHERE id=?""",
        (*fields, dev_token_id),
    )
    connection.execute(
        """INSERT INTO dev_outcome_versions(dev_token_id,outcome,confidence,reason,source,labeled_at,available_at)
           SELECT ?,?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM dev_tokens WHERE id=?)
             AND NOT EXISTS (
               SELECT 1 FROM dev_outcome_versions WHERE id=(
                   SELECT MAX(id) FROM dev_outcome_versions WHERE dev_token_id=?
               ) AND (outcome,confidence,reason,source,labeled_at) IS (?,?,?,?,?)
             )""",
        (dev_token_id, *fields, available, dev_token_id, dev_token_id, *fields),
    )


def reputation_members(
    connection: sqlite3.Connection, *, chain: str, address: str, evaluated_at: str,
    exclude_token_address: str,
) -> list[dict[str, Any]]:
    """Read immutable link facts and eligible label versions in the caller's pinned read."""
    tables = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('dev_outcome_versions','dev_link_intake')"
    )}
    versions = "dev_outcome_versions" in tables
    intake = "dev_link_intake" in tables
    connection.create_function("source_time_utc", 1, source_time_utc, deterministic=True)
    label_fields = ("v.id,v.outcome,v.confidence,v.reason,v.source,v.labeled_at,v.available_at"
                    if versions else "NULL,NULL,NULL,NULL,NULL,NULL,NULL")
    join = """
        LEFT JOIN dev_outcome_versions v ON v.id=(
            SELECT x.id FROM dev_outcome_versions x WHERE x.dev_token_id=dt.id
                AND x.available_at<=? AND source_time_utc(x.labeled_at)<=?
                AND source_time_utc(x.labeled_at)<=x.available_at
            ORDER BY x.available_at DESC,x.id DESC LIMIT 1
        )""" if versions else ""
    cutoff = utc_timestamp(evaluated_at)
    params = (cutoff, cutoff) if versions else ()
    intake_join = "LEFT JOIN dev_link_intake i ON i.dev_token_id=dt.id" if intake else ""
    intake_columns = "i.available_at,i.identity_type" if intake else "NULL,NULL"
    intake_filter = ("AND (i.available_at IS NULL OR source_time_utc(dt.first_seen)<=i.available_at AND i.available_at<=?)"
                     if intake else "")
    return [
        {
            "id": row[0], "chain": row[1], "address": row[2], "token": row[3],
            "role": row[4], "first_seen": row[5],
            "available_at": row[6], "identity_type": row[7],
            "label": (dict(zip(("id", "outcome", "confidence", "reason", "source", "labeled_at", "available_at"),
                               row[8:], strict=True)) if row[8] is not None else None),
        }
        for row in connection.execute(
            f"""SELECT dt.id,de.chain,de.address,t.address,dt.role,source_time_utc(dt.first_seen),
                        {intake_columns},{label_fields}
                FROM dev_tokens dt JOIN dev_entities de ON de.id=dt.dev_id
                JOIN tokens t ON t.id=dt.token_id {join} {intake_join}
                WHERE de.chain=? AND de.address=? AND t.address<>?
                  AND source_time_utc(de.first_seen)<=? AND source_time_utc(dt.first_seen)<=?
                  {intake_filter}
                ORDER BY dt.id""",
            (*params, chain, address, exclude_token_address, cutoff, cutoff, *((cutoff,) if intake else ())),
        )
    ]


def summarize_reputation(chain: str, address: str, outcomes: list[str]) -> dict[str, Any]:
    counts = {outcome: 0 for outcome in DEV_OUTCOMES}
    for outcome in outcomes:
        value = outcome.upper()
        if value in counts:
            counts[value] += 1
    labeled = sum(counts[name] for name in DEV_OUTCOMES if name != "UNKNOWN")
    bad = counts["RUG"] + counts["DEAD"] + counts["FAILED"]
    good = counts["SURVIVED"] + counts["SUCCESS"]
    return {
        "chain": chain, "address": address, "token_count": len(outcomes), "labeled_count": labeled,
        "unknown_count": counts["UNKNOWN"], "rug_rate": counts["RUG"] / labeled if labeled else None,
        "failure_rate": bad / labeled if labeled else None, "success_rate": good / labeled if labeled else None,
        "outcomes": counts,
    }


def reputation(
    connection: sqlite3.Connection,
    *,
    chain: str,
    address: str,
    evaluated_at: str | None = None,
    exclude_token_address: str | None = None,
) -> dict[str, Any]:
    """Return deterministic developer metrics known at ``evaluated_at``.

    Tokens linked by the cutoff remain in ``token_count``.  Labels written
    later are represented as UNKNOWN so current repository state cannot leak
    future outcomes into an earlier evaluation.  ``exclude_token_address``
    removes the token under evaluation so it never counts toward its own
    creator history.
    """
    exclusion = ""
    exclusion_params: tuple[str, ...] = ()
    if exclude_token_address is not None:
        exclusion = " AND NOT EXISTS (SELECT 1 FROM tokens t WHERE t.id=dt.token_id AND t.address=?)"
        exclusion_params = (exclude_token_address,)
    if evaluated_at is None:
        rows = connection.execute(
            """SELECT dt.outcome
               FROM dev_tokens dt
               JOIN dev_entities de ON de.id=dt.dev_id
               WHERE de.chain=? AND de.address=?""" + exclusion,
            (chain, address, *exclusion_params),
        ).fetchall()
    else:
        rows = connection.execute(
            """SELECT CASE
                         WHEN dt.labeled_at IS NOT NULL AND dt.labeled_at<=?
                         THEN dt.outcome ELSE 'UNKNOWN' END
               FROM dev_tokens dt
               JOIN dev_entities de ON de.id=dt.dev_id
               WHERE de.chain=? AND de.address=?
                 AND de.first_seen<=? AND dt.first_seen<=?""" + exclusion,
            (evaluated_at, chain, address, evaluated_at, evaluated_at, *exclusion_params),
        ).fetchall()
    return summarize_reputation(chain, address, [str(row[0]) for row in rows])


def relation_evidence(tags: list[str], **extra: Any) -> str:
    """Serialize graph evidence consistently for repository consumers."""
    return json.dumps({"tags": sorted(set(tags)), **extra}, sort_keys=True)


def _num(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _tags(row: dict[str, Any]) -> list[str]:
    values: list[str] = []
    for key in ("maker_token_tags", "tags"):
        raw = row.get(key)
        if isinstance(raw, list):
            values.extend(str(x).lower() for x in raw)
        elif isinstance(raw, str):
            values.extend(x.strip().lower() for x in raw.split(",") if x.strip())
    return sorted(set(values))


def capture_observation(
    connection: sqlite3.Connection,
    *,
    token: dict[str, Any],
    token_id: int,
    creator: dict[str, Any] | None,
    holders_payload: Any,
    timestamp: str,
) -> dict[str, int]:
    """Persist creator, activity and explicit wallet links. Outcomes stay UNKNOWN."""
    if not isinstance(creator, dict):
        return {"devs": 0, "dev_tokens": 0, "activity": 0, "relations": 0}
    address = creator.get("creator_address")
    if not address:
        return {"devs": 0, "dev_tokens": 0, "activity": 0, "relations": 0}

    ensure_schema(connection)
    chain = token["chain"]
    existing_dev = connection.execute(
        "SELECT id FROM dev_entities WHERE chain=? AND address=?",
        (chain, address),
    ).fetchone()
    dev_id = upsert_dev(connection, chain=chain, address=address, observed_at=timestamp)
    counts = {"devs": 0 if existing_dev else 1, "dev_tokens": 0, "activity": 0, "relations": 0}

    existing_link = connection.execute(
        "SELECT id FROM dev_tokens WHERE dev_id=? AND token_id=? AND role='creator'",
        (dev_id, token_id),
    ).fetchone()
    link_token(connection, dev_id=dev_id, token_id=token_id, observed_at=timestamp)
    counts["dev_tokens"] = 0 if existing_link else 1

    if isinstance(holders_payload, dict):
        holder_rows = holders_payload.get("list") or holders_payload.get("holders") or []
    elif isinstance(holders_payload, list):
        holder_rows = holders_payload
    else:
        holder_rows = []

    dev_row = next((raw for raw in holder_rows if isinstance(raw, dict) and raw.get("address") == address), None)
    if dev_row:
        def integer(value: Any) -> int | None:
            number = _num(value)
            return int(number) if number is not None else None

        cursor = connection.execute(
            """INSERT OR IGNORE INTO dev_activity_snapshots
                (dev_id,token_id,timestamp,token_balance,status,buy_amount_cur,buy_volume_cur,buy_tx_count_cur,
                 sell_amount_cur,sell_volume_cur,sell_tx_count_cur,current_buy_amount,current_sell_amount,
                 current_transfer_in_amount,current_transfer_out_amount,netflow_usd,netflow_amount,realized_profit)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                dev_id, token_id, timestamp,
                _num(dev_row.get("balance", creator.get("creator_token_balance"))),
                dev_row.get("wallet_tag_v2") or creator.get("creator_token_status"),
                _num(dev_row.get("buy_amount_cur")), _num(dev_row.get("buy_volume_cur")), integer(dev_row.get("buy_tx_count_cur")),
                _num(dev_row.get("sell_amount_cur")), _num(dev_row.get("sell_volume_cur")), integer(dev_row.get("sell_tx_count_cur")),
                _num(dev_row.get("current_buy_amount")), _num(dev_row.get("current_sell_amount")),
                _num(dev_row.get("current_transfer_in_amount")), _num(dev_row.get("current_transfer_out_amount")),
                _num(dev_row.get("netflow_usd")), _num(dev_row.get("netflow_amount")), _num(dev_row.get("realized_profit")),
            ),
        )
        if cursor.rowcount:
            counts["activity"] = 1

    from m3m3.storage.repositories import save_wallet_relation

    for raw in holder_rows:
        if not isinstance(raw, dict):
            continue
        target = raw.get("address")
        if not target or target == address:
            continue
        tags = _tags(raw)
        relation_types = sorted({tag for tag in tags if tag in {"dev_team", "bundler", "same_source", "synchronized"}})
        for relation_type in relation_types:
            existing_relation = connection.execute(
                """SELECT 1 FROM wallet_relations
                   WHERE chain=? AND source_wallet=? AND target_wallet=?
                     AND relation_type=? AND token IS ?""",
                (chain, address, target, relation_type, token.get("address")),
            ).fetchone()
            save_wallet_relation(connection, {
                "chain": chain,
                "source_wallet": address,
                "target_wallet": target,
                "relation_type": relation_type,
                "token": token.get("address"),
                "evidence": {"tags": tags, "token_id": token_id},
                "confidence": None,
                "first_seen": timestamp,
                "last_seen": timestamp,
                "source": "gmgn",
            })
            if existing_relation is None:
                counts["relations"] += 1

    return counts


__all__ = [
    "capture_observation",
    "ensure_schema",
    "link_token",
    "record_outcome",
    "relation_evidence",
    "reputation",
    "upsert_dev",
]
