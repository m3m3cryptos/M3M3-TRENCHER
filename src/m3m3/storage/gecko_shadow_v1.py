"""Append-only SQLite store for Gecko Shadow V1."""
from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
import sqlite3
from typing import Any

from m3m3.ingestion.gecko.normalizer import GeckoPoolObservation
from m3m3.storage.sqlite import connect


SCHEMA_VERSION = "gecko-shadow-storage/v1"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS gecko_shadow_v1_raw_evidence (
    raw_hash TEXT PRIMARY KEY,
    canonical_raw_json TEXT NOT NULL,
    raw_reference TEXT NOT NULL,
    schema_version TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gecko_shadow_v1_observations (
    observation_id TEXT PRIMARY KEY,
    raw_hash TEXT NOT NULL REFERENCES gecko_shadow_v1_raw_evidence(raw_hash),
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    view TEXT NOT NULL,
    pool_id TEXT NOT NULL,
    pool_address TEXT NOT NULL,
    pool_name TEXT,
    dex_id TEXT,
    base_token_address TEXT,
    base_token_symbol TEXT,
    base_token_name TEXT,
    quote_token_address TEXT,
    quote_token_symbol TEXT,
    quote_token_name TEXT,
    pool_created_at TEXT,
    base_token_price_usd REAL,
    reserve_usd REAL,
    fdv_usd REAL,
    market_cap_usd REAL,
    volume_m5_usd REAL,
    volume_h1_usd REAL,
    volume_h6_usd REAL,
    volume_h24_usd REAL,
    price_change_m5_pct REAL,
    price_change_h1_pct REAL,
    price_change_h6_pct REAL,
    price_change_h24_pct REAL,
    buys_m5 INTEGER,
    sells_m5 INTEGER,
    buys_h1 INTEGER,
    sells_h1 INTEGER,
    buys_h6 INTEGER,
    sells_h6 INTEGER,
    buys_h24 INTEGER,
    sells_h24 INTEGER,
    observed_at_utc TEXT NOT NULL,
    provider_source TEXT NOT NULL,
    freshness TEXT NOT NULL,
    cache_age_seconds REAL,
    raw_reference TEXT NOT NULL,
    schema_version TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_gecko_shadow_v1_chain_view_time
    ON gecko_shadow_v1_observations(chain, view, observed_at_utc);
CREATE INDEX IF NOT EXISTS idx_gecko_shadow_v1_pool_time
    ON gecko_shadow_v1_observations(chain, pool_address, observed_at_utc);
CREATE INDEX IF NOT EXISTS idx_gecko_shadow_v1_base_token_time
    ON gecko_shadow_v1_observations(chain, base_token_address, observed_at_utc);
"""


def open_gecko_shadow_v1(path: str | Path) -> sqlite3.Connection:
    connection = connect(path)
    connection.executescript(SCHEMA_SQL)
    return connection


def canonical_raw_json(payload: dict[str, Any]) -> str:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def append_gecko_observation(
    connection: sqlite3.Connection,
    observation: GeckoPoolObservation,
    *,
    raw_payload: dict[str, Any],
    provider_source: str,
    freshness: str,
    cache_age_seconds: float | None,
    reuse_validated_fetch: bool = False,
    transfer=None,
) -> bool:
    """Append one observation, treating an exact replay as idempotent.

    The observation identity includes source evidence and observation time.  A
    repeated identity with different durable values is therefore a hard
    contradiction rather than an overwrite.
    """
    raw_json = canonical_raw_json(raw_payload)
    existing = connection.execute(
        """SELECT raw_hash,chain,network,view,pool_id,pool_address,
                  base_token_address,observed_at_utc,raw_reference,schema_version,
                  provider_source,freshness,cache_age_seconds
           FROM gecko_shadow_v1_observations WHERE observation_id=?""",
        (observation.observation_id,),
    ).fetchone()
    expected = (
        observation.raw_hash, observation.chain, observation.network,
        observation.view, observation.pool_id, observation.pool_address,
        observation.base_token_address, observation.observed_at_utc,
        observation.raw_reference, SCHEMA_VERSION,
    )
    if existing is not None:
        if (tuple(existing)[:len(expected)] != expected or (not reuse_validated_fetch and tuple(existing)[len(expected):]
                                                           != (str(provider_source), str(freshness), cache_age_seconds))):
            raise sqlite3.IntegrityError(
                "contradictory Gecko observation identity",
            )
        raw = connection.execute(
            """SELECT canonical_raw_json,schema_version
               FROM gecko_shadow_v1_raw_evidence WHERE raw_hash=?""",
            (observation.raw_hash,),
        ).fetchone()
        if raw is None or tuple(raw) != (raw_json, SCHEMA_VERSION):
            raise sqlite3.IntegrityError("contradictory Gecko raw evidence")
        return False
    inserted = connection.execute(
        """INSERT OR IGNORE INTO gecko_shadow_v1_raw_evidence(
               raw_hash,canonical_raw_json,raw_reference,schema_version
           ) VALUES(?,?,?,?)""",
        (
            observation.raw_hash,
            raw_json,
            observation.raw_reference,
            SCHEMA_VERSION,
        ),
    )
    if transfer is not None and inserted.rowcount:
        transfer.kept += len(raw_json.encode())
    raw = connection.execute(
        """SELECT canonical_raw_json,schema_version
           FROM gecko_shadow_v1_raw_evidence WHERE raw_hash=?""",
        (observation.raw_hash,),
    ).fetchone()
    if raw is None or tuple(raw) != (raw_json, SCHEMA_VERSION):
        raise sqlite3.IntegrityError("contradictory Gecko raw evidence")
    values = observation.to_dict()
    connection.execute(
        """INSERT INTO gecko_shadow_v1_observations(
            observation_id,raw_hash,chain,network,view,pool_id,pool_address,pool_name,dex_id,
            base_token_address,base_token_symbol,base_token_name,
            quote_token_address,quote_token_symbol,quote_token_name,pool_created_at,
            base_token_price_usd,reserve_usd,fdv_usd,market_cap_usd,
            volume_m5_usd,volume_h1_usd,volume_h6_usd,volume_h24_usd,
            price_change_m5_pct,price_change_h1_pct,price_change_h6_pct,price_change_h24_pct,
            buys_m5,sells_m5,buys_h1,sells_h1,buys_h6,sells_h6,buys_h24,sells_h24,
            observed_at_utc,provider_source,freshness,cache_age_seconds,raw_reference,schema_version
        ) VALUES(
            ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
        )""",
        (
            values["observation_id"], observation.raw_hash, observation.chain,
            observation.network, observation.view, observation.pool_id,
            observation.pool_address, observation.pool_name, observation.dex_id,
            observation.base_token_address, observation.base_token_symbol,
            observation.base_token_name, observation.quote_token_address,
            observation.quote_token_symbol, observation.quote_token_name,
            observation.pool_created_at, observation.base_token_price_usd,
            observation.reserve_usd, observation.fdv_usd, observation.market_cap_usd,
            observation.volume_m5_usd, observation.volume_h1_usd,
            observation.volume_h6_usd, observation.volume_h24_usd,
            observation.price_change_m5_pct, observation.price_change_h1_pct,
            observation.price_change_h6_pct, observation.price_change_h24_pct,
            observation.buys_m5, observation.sells_m5, observation.buys_h1,
            observation.sells_h1, observation.buys_h6, observation.sells_h6,
            observation.buys_h24, observation.sells_h24, observation.observed_at_utc,
            str(provider_source), str(freshness), cache_age_seconds,
            observation.raw_reference, SCHEMA_VERSION,
        ),
    )
    return True


def summarize_gecko_shadow_v1(connection: sqlite3.Connection) -> dict[str, Any]:
    total = int(
        connection.execute(
            "SELECT COUNT(*) FROM gecko_shadow_v1_observations"
        ).fetchone()[0]
    )
    by_chain: dict[str, int] = {
        str(row["chain"]): int(row["count"])
        for row in connection.execute(
            "SELECT chain,COUNT(*) AS count FROM gecko_shadow_v1_observations GROUP BY chain"
        )
    }
    by_view: dict[str, dict[str, int]] = defaultdict(dict)
    for row in connection.execute(
        """SELECT chain,view,COUNT(*) AS count
           FROM gecko_shadow_v1_observations
           GROUP BY chain,view"""
    ):
        by_view[str(row["chain"])][str(row["view"])] = int(row["count"])
    counts = connection.execute(
        """SELECT
             COUNT(DISTINCT chain || '|' || pool_address) AS pools,
             COUNT(DISTINCT CASE WHEN base_token_address IS NOT NULL
                   THEN chain || '|' || base_token_address END) AS base_tokens,
             MIN(observed_at_utc) AS first_observed,
             MAX(observed_at_utc) AS last_observed
           FROM gecko_shadow_v1_observations"""
    ).fetchone()

    def covered(column: str) -> dict[str, int | float]:
        count = int(
            connection.execute(
                f"SELECT COUNT(*) FROM gecko_shadow_v1_observations WHERE {column} IS NOT NULL"
            ).fetchone()[0]
        )
        return {
            "value_count": count,
            "missing_count": total - count,
            "coverage_ratio": count / total if total else 0.0,
        }

    return {
        "schema_version": SCHEMA_VERSION,
        "total_observations": total,
        "unique_pools": int(counts["pools"] or 0),
        "unique_base_tokens": int(counts["base_tokens"] or 0),
        "first_observed_at_utc": counts["first_observed"],
        "last_observed_at_utc": counts["last_observed"],
        "by_chain": dict(sorted(by_chain.items())),
        "by_chain_view": {
            chain: dict(sorted(views.items()))
            for chain, views in sorted(by_view.items())
        },
        "coverage": {
            "base_token_address": covered("base_token_address"),
            "base_token_price_usd": covered("base_token_price_usd"),
            "reserve_usd": covered("reserve_usd"),
            "market_cap_usd": covered("market_cap_usd"),
            "volume_h1_usd": covered("volume_h1_usd"),
            "volume_h24_usd": covered("volume_h24_usd"),
        },
    }


__all__ = [
    "SCHEMA_VERSION",
    "append_gecko_observation",
    "canonical_raw_json",
    "open_gecko_shadow_v1",
    "summarize_gecko_shadow_v1",
]
