"""Point-in-time admission facts from durable market observations."""
from __future__ import annotations

from datetime import timedelta
from functools import lru_cache
from hashlib import sha256
import json
from math import isfinite
import sqlite3

from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc


FIELDS = ("liquidity_usd", "volume_1h_usd", "swap_count_24h", "market_cap_usd", "fdv_usd", "pool_age_seconds")
LEGACY_FIELDS = frozenset({"liquidity_usd", "volume_1h_usd", "swap_count_24h"})
SEMANTICS = "gecko-main-observed-pool/v1"
MARKET_STATES = ("launch_curve", "dex")
BASES = {
    "liquidity_usd": "highest USD reserve among fresh observed token pools",
    "market_cap_usd": "GeckoTerminal circulating supply × price",
    "fdv_usd": "GeckoTerminal fully diluted supply × price",
    "pool_age_seconds": "evaluation time minus selected pool creation time",
}
PATHS = {"liquidity_usd": "reserve_in_usd", "market_cap_usd": "market_cap_usd", "fdv_usd": "fdv_usd",
         "pool_age_seconds": "pool_created_at"}
CURVE_VENUES = frozenset({"pump-fun", "meteora-dbc", "raydium-launchlab", "letsbonk-fun", "moonshot", "moonit",
                          "bags-fm", "stonkfun"})
CURVE_BASES = {
    **BASES,
    "liquidity_usd": "GeckoTerminal reported USD reserve of the launch curve",
    "pool_age_seconds": "evaluation time minus observed launch curve creation time",
    "volume_1h_usd": "GeckoTerminal launch curve trade volume in the trailing hour",
    "swap_count_24h": "GeckoTerminal launch curve buys plus sells in the trailing 24 hours",
}
ACTIVITY_PATHS = {"volume_1h_usd": "volume_usd.h1", "swap_count_24h": "transactions.h24"}
DEX_BASES = {
    **BASES,
    "liquidity_usd": "highest USD reserve among fresh observed DEX pools",
    "volume_1h_usd": "GeckoTerminal main DEX pool trade volume in the trailing hour",
    "swap_count_24h": "GeckoTerminal main DEX pool buys plus sells in the trailing 24 hours",
}


def age_stratum(age):
    if age is None or age < 0:
        return None
    for threshold, name in ((900, "0-15m"), (3600, "15-60m"), (21600, "1-6h"), (86400, "6-24h")):
        if age < threshold:
            return name
    return "1-7d" if age <= 604800 else "over-7d"


def cap_band(value):
    return None if value is None else "at-most-100k" if value <= 100000 else "100k-250k" if value <= 250000 else "over-250k"


def number(value):
    if isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if isfinite(value) and value >= 0 else None


def pool_age(created, at):
    if not created:
        return None
    try:
        age = (at - parse_utc(created)).total_seconds()
    except (TypeError, ValueError):
        return None
    return age if age >= 0 else None


@lru_cache(maxsize=128)
def _raw_pools(raw, expected):
    if sha256(raw.encode()).hexdigest() != expected:
        raise ValueError("Invalid Gecko raw evidence digest")
    return {entry["attributes"]["address"]: entry for entry in json.loads(raw)["data"]
            if isinstance(entry, dict) and entry.get("type") == "pool"
            and isinstance(entry.get("attributes"), dict) and entry["attributes"].get("address")}


def _eligible_pools(market, chain, token, at, highwater, stale, pool_address):
    sql = """
        SELECT g.pool_address,g.observation_id,g.raw_hash,g.observed_at_utc,o.ingested_at_utc,
               g.reserve_usd,g.market_cap_usd,g.fdv_usd,g.pool_created_at,o.captured_at_utc,g.pool_id,g.dex_id
        FROM gecko_shadow_v1_observations g
        JOIN shadow_v1_observations o ON o.observation_id=g.observation_id AND o.raw_hash=g.raw_hash
        WHERE g.chain=? AND g.base_token_address=? AND o.address=g.base_token_address AND o.chain=g.chain
          AND o.source_identifier='GECKO:pool' AND o.rowid<=? AND g.observed_at_utc>=? AND g.observed_at_utc<=?
          AND (? IS NULL OR g.pool_address=?)
        ORDER BY g.observed_at_utc DESC,o.rowid DESC
    """
    floor = canonical_utc((at - timedelta(seconds=stale)).isoformat())
    upper = canonical_utc(at.isoformat())
    # Older captures can use second precision. The exact parsed boundary is checked below.
    rows = market.execute(sql, (chain, token, highwater, floor[:19], upper[:19] + "Z", pool_address, pool_address))
    latest = {}
    for row in rows:
        pool, _, _, observed, ingested, _, _, _, _, captured, _, _ = row
        if pool in latest or not all((pool, observed, ingested, captured)):
            continue
        clocks = tuple(map(parse_utc, (observed, captured, ingested)))
        if not clocks[0] <= clocks[1] <= clocks[2] <= at or (at - clocks[0]).total_seconds() > stale:
            continue
        latest[pool] = row
    return latest.values()


def gecko_market_facts(market, chain, token, at, highwater, stale, *, observation_id=None, curve=None,
                       dex_activity=False):
    """Use each pool's latest eligible state and choose one by reserve, with a stable tie break."""
    if not market.execute("SELECT 1 FROM sqlite_master WHERE name='gecko_shadow_v1_observations'").fetchone():
        return {}
    curve_complete = False
    try:
        pool_address = None
        if observation_id is not None:
            anchor = market.execute("""
                SELECT pool_address FROM gecko_shadow_v1_observations
                WHERE observation_id=? AND chain=? AND base_token_address=?
                """, (observation_id, chain, token)).fetchone()
            if anchor is None:
                return {}
            pool_address = anchor[0]
        rows = list(_eligible_pools(market, chain, token, at, highwater, stale, pool_address))
        if curve:
            rows = [row for row in rows if row[-1] in CURVE_VENUES]
        elif (chain == "sol" or curve is False) and observation_id is None:
            rows = [row for row in rows if row[-1] not in CURVE_VENUES]
        if dex_activity:
            rows = [row for row in rows if row[-1]]
        row = min(rows, key=lambda item: (number(item[5]) is None, -(number(item[5]) or 0), item[0]), default=None)
        if row is None:
            return {}
        pool, source_id, raw_hash, observed, ingested, reserve, cap, fdv, created, captured, pool_id, venue = row
        raw = market.execute("SELECT canonical_raw_json FROM shadow_v1_raw_evidence WHERE raw_hash=?", (raw_hash,)).fetchone()
        entry = _raw_pools(raw[0], raw_hash)[pool] if raw else {}
        attributes = entry["attributes"]
        expected = (reserve, cap, fdv, created)
        actual = tuple(number(attributes.get(PATHS[field])) for field in tuple(PATHS)[:3]) + (attributes.get("pool_created_at") or None,)
        relationships = entry.get("relationships") or {}
        base_id = ((relationships.get("base_token") or {}).get("data") or {}).get("id", "")
        raw_venue = ((relationships.get("dex") or {}).get("data") or {}).get("id")
        if entry.get("id") != pool_id or actual != expected or base_id.split("_", 1)[-1] != token or raw_venue != venue:
            return {}
        if curve:
            launchpad = attributes.get("launchpad_details") or {}
            curve_complete = launchpad.get("completed") is True or bool(launchpad.get("migrated_destination_pool_address"))
        if curve or dex_activity:
            windows = attributes.get("volume_usd")
            volume = number(windows.get("h1")) if isinstance(windows, dict) else None
            transactions = attributes.get("transactions")
            activity = transactions.get("h24") if isinstance(transactions, dict) else None
            buys, sells = (number(activity.get(side)) if isinstance(activity, dict) else None for side in ("buys", "sells"))
            swaps = buys + sells if all(value is not None and value.is_integer() for value in (buys, sells)) else None
    except (AttributeError, KeyError, TypeError, ValueError):
        return {}
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return {}
        raise
    values = (reserve, cap if cap and cap > 0 else None, fdv if fdv and fdv > 0 else None, pool_age(created, at))
    paths = PATHS
    bases = CURVE_BASES if curve else DEX_BASES if dex_activity else BASES
    if curve or dex_activity:
        paths = {**PATHS, **ACTIVITY_PATHS}
        values += (volume, swaps)
    if curve_complete:
        values = (None,) * len(paths)
    missing_detail = "LAUNCH_CURVE_COMPLETED" if curve_complete else "FEATURE_UNAVAILABLE"
    return {
        field: {
            "status": "AVAILABLE" if value is not None else "MISSING", "value": value,
            "age_seconds": (at - parse_utc(observed)).total_seconds(), "source_identifier": "GECKO:pool",
            "observation_id": source_id, "raw_hash": raw_hash, "captured_at_utc": captured,
            "ingested_at_utc": ingested, "source_observed_at": observed,
            "source_path": f"$.data[id={pool_id}].attributes.{paths[field]}",
            "detail": None if value is not None else missing_detail, "pool_address": pool,
            "pool_created_at": created, "basis": bases[field],
            "venue": venue,
            **({"reducer": SEMANTICS, "pool_observation_ids": sorted(candidate[1] for candidate in rows)}
               if field == "liquidity_usd" and observation_id is None else {}),
            **({"reducer": "pool-age-at-evaluation/v1"} if field == "pool_age_seconds" else {}),
    } for field, value in zip(paths, values, strict=True)
    }


def gmgn_curve_fdv(market, chain, token, at, highwater, stale, pool_fact, *, include_mode=False):
    """Value the fully diluted supply from an explicitly matched, pre-graduation trenches row."""
    source = "GMGN:market/trenches"
    floor = canonical_utc((at - timedelta(seconds=stale)).isoformat())
    rows = market.execute("""
        SELECT o.observation_id,o.raw_hash,o.provider_observed_at,o.captured_at_utc,o.ingested_at_utc,r.canonical_raw_json
        FROM shadow_v1_observations o JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
        WHERE o.chain=? AND o.address=? AND o.source_identifier=? AND o.rowid<=? AND o.captured_at_utc>=?
        ORDER BY o.captured_at_utc DESC,o.rowid DESC
        """, (chain, token, source, highwater, floor[:19]))
    for observation, digest, provider_at, captured, ingested, raw in rows:
        try:
            observed = provider_at or captured
            clocks = tuple(map(parse_utc, (observed, captured, ingested)))
            age = (at - clocks[0]).total_seconds()
            if not clocks[0] <= clocks[1] <= clocks[2] <= at or age > stale or sha256(raw.encode()).hexdigest() != digest:
                continue
            payload = json.loads(raw)
            if payload.get("address") != token or payload.get("pool_address") != pool_fact["pool_address"]:
                continue
            platform = payload.get("launchpad_platform")
            if payload.get("launchpad") not in ("Pump.fun", "pump") or platform != "Pump.fun":
                unsupported = dict(pool_fact, status="MISSING", value=None, detail="GMGN_LAUNCH_PLATFORM_UNSUPPORTED")
                if (include_mode and pool_fact["venue"] == "pump-fun" and platform == "pump_mayhem"
                        and type(payload.get("launchpad_status")) is int and payload["launchpad_status"] == 0
                        and payload.get("_gmgn_category") in ("new_creation", "near_completion")
                        and not payload.get("migrated_pool")):
                    unsupported.update(curve_mode="mayhem", curve_mode_evidence={
                        "source_identifier": source, "observation_id": observation, "raw_hash": digest,
                        "source_path": "$.launchpad_platform", "source_observed_at": observed,
                        "ingested_at_utc": ingested,
                    })
                return unsupported
            if (type(payload.get("launchpad_status")) is not int
                    or payload["launchpad_status"] != 0
                    or payload.get("_gmgn_category") not in ("new_creation", "near_completion")
                    or payload.get("migrated_pool")):
                return None
            price, supply = (number(payload.get(field)) for field in ("price", "total_supply"))
            value = number(price * supply) if price and supply else None
        except (AttributeError, TypeError, ValueError):
            continue
        if value is not None and value > 0:
            return dict(
                status="AVAILABLE", value=value, age_seconds=age, source_identifier=source,
                observation_id=observation, raw_hash=digest, captured_at_utc=captured, ingested_at_utc=ingested,
                source_observed_at=observed, source_path=["$.price", "$.total_supply"], detail=None,
                basis="GMGN launch curve price × reported total supply",
                reducer="gmgn-curve-price-times-total-supply/v1",
                pool_address=pool_fact["pool_address"], venue=pool_fact["venue"],
                curve_observation_id=pool_fact["observation_id"],
                inputs={"price_usd": price, "total_supply": supply},
            )
        return None
    return None


def gecko_admission_anchor(market, snapshot, highwater, at, *, verify_raw=False):
    """Identify the observed venue, preferring the fused price anchor over activity."""
    if not market.execute("SELECT 1 FROM sqlite_master WHERE name='gecko_shadow_v1_observations'").fetchone():
        return None
    for field in ("price_usd", "volume_1h_usd", "swap_count_24h"):
        feature = snapshot.features.get(field)
        if feature is None or feature.source_identifier != "GECKO:pool" or not feature.source_observation_id:
            continue
        if feature.source_observation_id not in snapshot.provenance.contributing_observation_ids:
            continue
        row = market.execute("""
            SELECT g.dex_id,g.observed_at_utc,o.captured_at_utc,o.ingested_at_utc,g.pool_address,g.pool_id,g.raw_hash
            FROM gecko_shadow_v1_observations g JOIN shadow_v1_observations o USING(observation_id)
            WHERE g.observation_id=? AND o.rowid<=? AND g.raw_hash=o.raw_hash
              AND o.chain=g.chain AND o.address=g.base_token_address
              AND o.source_identifier='GECKO:pool' AND g.chain=? AND g.base_token_address=?
            """, (feature.source_observation_id, highwater, snapshot.identity.chain, snapshot.identity.address)).fetchone()
        if row and all(row[:4]):
            venue, observed_at, captured_at, ingested_at, pool, pool_id, raw_hash = row
            try:
                observed, captured, ingested = map(parse_utc, row[1:4])
                if not observed <= captured <= ingested <= at:
                    continue
                if verify_raw:
                    raw = market.execute("SELECT canonical_raw_json FROM shadow_v1_raw_evidence WHERE raw_hash=?",
                                         (raw_hash,)).fetchone()
                    if raw is None:
                        continue
                    entry = _raw_pools(raw[0], raw_hash)[pool]
                    relationships = entry["relationships"]
                    if (entry["id"] != pool_id or relationships["dex"]["data"]["id"] != venue
                            or relationships["base_token"]["data"]["id"].split("_", 1)[-1] != snapshot.identity.address):
                        continue
            except (AttributeError, KeyError, TypeError, ValueError):
                continue
            return {
                "venue": venue, "pool_address": pool, "snapshot_field": field,
                "source_identifier": "GECKO:pool", "observation_id": feature.source_observation_id,
                "raw_hash": raw_hash, "source_observed_at": observed_at, "captured_at_utc": captured_at,
                "ingested_at_utc": ingested_at, "source_path": f"$.data[id={pool_id}].relationships.dex.data.id",
            }
    return None


def known_curve_anchor(market, observation_id, highwater):
    if observation_id is None or not market.execute(
        "SELECT 1 FROM sqlite_master WHERE name='gecko_shadow_v1_observations'"
    ).fetchone():
        return False
    row = market.execute("""
        SELECT g.dex_id FROM gecko_shadow_v1_observations g JOIN shadow_v1_observations o USING(observation_id)
        WHERE g.observation_id=? AND o.rowid<=? AND g.raw_hash=o.raw_hash
        """, (observation_id, highwater)).fetchone()
    return bool(row and row[0] in CURVE_VENUES)
