"""Outstanding mint supply valuation for an anchored Solana launch curve."""
from datetime import timedelta
from decimal import Decimal

from m3m3.campaign.admission_market_v1 import _raw_pools, number
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc

SOURCE = "solana_rpc:getTokenSupply:confirmed"
SUPPLY_BASIS = "on-chain outstanding mint supply"
VALUATION_BASIS = "curve_price_x_outstanding_supply"
# Supply uses the shorter of this cap and the profile TTL. Price uses the profile TTL.
# With the pilot's 120-second TTL, either observation can precede the other by up to 120 seconds.
MAX_AGE_SECONDS = 120


def supply_highwater(db):
    return db.execute("SELECT COALESCE(MAX(rowid),0) FROM mint_supply").fetchone()[0]


def curve_outstanding_valuation(market, register, token, at, stale, anchor, provider_fact, highwater):
    """Use the exact curve anchor and an independently pinned register prefix."""
    fact = dict(provider_fact, basis=VALUATION_BASIS, status="MISSING", value=None,
                provider_fallback_detail=provider_fact["detail"])
    if not anchor or anchor["pool_address"] != provider_fact["pool_address"]:
        return dict(fact, detail="CURVE_PRICE_ANCHOR_UNAVAILABLE")
    try:
        age = (at - parse_utc(anchor["source_observed_at"])).total_seconds()
        if not 0 <= age <= stale:
            return dict(fact, detail="CURVE_PRICE_STALE")
        raw = market.execute("SELECT canonical_raw_json FROM shadow_v1_raw_evidence WHERE raw_hash=?",
                             (anchor["raw_hash"],)).fetchone()
        entry = _raw_pools(raw[0], anchor["raw_hash"])[anchor["pool_address"]]
        attributes = entry["attributes"]
        details = attributes.get("launchpad_details") or {}
        if details.get("completed") is True or details.get("migrated_destination_pool_address"):
            return dict(fact, detail="LAUNCH_CURVE_COMPLETED")
        price = number(attributes.get("base_token_price_usd"))
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return dict(fact, detail="CURVE_PRICE_ANCHOR_INVALID")
    if not price:
        return dict(fact, detail="CURVE_PRICE_UNAVAILABLE")
    path = f"$.data[id={entry['id']}].attributes.base_token_price_usd"
    fact.update({key: anchor[key] for key in ("source_identifier", "observation_id", "raw_hash",
                                             "captured_at_utc", "ingested_at_utc", "source_observed_at")})
    fact.update(age_seconds=age, source_path=path, curve_program=anchor["venue"],
                curve_mode=provider_fact.get("curve_mode", "UNKNOWN"),
                inputs={"price_usd": price})

    upper = canonical_utc(at.isoformat())
    row = register.execute("""
        SELECT rowid,observation_id,observed_at,available_at,slot,raw_amount,decimals,source,supply_basis,content_digest
        FROM mint_supply WHERE token=? AND rowid<=? AND available_at<=?
        ORDER BY observed_at DESC,slot DESC,rowid DESC LIMIT 1
        """, (token, highwater, upper)).fetchone()
    if row is None:
        return dict(fact, detail="MINT_SUPPLY_UNAVAILABLE_AT_CUTOFF")
    seq, observation, observed, available, slot, amount, decimals, source, basis, digest = row
    try:
        if (not parse_utc(observed) <= parse_utc(available) <= at
                or source != SOURCE or basis != SUPPLY_BASIS or not observation
                or type(slot) is not int or slot <= 0 or type(decimals) is not int or not 0 <= decimals <= 255
                or not isinstance(amount, str) or not amount.isascii() or not amount.isdecimal()
                or len(amount) > 20 or not 0 < int(amount) < (1 << 64)
                or canonical_digest([source, token, slot, amount, decimals]) != digest):
            return dict(fact, detail="MINT_SUPPLY_INVALID")
    except (TypeError, ValueError):
        return dict(fact, detail="MINT_SUPPLY_INVALID")
    if parse_utc(observed) < at - timedelta(seconds=min(stale, MAX_AGE_SECONDS)):
        return dict(fact, detail="MINT_SUPPLY_STALE")
    value = number(Decimal(str(price)) * Decimal(amount).scaleb(-decimals))
    if not value:
        return dict(fact, detail="CURVE_OUTSTANDING_VALUATION_INVALID")
    return dict(fact, status="AVAILABLE", value=value, detail=None, supply={
        "source_identifier": source, "observation_id": observation, "observed_at_utc": observed,
        "available_at_utc": available, "slot": slot, "raw_amount": amount, "decimals": decimals,
        "basis": basis, "content_digest": digest, "register_sequence": seq, "mint": token,
    })
