"""Point-in-time evidence for the close report's terminal liquidity outcome."""
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from http.client import HTTPException, IncompleteRead
import json
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

from m3m3.campaign.admission_market_v1 import CURVE_VENUES
from m3m3.campaign.outcome_reference_v1 import MAX_RESPONSE_BYTES, _finite
from m3m3.decision.signal_contract_v1 import canonical_utc
from m3m3.ingestion.gecko.client import BASE_URL


SOURCE = "GECKOTERMINAL:solana/tokens/{mint}/pools?page=1"
MAX_LOOKUPS_PER_HOUR = 4
PRIORITIZED_LOOKUPS_PER_HOUR = 60
PAGE_SIZE = 20
VERIFIED = "LIQUIDITY_LOSS_VERIFIED"
UNVERIFIED = "ZERO_LIQUIDITY_UNVERIFIED_ALTERNATIVE_POOL"
ALTERNATIVE = "ZERO_LIQUIDITY_ALTERNATIVE_POOL_FOUND"
SCHEMA = """
CREATE TABLE IF NOT EXISTS reference_liquidity_lookups_v1 (
    id INTEGER PRIMARY KEY, token TEXT NOT NULL, pool TEXT NOT NULL, started_at TEXT NOT NULL,
    observed_at TEXT, raw TEXT, digest TEXT, error TEXT, http_code INTEGER,
    kind TEXT NOT NULL, point TEXT NOT NULL, zero_request_id INTEGER NOT NULL,
    slot_id INTEGER NOT NULL UNIQUE REFERENCES reference_slots_v2(id),
    UNIQUE(kind,token,point,zero_request_id)
);
CREATE INDEX IF NOT EXISTS reference_liquidity_lookup_time ON reference_liquidity_lookups_v1(started_at);
CREATE INDEX IF NOT EXISTS reference_liquidity_lookup_mint ON reference_liquidity_lookups_v1(token,pool,observed_at);
CREATE INDEX IF NOT EXISTS reference_zero_attempt ON attempts(observed_at) WHERE reason='ZERO_LIQUIDITY';
"""


def fetch_token_pools(token, *, transfer=None):
    endpoint = f"{BASE_URL}/networks/solana/tokens/{quote(token, safe='')}/pools?page=1"
    request = Request(endpoint, headers={"Accept": "application/json;version=20230203"})
    try:
        with urlopen(request, timeout=8) as response:
            raw = response.read(MAX_RESPONSE_BYTES + 1)
            if transfer is not None:
                transfer.received = len(raw)
            code = response.status
        if len(raw) > MAX_RESPONSE_BYTES:
            return None, "RESPONSE_SIZE_LIMIT", code
        return raw.decode("utf-8"), None, code
    except HTTPError as exc:
        return None, "HTTP_ERROR", exc.code
    except (TimeoutError, URLError, OSError, HTTPException, UnicodeError) as exc:
        if transfer is not None and isinstance(exc, IncompleteRead):
            transfer.received = len(exc.partial)
        return None, "PROVIDER_ERROR", None


def token_pool_verdict(raw, token, anchor):
    """A full page or ambiguous reserve cannot rule out a liquid pool."""
    try:
        payload = json.loads(raw)
        pools = payload["data"]
        if not isinstance(pools, list):
            return UNVERIFIED
        reserves = {}
        complete = len(pools) < PAGE_SIZE and not (payload.get("links") or {}).get("next")
        for item in pools:
            attributes = item["attributes"]
            address = attributes["address"]
            assets = item["relationships"]
            identities = {(assets.get(f"{side}_token", {}).get("data") or {}).get("id")
                          for side in ("base", "quote")}
            if (item.get("type") != "pool" or not isinstance(address, str) or not address
                    or item.get("id") != f"solana_{address}" or f"solana_{token}" not in identities):
                complete = False
                continue
            raw_reserve = attributes.get("reserve_in_usd")
            reserve = _finite(raw_reserve, reject_bool=True)
            if address != anchor and reserve is not None and reserve > 0:
                return ALTERNATIVE
            if address in reserves or reserve != 0:
                complete = False
            reserves[address] = reserve
        if complete and reserves.get(anchor) == 0:
            return VERIFIED
    except (AttributeError, KeyError, TypeError, ValueError):
        pass
    return UNVERIFIED


def zero_payload_valid(token, pool, side, raw, digest, error, code, request_pools):
    if not raw or error or (code is not None and code != 200) or sha256(raw.encode()).hexdigest() != digest:
        return False
    try:
        values = json.loads(raw)[pool]
        reserve = values.get("reserve_in_usd")
        return (pool in json.loads(request_pools) and values.get("address") in (pool, None)
                and values["assets"].get(side) == f"solana_{token}"
                and _finite(reserve, reject_bool=True) == 0)
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def latest_attempt_is_anchored_zero(db, row, now):
    kind, token, point, due, expires, pool, side, _ = row
    latest = db.execute("""
        SELECT a.reason,s.data_json,s.digest,s.error,s.http_code,r.pools_json
        FROM attempts a JOIN requests r ON r.id=a.request_id JOIN responses s ON s.request_id=a.request_id
        WHERE (a.kind,a.token,a.point)=(?,?,?) AND r.started_at>=? AND r.started_at<?
          AND s.observed_at=a.observed_at AND r.started_at<=s.observed_at AND s.observed_at>?
          AND s.observed_at<=s.available_at AND s.available_at<=? AND s.available_at<?
        ORDER BY a.request_id DESC LIMIT 1
        """, (kind, token, point, due, now, due, now, expires)).fetchone()
    return latest is not None and latest[0] == "ZERO_LIQUIDITY" and zero_payload_valid(token, pool, side, *latest[1:])


def lookup_target(db, live_rows, now, sample_kind, *, sample_allowed, cutoff, finish_before=None):
    """Pick an unserved exit point with a verifiable zero already available."""
    live = {row[:3]: row[3] for row in live_rows if row[2].startswith("exit_")
            and (row[0] == "admitted" or (sample_allowed and row[0] == sample_kind))}
    if not live:
        return None
    # Prioritized replay must exclude zero evidence made by the price request
    # being replayed, even when its start and response timestamps coincide.
    start_comparison = "<=" if finish_before is None else "<"
    candidates = db.execute(f"""
        SELECT a.kind,a.token,a.point,a.request_id,c.pool,c.side,p.expires,
               s.data_json,s.digest,s.error,s.http_code,r.pools_json
        FROM attempts a JOIN points p USING(kind,token,point) JOIN cohorts c USING(kind,token)
        JOIN requests r ON r.id=a.request_id JOIN responses s ON s.request_id=a.request_id
        WHERE (a.kind='admitted' OR (? AND a.kind=?)) AND a.point GLOB 'exit_*' AND a.reason='ZERO_LIQUIDITY'
          AND a.observed_at>? AND p.expires>? AND p.due<=r.started_at
          AND p.due<a.observed_at AND r.started_at<=a.observed_at
          AND a.observed_at=s.observed_at AND a.observed_at<=s.available_at AND s.available_at<=?
          AND r.started_at{start_comparison}?
          AND NOT EXISTS (SELECT 1 FROM reference_liquidity_lookups_v1 l
              WHERE (l.kind,l.token,l.point)=(a.kind,a.token,a.point) AND l.started_at<?)
        ORDER BY a.kind, p.expires, a.observed_at DESC, a.token, a.point, a.request_id DESC
        """, (sample_allowed, sample_kind, min(live.values()), now, now, now, now))
    for kind, token, point, request, pool, side, expires, raw, digest, error, code, request_pools in candidates:
        expires = min(expires, cutoff) if cutoff else expires
        if finish_before is not None and expires <= finish_before:
            continue
        if (kind, token, point) in live and zero_payload_valid(token, pool, side, raw, digest, error, code, request_pools):
            return kind, token, point, request, pool, expires
    return None


UNCERTAIN = "MIGRATION_OR_POOL_DISCOVERY_UNCERTAIN"


@dataclass(frozen=True)
class VerifiedPoolInventory:
    """Independent, already verified all-venue state at the lookup instant.

    Scheduler v2 has no such source. Never construct this from provider JSON,
    an empty page, elapsed time, or a later reserve.
    """
    token: str
    observed_at: str
    indexed_through: str
    migration_state: str
    zero_reserve_pools: frozenset[str]
    evidence_digest: str


def pool_observation(raw, token, anchor, observed_at, *, inventory=None):
    """Assess one digest-checked in-window lookup. Page one cannot attest completeness."""
    result = {"scope": "INCOMPLETE", "alternatives": [], "economic_status": "UNKNOWN",
              "reason": UNCERTAIN, "migration_state": "UNRESOLVED"}
    try:
        observed_at = canonical_utc(observed_at)
        payload = json.loads(raw, parse_float=Decimal)
        pools = payload["data"]
        if not isinstance(pools, list) or len(pools) > PAGE_SIZE:
            return result
        more = bool((payload.get("links") or {}).get("next")) or len(pools) == PAGE_SIZE
        result["scope"] = "MORE_PAGES_POSSIBLE" if more else "INDEXED_PAGE_ONLY" if pools else "NO_INDEXED_POOLS"
        seen = set()
        all_zero = True
        ambiguous = set()
        for item in pools:
            try:
                attrs, rel = item["attributes"], item["relationships"]
                address = attrs["address"]
                sides = [rel[side + "_token"]["data"]["id"] for side in ("base", "quote")]
                venue = rel["dex"]["data"]["id"]
                created = canonical_utc(attrs["pool_created_at"])
                if (item.get("type") != "pool" or not isinstance(address, str) or not address
                        or item.get("id") != f"solana_{address}"
                        or sides.count(f"solana_{token}") != 1
                        or not all(isinstance(s, str) and s.startswith("solana_") and s[7:] for s in sides)
                        or not isinstance(venue, str) or not venue or created > observed_at):
                    raise ValueError("ambiguous pool identity or time")
                if address in seen:
                    ambiguous.add(address)
                    raise ValueError("duplicate pool identity")
                seen.add(address)
                reserve = attrs.get("reserve_in_usd")
                value = Decimal(str(reserve))
                if not value.is_finite() or value < 0:
                    raise ValueError("ambiguous reserve")
                all_zero &= value == 0
                if address == anchor:
                    result["anchor_venue"] = venue
                    result["curve"] = venue in CURVE_VENUES
                    if value > 0:
                        result["funded_anchor_created_at"] = created
                elif value > 0:
                    result["alternatives"].append({"pool": address, "venue": venue, "created_at": created})
            except (AttributeError, KeyError, TypeError, ValueError, InvalidOperation, OverflowError):
                # An incomplete inventory cannot prove loss. Independent, unambiguous
                # funded pools on that page still provide positive observations.
                result["scope"] = "INCOMPLETE"
                all_zero = False
        result["alternatives"] = [row for row in result["alternatives"] if row["pool"] not in ambiguous]
        if anchor in ambiguous:
            result.pop("funded_anchor_created_at", None)
        if result["alternatives"]:
            result.update(economic_status=ALTERNATIVE, reason=ALTERNATIVE)
        elif (inventory is not None and inventory.token == token and inventory.observed_at == observed_at
              and inventory.indexed_through == observed_at and len(inventory.evidence_digest) == 64
              and all(c in "0123456789abcdef" for c in inventory.evidence_digest)):
            result.update(migration_state=inventory.migration_state, inventory_digest=inventory.evidence_digest)
            if (not more and all_zero and anchor in seen and inventory.migration_state == "RULED_OUT"
                    and inventory.zero_reserve_pools == seen):
                result.update(economic_status=VERIFIED, reason="ALL_VENUE_ZERO_CONFIRMED")
    except (AttributeError, KeyError, TypeError, ValueError, InvalidOperation):
        result.update(scope="INCOMPLETE", alternatives=[])
    return result
