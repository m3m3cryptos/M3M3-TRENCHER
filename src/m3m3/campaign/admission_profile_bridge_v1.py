"""Frozen v0 profiles and point-in-time admission for campaign intake."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
import json
import math
from types import MappingProxyType
from typing import Any

from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.fusion.v1 import field_digest
from m3m3.campaign.admission_market_v1 import (
    BASES, CURVE_BASES, CURVE_VENUES, DEX_BASES, FIELDS, LEGACY_FIELDS, SEMANTICS, gecko_admission_anchor,
    gecko_market_facts, gmgn_curve_fdv, known_curve_anchor,
)
from m3m3.campaign.curve_supply_v1 import curve_outstanding_valuation


CONTRACT_KEY = "admission_profiles"
SUPPORTED_FIELDS = frozenset(FIELDS)
MARKET_FIELDS = SUPPORTED_FIELDS - LEGACY_FIELDS
CHAIN_NAMESPACES = {
    "solana": ("sol", "solana", "solana:mainnet"),
    "robinhood": ("robinhood", "robinhood:mainnet"),
}


@dataclass(frozen=True)
class AdmissionRuleV1:
    field: str
    minimum: float | None
    maximum: float | None
    missing_policy: str
    ttl: int


@dataclass(frozen=True)
class FrozenAdmissionV1:
    chain: str
    digest: str
    stale_seconds: int
    rules: tuple[AdmissionRuleV1, ...]
    material_change_bps: float | None = None
    main_pool_liquidity: bool = False
    launch_curve_policy: str | None = None
    state_rules: Mapping[str, tuple[AdmissionRuleV1, ...]] | None = None


def _enabled_rules(rows):
    return tuple(
        AdmissionRuleV1(row["field"], row["min"], row["max"], row["missing_policy"], row.get("pending_ttl_seconds", 0))
        for row in rows if row["enabled"]
    )


def frozen_admission_v1(records: Any, *, legacy_contract: bool = False) -> dict[str, FrozenAdmissionV1]:
    from m3m3.dashboard.admission_profiles_v1 import (
        CHAINS, AdmissionProfileError, profile_digest, validate_profile,
    )

    if not isinstance(records, dict) or not records or not records.keys() <= set(CHAINS):
        raise AdmissionProfileError("Invalid frozen admission chain map")
    result = {}
    for chain, record in records.items():
        if (
            not isinstance(record, dict)
            or set(record) - {"material_change_bps", "market_fields"} != {"chain", "digest", "profile"}
            or record["chain"] != chain
        ):
            raise AdmissionProfileError(f"Invalid frozen admission record for {chain}")
        threshold = record.get("material_change_bps")
        if "material_change_bps" in record and (
            type(threshold) not in (int, float) or not _number(threshold)
        ):
            raise AdmissionProfileError(f"Material change threshold must be finite and positive for {chain}")
        profile = record["profile"]
        validate_profile(profile, legacy_fields=legacy_contract and "market_fields" not in record)
        semantics = record.get("market_fields")
        if "market_fields" in record and (semantics != SEMANTICS or chain != "solana"):
            raise AdmissionProfileError(f"Invalid market field semantics for {chain}")
        if profile_digest(profile) != record["digest"]:
            raise AdmissionProfileError(f"Frozen admission digest mismatch for {chain}")
        config = profile["chains"][chain]
        rules = _enabled_rules(config["filters"])
        for rule in rules:
            if rule.field not in SUPPORTED_FIELDS:
                raise AdmissionProfileError(f"Unsupported enabled admission field for {chain}: {rule.field}")
        state_rules = config.get("state_rules")
        by_state = None if state_rules is None else MappingProxyType({
            state: _enabled_rules(rows) for state, rows in state_rules.items()
        })
        result[chain] = FrozenAdmissionV1(
            chain, record["digest"], config["stale_max_age_seconds"], rules, threshold, semantics == SEMANTICS,
            config.get("launch_curve_policy"), by_state,
        )
    return result


def observation_highwater_v1(market) -> int:
    return market.execute("SELECT COALESCE(MAX(rowid),0) FROM shadow_v1_observations").fetchone()[0]


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        value = float(value)
    except (ValueError, OverflowError):
        return None
    return value if math.isfinite(value) and value >= 0 else None


def _empty_evidence():
    return {
        "status": "MISSING", "value": None, "age_seconds": None,
        "source_identifier": None, "observation_id": None, "raw_hash": None,
        "captured_at_utc": None, "ingested_at_utc": None, "source_observed_at": None,
        "source_path": None,
    }


def _missing_pool_field(field, bases=BASES):
    return dict(_empty_evidence(), detail="GECKO_POOL_FACT_UNAVAILABLE", basis=bases[field])


def _field_evidence(market, snapshot, rule, *, at, highwater, stale_seconds, legacy_receipt):
    feature = snapshot.features.get(rule.field)
    evidence = _empty_evidence()
    if feature is None:
        return dict(evidence, detail="FEATURE_ABSENT")
    evidence.update(
        source_identifier=feature.source_identifier, observation_id=feature.source_observation_id,
        source_observed_at=feature.source_observed_at, source_path=feature.source_path,
    )
    if feature.source_observation_id is None:
        return dict(evidence, detail="OBSERVATION_UNBOUND")
    row = market.execute(
        """SELECT o.chain,o.address,o.source_identifier,o.captured_at_utc,o.ingested_at_utc,o.raw_hash,
                  f.value_json,f.availability,f.source_path,f.observed_at,r.canonical_raw_json
           FROM shadow_v1_observations o
           LEFT JOIN shadow_v1_feature_values f
               ON f.observation_id=o.observation_id AND f.canonical_name=?
           LEFT JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
           WHERE o.observation_id=? AND o.rowid<=?""",
        (rule.field, feature.source_observation_id, highwater),
    ).fetchone()
    if row is None:
        return dict(evidence, detail="OBSERVATION_ABSENT")
    chain, token, source, captured, ingested, raw_hash, value_json, availability, path, observed, raw = row
    evidence.update(captured_at_utc=captured, ingested_at_utc=ingested, raw_hash=raw_hash)
    try:
        captured_at = parse_utc(captured)
        ingested_at = parse_utc(ingested)
        observed_at = parse_utc(observed or captured)
        normalized_value = _number(json.loads(value_json)) if value_json is not None else None
    except ValueError:
        return dict(evidence, detail="CONTRADICTORY_PROVENANCE")
    if max(captured_at, ingested_at, observed_at) > at:
        return dict(evidence, detail="AFTER_SNAPSHOT_BOUNDARY")
    age = (at - (captured_at if legacy_receipt else observed_at)).total_seconds()
    evidence["age_seconds"] = age
    if feature.availability.value != "VALUE":
        return dict(evidence, detail="FEATURE_UNAVAILABLE")
    source_digest = None if legacy_receipt else feature.source_digest
    recorded_age = age if legacy_receipt else (
        parse_utc(snapshot.time.fused_at_utc) - (observed_at if source_digest else captured_at)
    ).total_seconds()
    value = _number(feature.value)
    if (
        value is None or availability != "VALUE" or value_json is None
        or value != normalized_value
        or chain != snapshot.identity.chain or token != snapshot.identity.address
        or source != feature.source_identifier or path != feature.source_path
        or feature.source_observed_at is None or parse_utc(feature.source_observed_at) != observed_at
        or feature.source_observation_id not in snapshot.provenance.contributing_observation_ids
        or recorded_age != feature.age_seconds or raw is None or sha256(raw.encode("utf-8")).hexdigest() != raw_hash
        or (source_digest is not None and field_digest(feature.as_observation_value()) != source_digest)
    ):
        return dict(evidence, detail="CONTRADICTORY_PROVENANCE")
    status = "STALE" if age > stale_seconds else "AVAILABLE"
    return dict(evidence, status=status, value=value, detail=None)


def snapshot_admission_v1(config, market, snapshot, prior, *, highwater, evaluated_at_utc=None, legacy_receipt=False,
                          supply_register=None, mint_supply_highwater=None):
    """Evaluate enabled rules in profile order and track missing episodes within a market state."""
    at_text = snapshot.time.fused_at_utc
    selection_highwater = highwater
    if not legacy_receipt:
        if snapshot.time.available_at_utc is not None:
            at_text = evaluated_at_utc or snapshot.time.available_at_utc
        if snapshot.time.source_highwater is not None:
            selection_highwater = min(highwater, snapshot.time.source_highwater)
    at = parse_utc(at_text)
    rules = []
    failures = []
    include_curve = config.launch_curve_policy == "include"
    main_pool = config.main_pool_liquidity or config.launch_curve_policy is not None
    state_rules = config.state_rules
    per_state = state_rules is not None
    pool_bases = DEX_BASES if per_state else BASES
    pool_fields = pool_bases.keys() if main_pool else MARKET_FIELDS
    facts = {}
    curve = False
    venue = None
    venue_anchor = None
    state_evidence = None
    if config.launch_curve_policy is not None:
        state_evidence = gecko_admission_anchor(market, snapshot, selection_highwater, at,
                                                verify_raw=per_state or supply_register is not None)
        if state_evidence:
            venue_anchor, venue = state_evidence["observation_id"], state_evidence["venue"]
    market_state = "launch_curve" if venue in CURVE_VENUES else "dex" if venue else "unknown"
    active_rules = state_rules.get(market_state, ()) if state_rules is not None else config.rules
    missing = {}
    if prior is not None and (not per_state or prior.get("market_state") == market_state):
        missing = dict(prior["missing_since"])
    if include_curve and venue in CURVE_VENUES:
        facts = gecko_market_facts(
            market, snapshot.identity.chain, snapshot.identity.address, at, selection_highwater,
            config.stale_seconds, observation_id=venue_anchor, curve=True,
        )
        if facts and facts["fdv_usd"]["detail"] == "FEATURE_UNAVAILABLE":
            fdv = gmgn_curve_fdv(market, snapshot.identity.chain, snapshot.identity.address, at,
                                 selection_highwater, config.stale_seconds, facts["fdv_usd"],
                                 include_mode=supply_register is not None)
            if fdv is not None:
                facts["fdv_usd"] = fdv
            if (supply_register is not None and config.chain == "solana"
                    and facts["fdv_usd"]["status"] == "MISSING" and any(rule.field == "fdv_usd" for rule in active_rules)):
                facts["fdv_usd"] = curve_outstanding_valuation(
                    market, supply_register, snapshot.identity.address, at, config.stale_seconds,
                    state_evidence, facts["fdv_usd"], mint_supply_highwater,
                )
        facts = {field: facts.get(field) or _missing_pool_field(field, CURVE_BASES) for field in sorted(CURVE_BASES)}
    elif (main_pool and (not per_state or market_state == "dex")) or any(rule.field in pool_fields for rule in active_rules):
        anchor = snapshot.features.get("price_usd")
        if main_pool or (anchor is not None and anchor.source_identifier == "GECKO:pool"
                         and anchor.source_observation_id is not None):
            facts = gecko_market_facts(
                market, snapshot.identity.chain, snapshot.identity.address, at, selection_highwater,
                config.stale_seconds, observation_id=None if main_pool else anchor.source_observation_id,
                curve=None if config.launch_curve_policy is None else False, dex_activity=per_state,
            )
        if main_pool and not include_curve:
            pool_inputs = {
                feature.source_observation_id for field in ("price_usd", "volume_1h_usd", "swap_count_24h")
                if (feature := snapshot.features.get(field)) is not None and feature.source_identifier == "GECKO:pool"
            }
            curve = any(known_curve_anchor(market, observation, selection_highwater) for observation in pool_inputs)
        if venue is None and facts and config.launch_curve_policy is not None:
            venue = facts["liquidity_usd"]["venue"]
            venue_anchor = facts["liquidity_usd"]["observation_id"]
        facts = {field: facts.get(field) or _missing_pool_field(field, pool_bases) for field in sorted(pool_fields)}
    for index, rule in enumerate(active_rules, 1):
        evidence = facts.get(rule.field)
        if evidence is None:
            evidence = _field_evidence(
                market, snapshot, rule, at=at, highwater=selection_highwater, stale_seconds=config.stale_seconds,
                legacy_receipt=legacy_receipt,
            )
        limit = None
        if evidence["status"] != "AVAILABLE":
            first = missing.setdefault(rule.field, at_text)
            if rule.missing_policy == "pass":
                reason = "MISSING_PASS"
            elif rule.missing_policy == "pending" and (at - parse_utc(first)).total_seconds() < rule.ttl:
                reason = "PENDING"
            else:
                reason = "MISSING"
        else:
            missing.pop(rule.field, None)
            first = None
            value = evidence["value"]
            reason = "IN_RANGE"
            if rule.minimum is not None and value < rule.minimum:
                reason, limit = "BELOW_MIN", rule.minimum
            if rule.maximum is not None and value > rule.maximum:
                reason, limit = "ABOVE_MAX", rule.maximum
        if reason not in {"IN_RANGE", "MISSING_PASS"}:
            failures.append((reason, index))
        rules.append({
            "field": rule.field, "reason": reason, "limit": limit, "evidence": evidence,
            "missing_policy": rule.missing_policy, "first_missing_at_utc": first, "pending_ttl_seconds": rule.ttl,
        })
    failures.sort(key=lambda failure: failure[0] == "PENDING")
    reason, primary = failures[0] if failures else ("RULES_SATISFIED", None)
    if not failures and missing:
        reason = "ADMITTED_BY_MISSING_POLICY"
    state = "ADMITTED" if not failures else "PENDING" if reason == "PENDING" else "FILTERED"
    if curve:
        state, reason, primary = "FILTERED", "LAUNCH_CURVE_OUTSIDE_DEX_COHORT", None
    if per_state:
        if market_state == "unknown":
            state, reason, primary = "FILTERED", "MARKET_STATE_UNRESOLVED", None
        elif market_state == "launch_curve" and facts["liquidity_usd"]["detail"] == "LAUNCH_CURVE_COMPLETED":
            state, reason, primary = "FILTERED", "LAUNCH_CURVE_COMPLETED", None
    return {
        "state": state, "reason": reason, "primary_rule": primary,
        "failure_order": [index for _, index in failures], "rules": rules,
        "missing_since": missing, "observation_highwater": highwater,
        **({"mint_supply_highwater": mint_supply_highwater} if supply_register is not None else {}),
        **({"market_facts": facts} if main_pool else {}),
        **({"launch_curve_policy": config.launch_curve_policy,
            "venue_class": "launch_curve" if venue in CURVE_VENUES else "dex" if venue else "unknown",
            "venue": venue, "venue_observation_id": venue_anchor} if config.launch_curve_policy is not None else {}),
        **({"market_state": market_state, "market_state_evidence": state_evidence} if per_state else {}),
    }


def acquisition_snapshot_cutoff_v1(record, available):
    """Producer-stamped records enter the campaign at their bridge receipt."""
    if "producer_available_at_utc" in record.payload or "fused_projection" in record.payload:
        return available
    return canonical_utc(record.persisted_at_utc)


def acquisition_admission_v1(record, latest):
    state = "FILTERED" if latest is None else latest["verdict"]["state"]
    reason = "NO_CAUSAL_SNAPSHOT" if latest is None else "CAUSAL_SNAPSHOT_" + state
    if record.observed_at_utc is not None and record.observed_at_utc > record.persisted_at_utc:
        state, reason = "FILTERED", "SOURCE_OBSERVED_AFTER_PERSISTENCE"
    return {
        "state": state, "reason": reason,
        "snapshot_id": None if latest is None else latest["source_row_id"],
        "snapshot_at_utc": None if latest is None else latest["event_at_utc"],
        "snapshot_available_at_utc": None if latest is None else latest["available_at_utc"],
        "observed_at_utc": record.observed_at_utc, "persisted_at_utc": record.persisted_at_utc,
        "source_identity": record.source_identity, "component": record.component,
    }
