"""Read-only V1 provenance views for the mobile API (Solana scope).

Everything here is derived from the dashboard read model's own payloads or from the campaign's
published JSON artifacts (``contract.json`` and ``reports/reference-coverage.json``). Nothing is
written and no SQLite file is opened.
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any, Mapping

from ..campaign import liquidity_diagnostics_v1 as _diagnostics
from ..core.safe_paths_v1 import unsafe_path_reason
from ..dashboard.admission_profiles_v1 import profile_digest
from ..dashboard.read_model_v1 import SCHEMA

CHAIN = "solana"
MAX_JSON_BYTES = 2 * 1024 * 1024
MAX_REGISTER_HOURS = 72
COVERAGE_METRICS = ("known_outcome_coverage", "price_coverage", "economic_coverage")
COVERAGE_COUNTS = ("known_risk_outcomes", "known_non_loss_outcomes", "measured_return_pairs")
COVERAGE_REASONS = ("exit_reason_counts", "entry_reason_counts", "economic_reason_counts")
# Reason codes of campaign/reference_coverage_v1.py and campaign/liquidity_loss_v1.py (kept equal by a test;
# not imported, so the mobile API does not load provider clients).
PRICE_CAPTURED = "PRICE_CAPTURED"
PRICE_PAIR_CAPTURED = "PRICE_PAIR_CAPTURED"
LOSS_VERIFIED = "LIQUIDITY_LOSS_VERIFIED"
ALTERNATIVE_FOUND = "ZERO_LIQUIDITY_ALTERNATIVE_POOL_FOUND"


# Row fields the producer writes only when liquidity adjudication ran (reference_coverage_v1); any one of them
# means the row must also carry its pre-adjudication exit counts.
ADJUDICATION_ROW_MARKERS = ("liquidity_by_universe", "independent_verification", _diagnostics.SCENARIO)


def _read_json_object(path: Path, base: Path | None = None) -> dict[str, Any] | None:
    """A small regular JSON file, or None. Failures are reported as absence.

    With ``base`` (the repository root), a link anywhere between ``base`` and the file (a linked campaign
    or ``reports`` directory, a Windows junction) also reads as absence, and so does a hard-linked file
    (``st_nlink`` > 1, e.g. another campaign's report linked in), so another run's file is never served.
    """
    if base is not None and unsafe_path_reason(Path(base), Path(path)) is not None:
        return None
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        try:
            info = os.fstat(fd)
            if not os.path.isfile(path) or info.st_size > MAX_JSON_BYTES or (base is not None and info.st_nlink > 1):
                return None
            with os.fdopen(fd, "rb", closefd=False) as handle:
                data = json.loads(handle.read(MAX_JSON_BYTES + 1).decode("utf-8"))
        finally:
            os.close(fd)
    except (OSError, ValueError, RecursionError):
        return None
    return data if isinstance(data, dict) else None


def _root(model: Any) -> Path | None:
    root = getattr(model, "repository_root", None)
    return Path(root) if root is not None else None


def _envelope(model: Any, status: str, **fields: Any) -> dict[str, Any]:
    return {"schema_version": SCHEMA, "run_id": model.run_id, "status": status, "chain_scope": [CHAIN], **fields}


def solana_admissions(payload: Mapping[str, Any]) -> dict[str, Any]:
    """The read model's admissions page, tagged with its (Solana-only) scope."""
    return {**payload, "chain_scope": [CHAIN]}


def solana_register(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Candidate register restricted to Solana; the newest MAX_REGISTER_HOURS hourly buckets."""
    chains = payload.get("chains")
    hours = payload.get("hours")
    chains = chains if isinstance(chains, Mapping) else {}
    hours = hours if isinstance(hours, Mapping) else {}
    kept: dict[str, Any] = {}
    for hour in sorted(hours, reverse=True)[:MAX_REGISTER_HOURS]:
        row = hours[hour]
        if isinstance(row, Mapping) and CHAIN in row:
            kept[hour] = {CHAIN: row[CHAIN]}
    return {
        **{k: v for k, v in payload.items() if k not in ("chains", "hours")},
        "chains": {CHAIN: chains[CHAIN]} if CHAIN in chains else {},
        "hours": dict(sorted(kept.items())),
        "hours_truncated": len(hours) > MAX_REGISTER_HOURS,
        "chain_scope": [CHAIN],
    }


def _filter(rule: Any) -> dict[str, Any] | None:
    if not isinstance(rule, Mapping) or not isinstance(rule.get("field"), str):
        return None
    return {key: rule.get(key) for key in ("field", "enabled", "min", "max", "missing_policy", "pending_ttl_seconds")}


def admission_profile(model: Any) -> dict[str, Any]:
    """The Solana admission profile frozen in the campaign contract (id, hash, rules)."""
    contract = _read_json_object(model.paths.campaign / "contract.json", _root(model)) or {}
    profiles = contract.get("admission_profiles")
    record = profiles.get(CHAIN) if isinstance(profiles, Mapping) else None
    profile = record.get("profile") if isinstance(record, Mapping) else None
    if not isinstance(record, Mapping) or not isinstance(profile, Mapping):
        return _envelope(model, "UNAVAILABLE", profile=None)
    digest = record.get("digest")
    try:
        verified = isinstance(digest, str) and profile_digest(dict(profile)) == digest
    except (TypeError, ValueError):
        verified = False
    config = (profile.get("chains") or {}).get(CHAIN) if isinstance(profile.get("chains"), Mapping) else None
    config = config if isinstance(config, Mapping) else {}
    state_rules = config.get("state_rules")
    return _envelope(
        model, "AVAILABLE" if verified else "DIGEST_MISMATCH",
        profile={
            "name": profile.get("name"), "version": profile.get("version"),
            "digest": digest if isinstance(digest, str) else None, "digest_verified": verified,
            "stale_max_age_seconds": config.get("stale_max_age_seconds"),
            "launch_curve_policy": config.get("launch_curve_policy"),
            "material_change_bps": record.get("material_change_bps"),
            "market_fields": record.get("market_fields"),
            "filters": [row for row in map(_filter, config.get("filters") or []) if row],
            "state_rules": (
                {str(state): [row for row in map(_filter, rules) if row]
                 for state, rules in state_rules.items() if isinstance(rules, list)}
                if isinstance(state_rules, Mapping) else None
            ),
        },
    )


def _metric(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, Mapping):
        return None
    out: dict[str, Any] = {}
    for key in ("covered", "unknown"):
        item = value.get(key)
        out[key] = item if type(item) is int and item >= 0 else None
    fraction = value.get("fraction")
    out["fraction"] = fraction if isinstance(fraction, (int, float)) and not isinstance(fraction, bool) \
        and math.isfinite(fraction) else None
    return out


def reference_coverage(model: Any) -> dict[str, Any]:
    """The three campaign coverage metrics, per Solana cohort and horizon, with their denominators."""
    report = _read_json_object(model.paths.campaign / "reports/reference-coverage.json", _root(model))
    if report is None:
        return _envelope(model, "UNAVAILABLE", reason="NOT_PUBLISHED", rows=[])
    status = report.get("status")
    rows = report.get("rows")
    if status != "COMPLETE" or not isinstance(rows, list):
        reason = report.get("reason")
        return _envelope(
            model, status if isinstance(status, str) else "UNAVAILABLE",
            reason=reason if isinstance(reason, str) else None, rows=[],
        )
    adjudicated = "liquidity_adjudication" in report
    out = []
    for row in rows:
        if not isinstance(row, Mapping) or row.get("chain") != CHAIN:
            continue
        out.append(_coverage_row(row, adjudicated=adjudicated))
    cutoff = report.get("cutoff_utc")
    return _envelope(
        model, "COMPLETE", cutoff_utc=cutoff if isinstance(cutoff, str) else None, rows=out,
        invalid_rows=sum(1 for item in out if item["consistency"] == "INVALID"),
    )


def _count(value: Any) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _coverage_row(row: Mapping[str, Any], *, adjudicated: bool = False) -> dict[str, Any]:
    """One cohort/horizon row, with every count checked against the producer's identities.

    A failed check marks the row INVALID and names the check in ``invalid_reasons``. A bad value is
    returned as null, never as 0, and the run's own status is left untouched.
    """
    reasons: list[str] = []
    item: dict[str, Any] = {"cohort": row.get("cohort"), "horizon_minutes": row.get("horizon_minutes")}
    # denominator shared by the three metrics: exits whose horizon had matured at the cutoff
    for key in ("origins", "matured", "not_matured", *COVERAGE_COUNTS):
        item[key] = _count(row.get(key))
        if item[key] is None:
            reasons.append(f"{key}:{'MISSING' if row.get(key) is None else 'NOT_A_COUNT'}")
    for key in COVERAGE_METRICS:
        item[key] = _metric(row.get(key))
        raw = row.get(key)
        if not isinstance(raw, Mapping):
            reasons.append(f"{key}:MISSING")
            continue
        for part in ("covered", "unknown"):
            if item[key][part] is None:
                reasons.append(f"{key}.{part}:NOT_A_COUNT")
        if "fraction" not in raw:
            reasons.append(f"{key}.fraction:MISSING")  # the producer always emits it (null when nothing matured)
        elif raw["fraction"] is not None and item[key]["fraction"] is None:
            reasons.append(f"{key}.fraction:NOT_A_NUMBER")  # e.g. false or "bad" where null is required
    for key in COVERAGE_REASONS:
        counts = row.get(key)
        if not isinstance(counts, Mapping):
            item[key] = None
            reasons.append(f"{key}:MISSING")
        elif all(_count(v) is not None and v > 0 for v in counts.values()):
            # The producer only emits a reason that occurred: every count is positive (so an empty map
            # when nothing matured).
            item[key] = {str(k): v for k, v in counts.items()}
        else:
            item[key] = None
            reasons.append(f"{key}:NOT_A_COUNT")
    matured = item["matured"]
    if None not in (item["origins"], matured, item["not_matured"]) and item["origins"] != matured + item["not_matured"]:
        reasons.append("origins:SUM_MISMATCH")
    if matured is not None:
        for key in COVERAGE_METRICS:
            metric = item[key]
            if metric is None or None in (metric["covered"], metric["unknown"]):
                continue
            if metric["covered"] + metric["unknown"] != matured:
                reasons.append(f"{key}:SUM_MISMATCH")
            expected = metric["covered"] / matured if matured else None
            fraction = metric["fraction"]
            if (expected is None) != (fraction is None) or (
                    expected is not None and abs(fraction - expected) > 1e-9):
                reasons.append(f"{key}:FRACTION_MISMATCH")
        # Each matured origin adds exactly one entry, one exit and one economic reason.
        for key in COVERAGE_REASONS:
            if item[key] is not None and sum(item[key].values()) != matured:
                reasons.append(f"{key}:SUM_MISMATCH")
        # With liquidity adjudication on (opt-in), the pre-adjudication exit labels count each origin once too.
        # A report with adjudication must carry them on every row.
        original = row.get("original_exit_reason_counts")
        if (adjudicated or any(marker in row for marker in ADJUDICATION_ROW_MARKERS)) and not isinstance(original, Mapping):
            reasons.append("original_exit_reason_counts:MISSING")
        elif original is not None and (not isinstance(original, Mapping)
                                       or any(_count(v) is None or v == 0 for v in original.values())
                                       or sum(original.values()) != matured):
            reasons.append("original_exit_reason_counts:SUM_MISMATCH")
    exits, economics = item["exit_reason_counts"], item["economic_reason_counts"]
    expected_counts: list[tuple[str, Any, int | None]] = []
    if exits is not None:
        captured, loss, alternative = (exits.get(k, 0) for k in (PRICE_CAPTURED, LOSS_VERIFIED, ALTERNATIVE_FOUND))
        expected_counts += [
            ("known_outcome_coverage", (item["known_outcome_coverage"] or {}).get("covered"), captured + loss + alternative),
            ("price_coverage", (item["price_coverage"] or {}).get("covered"), captured),
            ("known_risk_outcomes", item["known_risk_outcomes"], loss),
            ("known_non_loss_outcomes", item["known_non_loss_outcomes"], alternative),
        ]
    if economics is not None:
        pairs = economics.get(PRICE_PAIR_CAPTURED, 0)
        expected_counts += [
            ("economic_coverage", (item["economic_coverage"] or {}).get("covered"), pairs + economics.get(LOSS_VERIFIED, 0)),
            ("measured_return_pairs", item["measured_return_pairs"], pairs),
        ]
        # A measured pair needs a captured entry price and a captured exit price; an economic verified loss
        # needs a verified-loss exit. More pairs or losses than those is impossible evidence.
        entries = item["entry_reason_counts"]
        if exits is not None and pairs > exits.get(PRICE_CAPTURED, 0):
            reasons.append("measured_return_pairs:EXCEEDS_CAPTURED_EXITS")
        if entries is not None and pairs + economics.get(LOSS_VERIFIED, 0) > entries.get(PRICE_CAPTURED, 0):
            # Both a measured pair and an economic verified loss need a captured entry price (the producer
            # files a verified exit without one as ENTRY_<reason>).
            reasons.append("economic_coverage:EXCEEDS_CAPTURED_ENTRIES")
        if exits is not None and economics.get(LOSS_VERIFIED, 0) > exits.get(LOSS_VERIFIED, 0):
            reasons.append("economic_coverage:LOSS_EXCEEDS_VERIFIED_EXITS")
    for key, actual, expected in expected_counts:
        if actual is not None and actual != expected:
            reasons.append(f"{key}:BREAKDOWN_MISMATCH")
    item["consistency"] = "INVALID" if reasons else "VALID"
    item["invalid_reasons"] = reasons
    return item


def replay_evidence(model: Any) -> dict[str, Any]:
    """The campaign's sealed close replay (global and per chain).

    Only ``reports/replay.json`` of the selected campaign is read. The close certification and the independent
    offline replay are not part of this view: their single source is ``/api/v1/status``
    (``certification_verdict``, ``certification_summary``, ``certification_cause``, ``independent_replay``),
    projected by the shared read model from ``campaign/close_certification_v1.py``. Nothing here is a PASS.
    """
    report = _read_json_object(model.paths.campaign / "reports/replay.json", _root(model))
    if report is None:
        close = {"status": "UNAVAILABLE", "reason": "NOT_PUBLISHED", "chains": []}
    elif report.get("campaign_id") != model.run_id:
        close = {"status": "UNAVAILABLE", "reason": "CAMPAIGN_ID_MISMATCH", "chains": []}
    else:
        chains = report.get("chains")
        rows = []
        if isinstance(chains, Mapping):
            for chain in sorted(chains):
                value = chains[chain]
                status = value.get("status") if isinstance(value, Mapping) else None
                rows.append({"chain": str(chain), "status": status if isinstance(status, str) else None})
        status = report.get("status")
        close = {"status": status if isinstance(status, str) else None, "reason": None, "chains": rows}
    return _envelope(
        model, "AVAILABLE", close_replay=close,
    )
