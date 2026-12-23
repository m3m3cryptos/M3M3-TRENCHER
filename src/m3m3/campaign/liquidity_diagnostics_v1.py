"""Descriptive close counters over captured evidence. No scheduling or price inference."""
from collections import defaultdict

from m3m3.campaign import discard_sample_v1 as sample, liquidity_loss_v1 as loss
from m3m3.campaign.outcome_reference_v1 import _offset
from m3m3.decision.signal_contract_v1 import canonical_digest


FOLLOW_UP_SECONDS = 3600
FROZEN_KEY = "liquidity_follow_up_seconds"
UNIVERSES = ("launch_curve", "dex", "unknown")
UNAVAILABLE = "independent verification not available"
CONTRADICTION = "later_contradicting_evidence"
FOLLOWED = "later_follow_up_without_contradiction"
INSUFFICIENT = "insufficient_follow_up"
CATEGORIES = (CONTRADICTION, FOLLOWED, INSUFFICIENT)
SCENARIO = "uncertain_with_valid_entry_total_loss_scenario"
OTHER_SCENARIO = "assumed_total_loss_conservative_scenario"


def frozen(policy):
    return type(policy.get(FROZEN_KEY)) is int and policy[FROZEN_KEY] == FOLLOW_UP_SECONDS


def annotate(decisions, observations, windows, cutoff):
    """Bound the diagnostic only. Preserve the frozen adjudicator and its full audit trail."""
    by_token = defaultdict(list)
    for (_, token, _), records in observations.items():
        for record in records:
            if record.get("observed_at") and (record["alternatives"] or record.get("funded_anchor_created_at")
                    or record["scope"] in ("INDEXED_PAGE_ONLY", "MORE_PAGES_POSSIBLE")):
                by_token[token].append(record)
    indexed = {}
    for decision in decisions:
        key = decision["kind"], decision["token"], decision["point"]
        indexed[key] = decision
        if decision["reason"] != loss.UNCERTAIN:
            continue
        expires = windows[key]
        end = _offset(expires, FOLLOW_UP_SECONDS)
        later = [r for r in by_token[key[1]] if expires <= r["observed_at"] < min(end, cutoff)]
        contradicting = [r["lookup_id"] for r in later
                         if r.get("funded_anchor_created_at", expires) < expires
                         or any(pool["created_at"] < expires for pool in r["alternatives"])]
        decision["follow_up"] = {
            "start_utc": expires, "end_utc": end, "truncated": cutoff < end,
            "lookup_ids": sorted(r["lookup_id"] for r in later),
            "contradicting_lookup_ids": sorted(contradicting),
            "category": CONTRADICTION if contradicting else FOLLOWED if later else INSUFFICIENT,
        }
    return indexed


def _split():
    return dict(points=0, with_valid_entry=0, truncated=0, **dict.fromkeys(CATEGORIES, 0))


def counters():
    return dict(matured=0, priced_exits=0, missing_price=0, funded_alternative=0,
                verified_losses=0, independent_verification=UNAVAILABLE, original_losses=0,
                original_losses_to_unknown=_split(), uncertain=_split())


def count(stats, original, reason, valid_entry, decision):
    stats["matured"] += 1
    stats["original_losses"] += original == loss.VERIFIED
    if reason == loss.UNCERTAIN:
        follow = decision["follow_up"]
        groups = [stats["uncertain"]]
        if original == loss.VERIFIED:
            groups.append(stats["original_losses_to_unknown"])
        for group in groups:
            group["points"] += 1
            group["with_valid_entry"] += valid_entry
            group["truncated"] += follow["truncated"]
            group[follow["category"]] += 1
    elif reason == loss.VERIFIED:
        stats["verified_losses"] += 1
        stats["independent_verification"] = "independently verified inventory"
    elif reason == loss.ALTERNATIVE:
        stats["funded_alternative"] += 1
    elif reason == "PRICE_CAPTURED":
        stats["priced_exits"] += 1
    else:
        stats["missing_price"] += 1


def scenario(points):
    return {"points": points, "return_fraction": -1.0, "observed_losses": False}


def complete(coverage, policy):
    """Reconcile counted adjudications with the close summary. Replay checks source bytes."""
    try:
        return _complete(coverage, policy)
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return False


def _complete(coverage, policy):
    if not (frozen(policy) and frozen(coverage) and isinstance(coverage["liquidity_adjudication"], list)
            and isinstance(coverage["rows"], list) and coverage["rows"]):
        return False
    expected = defaultdict(counters)
    seen = set()
    for decision in coverage["liquidity_adjudication"]:
        kind, token, point = decision["kind"], decision["token"], decision["point"]
        if ((kind, token, point) in seen or not isinstance(decision["at_t"], list)
                or decision["original_label"] not in (loss.VERIFIED, loss.UNVERIFIED, loss.ALTERNATIVE)):
            return False
        seen.add((kind, token, point))
        # Scheduler v2 has no independent inventory. An UNKNOWN is a completed decision.
        status = decision["status"]
        if status == "UNKNOWN":
            follow = decision["follow_up"]
            ids, positives = follow["lookup_ids"], follow["contradicting_lookup_ids"]
            if (decision["reason"] != loss.UNCERTAIN or not isinstance(ids, list) or not isinstance(positives, list)
                    or not set(positives).issubset(ids)
                    or follow["category"] != (CONTRADICTION if positives else FOLLOWED if ids else INSUFFICIENT)
                    or follow["end_utc"] != _offset(follow["start_utc"], FOLLOW_UP_SECONDS)
                    or follow["truncated"] is not (coverage["cutoff_utc"] < follow["end_utc"])):
                return False
        elif status != loss.ALTERNATIVE or decision["reason"] != status:
            return False
        if "universe" in decision:  # excluded draws and immature points stay in the audit trail
            cohort = sample.COHORT if kind == sample.PROVISIONAL else kind
            key = ("solana", cohort, point, decision["universe"])
            if type(decision["valid_entry"]) is not bool:
                return False
            count(expected[key], decision["original_label"], decision["reason"], decision["valid_entry"], decision)
    for row in coverage["rows"]:
        groups = row["liquidity_by_universe"]
        if set(groups) != set(UNIVERSES) or row["independent_verification"] != UNAVAILABLE:
            return False
        total = uncertain = priced_uncertain = alternative = original = missing = 0
        for state, group in groups.items():
            key = (row["chain"], row["cohort"], f'exit_{row["horizon_minutes"] * 60}', state)
            check = expected.pop(key, counters())
            for name in ("priced_exits", "missing_price"):
                if type(group[name]) is not int or group[name] < 0:
                    return False
                check[name] = group[name]
                check["matured"] += group[name]
            if canonical_digest(check) != canonical_digest(group):
                return False
            total += group["matured"]
            uncertain += group["uncertain"]["points"]
            priced_uncertain += group["uncertain"]["with_valid_entry"]
            alternative += group["funded_alternative"]
            original += group["original_losses"]
            missing += group["missing_price"]
        if (type(row["matured"]) is not int or total != row["matured"]
                or uncertain != row["exit_reason_counts"].get(loss.UNCERTAIN, 0)
                or original != row["original_exit_reason_counts"].get(loss.VERIFIED, 0)
                or type(row["known_risk_outcomes"]) is not int or row["known_risk_outcomes"] != 0
                or alternative != row["known_non_loss_outcomes"]
                or canonical_digest(row[SCENARIO]) != canonical_digest(scenario(priced_uncertain))
                or row[OTHER_SCENARIO]["points"] + priced_uncertain != missing + uncertain):
            return False
    return not expected
