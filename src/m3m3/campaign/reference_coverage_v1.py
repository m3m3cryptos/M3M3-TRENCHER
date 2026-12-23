"""Additive reference coverage for campaign close and read-only offline analysis."""
from argparse import ArgumentParser
from collections import Counter, deque
from contextlib import ExitStack, closing
from hashlib import sha256
import json
from pathlib import Path

from m3m3.campaign import discard_sample_v1 as sample
from m3m3.campaign import liquidity_diagnostics_v1 as diagnostics
from m3m3.campaign import liquidity_loss_v1 as liquidity
from m3m3.campaign import market_originals_v1 as originals
from m3m3.campaign.admission_profile_bridge_v1 import CONTRACT_KEY
from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME
from m3m3.campaign.outcome_reference_v1 import _finite, _offset, boolean_marks, readonly
from m3m3.decision.signal_contract_v1 import canonical_utc


SCENARIO = diagnostics.OTHER_SCENARIO
DEFAULT_CHAINS = ("solana", "robinhood")


def _origins(db, register, bridges, chains, states=None):
    cohorts = {
        (kind, token): at for kind, token, at in db.execute("SELECT kind,token,t FROM cohorts")
    }
    admitted = {chain: {} for chain in chains}
    admitted["solana"].update({token: at for (kind, token), at in cohorts.items() if kind == "admitted"})
    for chain, bridge in bridges.items():
        # Select first admissions from the coverage index before reading large payloads.
        admissions = """
            SELECT sequence,token_address,available_at_utc FROM decision_intake_admission_v1
            WHERE json_extract(payload_json,'$.source_name')='FUSED_SNAPSHOTS'
              AND json_extract(payload_json,'$.verdict.state')='ADMITTED'
        """
        query = (f"""SELECT token_address,available_at_utc,json_extract(payload_json,'$.verdict.market_state')
                     FROM decision_intake_admission_v1
                     WHERE sequence IN (SELECT MIN(sequence) FROM ({admissions}) GROUP BY token_address)
                     ORDER BY sequence""" if states is not None else
                 f"SELECT token_address,available_at_utc,NULL FROM ({admissions}) ORDER BY sequence")
        for token, at, market in bridge.execute(query):
            at = canonical_utc(at)
            origin = admitted[chain].setdefault(token, at)
            if states is not None and at == canonical_utc(origin):
                states.setdefault((chain, "admitted", token), market)
    excluded = set(admitted["solana"])
    excluded.update(token for (kind, token) in cohorts if kind == "decided")
    if sample.table_exists(db, "discard_sample_published"):
        excluded.update(token for token, in db.execute("SELECT token FROM discard_sample_published"))
    solana_bridge = bridges.get("solana")
    if solana_bridge is not None and sample.table_exists(solana_bridge, "decision_intake_trigger_v1"):
        excluded.update(token for token, in solana_bridge.execute("""
            SELECT DISTINCT json_extract(trigger_json,'$.identity.token_address') FROM decision_intake_trigger_v1
            """))
    draws = {token: at for (kind, token), at in cohorts.items() if kind == sample.PROVISIONAL}
    if sample.table_exists(register, "discard_sample_draws"):
        column = "market_state" if states is not None else "NULL"
        for token, at, market in register.execute(
                f"SELECT token,decision_at,{column} FROM discard_sample_draws WHERE selected=1"):
            draws[token] = at
            if states is not None:
                states["solana", sample.PROVISIONAL, token] = market
    return admitted, {token: at for token, at in draws.items() if token not in excluded}


def _lookups(db, cutoff, observations=None):
    results = {}
    if not sample.table_exists(db, "reference_liquidity_lookups_v1"):
        return results
    for row in db.execute("""
        SELECT l.kind,l.token,l.point,l.pool,c.side,p.due,p.expires,l.started_at,l.observed_at,
               l.raw,l.digest,l.error,l.http_code,r.pools_json,s.available_at,
               s.data_json,s.digest,s.error,s.http_code,l.id,l.zero_request_id
        FROM reference_liquidity_lookups_v1 l JOIN attempts a
          ON (a.kind,a.token,a.point,a.request_id)=(l.kind,l.token,l.point,l.zero_request_id)
        JOIN cohorts c ON (c.kind,c.token,c.pool)=(l.kind,l.token,l.pool)
        JOIN points p ON (p.kind,p.token,p.point)=(l.kind,l.token,l.point)
        JOIN requests r ON r.id=a.request_id
        JOIN responses s ON s.request_id=a.request_id
        WHERE a.reason='ZERO_LIQUIDITY' AND a.observed_at=s.observed_at
          AND p.due<=r.started_at AND p.due<s.observed_at AND r.started_at<=s.observed_at
          AND s.observed_at<=s.available_at AND p.point GLOB 'exit_*'
        ORDER BY l.id
        """):
        (kind, token, point, pool, side, due, expires, started, observed, raw, digest, error, code,
         request_pools, zero_available, zero_raw, zero_digest, zero_error, zero_code, lookup_id, request_id) = row
        if not (due < zero_available <= started < min(expires, cutoff)
                and liquidity.zero_payload_valid(token, pool, side, zero_raw, zero_digest, zero_error, zero_code,
                                                 request_pools)):
            continue
        key = kind, token, point
        valid = (not error and code == 200 and raw and observed
                 and _lookup_in_point_window(due, expires, cutoff, zero_available, started, observed)
                 and sha256(raw.encode()).hexdigest() == digest)
        if valid:
            results.setdefault(key, []).append(liquidity.token_pool_verdict(raw, token, pool))
        if observations is not None:
            detail = (liquidity.pool_observation(raw, token, pool, observed) if valid else
                      {"scope": "UNAVAILABLE", "alternatives": [], "economic_status": "UNKNOWN",
                       "reason": liquidity.UNCERTAIN})
            observations.setdefault(key, []).append({
                "lookup_id": lookup_id, "digest": digest if valid else None, "anchor": pool,
                "anchor_zero": True, "zero_request_id": request_id, "zero_digest": zero_digest,
                "zero_available_at": zero_available,
                "observed_at": observed if valid else None, "expires": expires, "http_code": code,
                **detail,
            })
    return results


def _lookup_in_point_window(due, expires, cutoff, zero_available, lookup_start, lookup_at):
    return due < zero_available <= lookup_start <= lookup_at < min(expires, cutoff)


def point_outcome(reason, price, error, code, *, zero_evidence=False, alternatives=(), reject_bool=False):
    if error or (code is not None and code != 200):
        return error or "HTTP_ERROR", None
    if reason == "AVAILABLE":
        captured = _finite(price, reject_bool=reject_bool)
        return ("PRICE_CAPTURED", captured) if captured is not None and captured > 0 else ("INVALID_PRICE", None)
    if reason == "ZERO_LIQUIDITY":
        if zero_evidence and liquidity.ALTERNATIVE in alternatives:
            return liquidity.ALTERNATIVE, None
        if zero_evidence and liquidity.VERIFIED in alternatives:
            return liquidity.VERIFIED, None
        return liquidity.UNVERIFIED, None
    return reason, None


def _adjudicate(marks, observations):
    """Keep later discovery separate. It cannot provide an earlier reserve or a price."""
    later = {}
    for (_, token, _), records in observations.items():
        for record in records:
            for alternative in record["alternatives"]:
                later.setdefault(token, []).append({
                    **alternative, "observed_at": record["observed_at"],
                    "lookup_id": record["lookup_id"], "digest": record["digest"],
                })
    decisions = []
    for key in sorted(marks):
        kind, token, point = key
        original, _ = marks[key]
        if not point.startswith("exit_") or original not in (liquidity.VERIFIED, liquidity.UNVERIFIED,
                                                             liquidity.ALTERNATIVE):
            continue
        at_t = observations.get(key, [])
        # One reserved lookup per point. Ambiguous or absent evidence cannot
        # promote a terminal zero. Later sightings are for investigation only.
        status, reason = "UNKNOWN", liquidity.UNCERTAIN
        if len(at_t) == 1:
            status, reason = at_t[0]["economic_status"], at_t[0]["reason"]
            if status == liquidity.VERIFIED and original != liquidity.VERIFIED:
                status, reason = "UNKNOWN", liquidity.UNCERTAIN
        discovered = []
        if at_t and status != liquidity.ALTERNATIVE:
            expires = at_t[0]["expires"]
            discovered = [row for row in later.get(token, ()) if row["pool"] != at_t[0]["anchor"]
                          and row["created_at"] < expires <= row["observed_at"]]
            if discovered:
                status, reason = "UNKNOWN", liquidity.UNCERTAIN
        decisions.append({"kind": kind, "token": token, "point": point, "original_label": original,
                          "at_t": at_t, "later_discovery": discovered, "status": status, "reason": reason})
        marks[key] = (reason if status == "UNKNOWN" else status, None)
    return decisions


def _marks(db, cutoff, observations=None, windows=None, *, reject_bool=False):
    lookups = _lookups(db, cutoff, observations)
    marks = {}
    invalid = boolean_marks(db) if reject_bool else {}
    for kind, token, point, reason, price, error, code, expires, request, pool, side in db.execute("""
        SELECT c.kind,c.token,p.point,m.reason,m.price_usd,s.error,COALESCE(m.http_code,s.http_code),p.expires,
               m.request_id,c.pool,c.side
        FROM points p JOIN cohorts c USING(kind,token) LEFT JOIN marks m USING(kind,token,point)
        LEFT JOIN responses s ON s.request_id=m.request_id
        WHERE c.kind IN ('admitted',?) AND p.point IN ('entry','exit_300','exit_600','exit_1800','exit_3600')
        """, (sample.PROVISIONAL,)):
        evidence = lookups.get((kind, token, point), ())
        if windows is not None and reason == "ZERO_LIQUIDITY":
            windows[kind, token, point] = expires
        if reason == "AVAILABLE":
            reason = invalid.get((request, pool, side), reason)
        marks[kind, token, point] = point_outcome(
            reason or "MARK_ABSENT", price, error, code, zero_evidence=bool(evidence), alternatives=evidence, reject_bool=reject_bool,
        )
    return marks


def _budget(db, lookup_cap=liquidity.MAX_LOOKUPS_PER_HOUR):
    lookups = []
    reasons = Counter()
    if sample.table_exists(db, "reference_liquidity_lookups_v1"):
        for started, observed, error, code in db.execute("""
            SELECT started_at,observed_at,error,http_code FROM reference_liquidity_lookups_v1 ORDER BY started_at
            """):
            lookups.append(started)
            reasons[error or ("HTTP_ERROR" if code not in (None, 200) else
                              "RESPONSE_RECEIVED" if observed else "RESPONSE_MISSING")] += 1
    prices = [started for started, in db.execute("SELECT started_at FROM requests")]

    def peak(starts):
        window, maximum = deque(), 0
        for started in sorted(starts):
            while window and window[0] <= _offset(started, -3600):
                window.popleft()
            window.append(started)
            maximum = max(maximum, len(window))
        return maximum

    return {"source": liquidity.SOURCE, "lookup_cap_per_rolling_hour": lookup_cap,
            "lookup_requests_reserved": len(lookups), "lookup_peak_rolling_hour": peak(lookups),
            "lookup_response_counts": dict(reasons), "price_requests": len(prices),
            "total_requests_reserved": len(prices) + len(lookups),
            "total_peak_rolling_hour": peak(prices + lookups)}


def coverage_metrics(db, cutoff, *, register, bridges, chains=DEFAULT_CHAINS,
                     lookup_cap=liquidity.MAX_LOOKUPS_PER_HOUR, adjudicate=False, reject_bool=False):
    """Use one denominator of matured exits for the three coverage measures."""
    cutoff = canonical_utc(cutoff)
    states = {} if adjudicate else None
    admitted, retained = _origins(db, register, bridges, chains, states)
    observations = {} if adjudicate else None
    windows = {} if adjudicate else None
    marks = _marks(db, cutoff, observations, windows, reject_bool=reject_bool)
    extra = {}
    if adjudicate:
        decisions = _adjudicate(marks, observations)
        indexed = diagnostics.annotate(decisions, observations, windows, cutoff)
        extra = {"liquidity_adjudication": decisions, diagnostics.FROZEN_KEY: diagnostics.FOLLOW_UP_SECONDS}
    cohorts = {(chain, "admitted"): origins for chain, origins in admitted.items()}
    cohorts.update({(chain, sample.COHORT): retained if chain == "solana" else {} for chain in chains})
    rows = []
    for (chain, cohort), origins in cohorts.items():
        origins = {token: at for token, at in origins.items() if at <= cutoff}
        kind = sample.PROVISIONAL if cohort == sample.COHORT else cohort
        for horizon in sample.HORIZONS:
            exits, entries, economics = Counter(), Counter(), Counter()
            original_exits = Counter()
            if adjudicate:
                universes = {state: diagnostics.counters() for state in diagnostics.UNIVERSES}
            scenarios = scenarios_with_entry = 0
            for token, at in origins.items():
                if _offset(at, horizon) >= cutoff:
                    continue
                entry, entry_price = "POINT_NOT_REGISTERED", None
                exit_reason, exit_price = entry, entry_price
                if chain == "solana":
                    entry, entry_price = marks.get((kind, token, "entry"), (entry, None))
                    exit_reason, exit_price = marks.get((kind, token, f"exit_{horizon}"), (exit_reason, None))
                if adjudicate:
                    decision = indexed.get((kind, token, f"exit_{horizon}")) if chain == "solana" else None
                    original = decision["original_label"] if decision else exit_reason
                    original_exits[original] += 1
                    state = states.get((chain, kind, token))
                    universe = state if state in universes else "unknown"
                    if decision:
                        decision.update(universe=universe, valid_entry=entry_price is not None)
                    diagnostics.count(universes[universe], original, exit_reason, entry_price is not None, decision)
                entries[entry] += 1
                exits[exit_reason] += 1
                verified_exit = exit_price is not None or exit_reason == liquidity.VERIFIED
                if exit_reason == liquidity.ALTERNATIVE:
                    economics[exit_reason] += 1
                elif not verified_exit:
                    economics[exit_reason] += 1
                    # The priced uncertain subset has its own, disjoint stress scenario.
                    if not adjudicate or exit_reason != liquidity.UNCERTAIN or entry_price is None:
                        scenarios += 1
                        scenarios_with_entry += entry_price is not None
                elif entry_price is None:
                    economics[f"ENTRY_{entry}"] += 1
                else:
                    economics["PRICE_PAIR_CAPTURED" if exit_price is not None else liquidity.VERIFIED] += 1
            eligible = exits.total()

            def metric(count):
                return {"covered": count, "unknown": eligible - count, "fraction": count / eligible if eligible else None}

            rows.append({
                "chain": chain, "cohort": cohort, "horizon_minutes": horizon // 60,
                "origins": len(origins), "matured": eligible, "not_matured": len(origins) - eligible,
                "known_outcome_coverage": metric(exits["PRICE_CAPTURED"] + exits[liquidity.VERIFIED] + exits[liquidity.ALTERNATIVE]),
                "known_risk_outcomes": exits[liquidity.VERIFIED],
                "known_non_loss_outcomes": exits[liquidity.ALTERNATIVE],
                "price_coverage": metric(exits["PRICE_CAPTURED"]),
                "economic_coverage": metric(economics["PRICE_PAIR_CAPTURED"] + economics[liquidity.VERIFIED]),
                "measured_return_pairs": economics["PRICE_PAIR_CAPTURED"],
                SCENARIO: {"points": scenarios, "with_captured_entry": scenarios_with_entry, "return_fraction": -1.0},
                **({"original_exit_reason_counts": dict(original_exits),
                    "independent_verification": diagnostics.UNAVAILABLE,
                    "liquidity_by_universe": universes,
                    diagnostics.SCENARIO: diagnostics.scenario(sum(
                        u["uncertain"]["with_valid_entry"] for u in universes.values()
                    ))} if adjudicate else {}),
                "exit_reason_counts": dict(exits), "entry_reason_counts": dict(entries),
                "economic_reason_counts": dict(economics),
            })
    return {"status": "COMPLETE", "cutoff_utc": cutoff, "rows": rows,
            "liquidity_lookup_budget": _budget(db, lookup_cap), **extra}


def read_coverage_metrics(root, cutoff, bridges, *, chains=DEFAULT_CHAINS, sampling=False, immutable=False,
                          expired=None):
    """Read the register and the admission journals supplied for all enabled chains."""
    with ExitStack() as stack:
        def read(path):
            db = stack.enter_context(closing((sample.immutable if immutable else readonly)(path)))
            if expired is not None:
                db.set_progress_handler(expired, 1000)
            return db

        register_path = root / REGISTER_FILENAME
        if not register_path.is_file():
            return {"status": "INCOMPLETE", "reason": "REGISTER_FILE_MISSING"}
        register = read(register_path)
        register_tables = ("candidate_events", "discard_sample_draws") if sampling else ("candidate_events",)
        for table in register_tables:
            if not sample.table_exists(register, table):
                return {"status": "INCOMPLETE", "reason": "REGISTER_TABLE_MISSING", "table": table}
        opened_bridges = {}
        for chain, path in bridges.items():
            if not path.is_file():
                return {"status": "INCOMPLETE", "reason": "BRIDGE_FILE_MISSING", "chain": chain}
            bridge = opened_bridges[chain] = read(path)
            tables = ["decision_intake_admission_v1"]
            if sampling and chain == "solana":
                tables.append("decision_intake_trigger_v1")
            for table in tables:
                if not sample.table_exists(bridge, table):
                    return {"status": "INCOMPLETE", "reason": "BRIDGE_TABLE_MISSING", "chain": chain, "table": table}
        reference = read(root / "outcome-reference.sqlite3")
        contract_path = root / "contract.json"
        policy = json.loads(contract_path.read_bytes()).get("policy", {}) if contract_path.is_file() else {}
        if "market_originals_version" in policy and policy["market_originals_version"] not in (
            originals.VERSION, originals.LEGACY_VERSION,
        ):
            return {"status": "INCOMPLETE", "reason": "INVALID_MARKET_ORIGINALS_VERSION"}
        if policy.get("liquidity_adjudication") is True and not diagnostics.frozen(policy):
            return {"status": "INCOMPLETE", "reason": "LIQUIDITY_FOLLOW_UP_CONTRACT_MISMATCH"}
        lookup_cap = (liquidity.PRIORITIZED_LOOKUPS_PER_HOUR if policy.get("prioritize_reference_liquidity")
                      else liquidity.MAX_LOOKUPS_PER_HOUR)
        return coverage_metrics(reference, cutoff, register=register, bridges=opened_bridges, chains=chains,
                                reject_bool="market_originals_version" in policy,
                                lookup_cap=lookup_cap, adjudicate=policy.get("liquidity_adjudication") is True)


def with_coverage_metrics(report, root, cutoff, bridges, *, chains=DEFAULT_CHAINS, enabled=True, sampling=False,
                          immutable=False):
    """Overlay a report without changing any of its existing fields."""
    if not enabled:
        return report
    result = read_coverage_metrics(root, cutoff, bridges, chains=chains, sampling=sampling, immutable=immutable)
    return {**report, "coverage_metrics": result}


def main(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--campaign-root", type=Path, required=True)
    parser.add_argument("--intake-root", type=Path, help="directory with solana and robinhood bridge subdirectories")
    parser.add_argument("--legacy-only", action="store_true", help="emit the archived report fields alone")
    args = parser.parse_args(argv)
    root = args.campaign_root
    if json.loads((root / "lifecycle.json").read_bytes())["state"] != "CLOSED":
        parser.error("coverage analysis requires a closed campaign copy")
    intake = args.intake_root or root / "intake"
    final = json.loads((root / "reports/final-report.json").read_bytes())
    report = json.loads((root / "reports/outcome-reference.json").read_bytes())
    report.pop("coverage_metrics", None)
    if args.legacy_only:
        print(json.dumps(report, indent=2, sort_keys=True))
        return
    contract = json.loads((root / "contract.json").read_bytes())
    from m3m3.campaign.prospective_calibration_campaign_v1 import _contract_chains

    chains = _contract_chains(contract)
    bridges = {chain: intake / chain / "bridge-state.sqlite3" for chain in contract.get(CONTRACT_KEY, {})}
    for path in (root / "outcome-reference.sqlite3", root / REGISTER_FILENAME, *bridges.values()):
        if any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
            parser.error(f"coverage analysis requires quiescent evidence: {path.name}")
    result = with_coverage_metrics(report, root, final["cutoff_utc"], bridges, chains=chains,
                                   sampling="discard_sample_requests_per_hour" in contract["policy"], immutable=True)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
