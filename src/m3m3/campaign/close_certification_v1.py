"""Bound the close verdict to durable proof artifacts, independently of process state."""
import json
from math import ceil, isclose

from m3m3.campaign import close_manifest_v1 as manifest
from m3m3.campaign import discard_sample_v1 as sample
from m3m3.campaign import liquidity_diagnostics_v1 as diagnostics
from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME, drop_receipts_clear
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc


PENDING = "CLOSE_CERTIFICATION_PENDING"
FAILED = "CLOSE_CERTIFICATION_FAILED"
REPLAY_PENDING = "INDEPENDENT_REPLAY_PENDING"
REPLAY_ERROR = "INDEPENDENT_REPLAY_ERROR"
ARTIFACTS = ("stop-seal", "replay", "outcome-reference", "reference-coverage",
             "final-cleanup", "finalization-budget")
COVERAGE_SECONDS = 10
CLEANUP_FLOOR_SECONDS = 251
PRE_SAMPLE_SECONDS = 510
MIN_SAMPLE_SECONDS = 32
SAMPLE_DIVISOR = 8
# Below 1/4 of the slowest local 256 MiB raw-file sweep. The cleanup
# safety factor also covers the projected hash pass and late report growth.
HASH_BYTES_PER_SECOND = 100 * 1024**2
RESERVE_UNAVAILABLE = "CLEANUP_REPORT_RESERVE_UNAVAILABLE"
PHASES = ("DRAIN", "OUTCOME_RECONCILE", "FREEZE_AND_QUIESCE", "REPLAY", "SQLITE_CLEANUP", "FINAL_REPORT")
REQUIRED = frozenset({"evidence_manifest", "stop_seal", "replay", "candidate_register", "reference_worker",
                      "discard_sample", "reference_scheduler", "reference_coverage", "identity", "temporal",
                      "drain", "pending", "provider", "sqlite", "sidecars", "processes", "budget"})


def minimum_timeout(replay_seconds):
    return (PRE_SAMPLE_SECONDS + CLEANUP_FLOOR_SECONDS + replay_seconds
            + COVERAGE_SECONDS + MIN_SAMPLE_SECONDS * SAMPLE_DIVISOR)


def cleanup_reserve(sweep_seconds):
    return max(CLEANUP_FLOOR_SECONDS, ceil(1.25 * sweep_seconds))


def estimated_reserve(estimate):
    sizes = [*estimate["additional_store_bytes"].values(), estimate["projected_replay_bytes"]]
    measured, seconds = estimate["sweep_bytes"], estimate["sweep_seconds"]
    if (type(measured) is not int or measured <= 0 or type(seconds) not in (int, float) or seconds < 0
            or any(type(size) is not int or size < 0 for size in sizes)):
        raise ValueError("INVALID_CLEANUP_ESTIMATE")
    evidence = estimate["manifest_bytes"]
    if type(evidence) is not int or evidence < 0 or estimate["hash_bytes_per_second"] != HASH_BYTES_PER_SECOND:
        raise ValueError("INVALID_MANIFEST_ESTIMATE")
    hash_seconds = (evidence + estimate["projected_replay_bytes"]) / HASH_BYTES_PER_SECOND
    return cleanup_reserve(seconds * (1 + sum(sizes) / measured) + hash_seconds)


def _cleanup_duration(budget):
    # Include phase transitions and the gap through completed budget publication.
    elapsed = budget["elapsed_seconds"]
    start = budget["phases"][PHASES.index("SQLITE_CLEANUP")]["started_elapsed_seconds"]
    return round(elapsed - start, 6)


def _coherent_budget(budget, contract, seal_digest):
    policy = contract["policy"]
    limit = policy["finalization_timeout_seconds"]
    tail = policy["replay_timeout_seconds"]
    phases = budget["phases"]
    elapsed = budget["elapsed_seconds"]
    remaining = budget["remaining_seconds"]
    reserve = budget["cleanup_report_reserve_seconds"]
    if not (budget["campaign_id"] == contract["campaign_id"] and budget["stop_seal_digest"] == seal_digest
            and budget["status"] == "COMPLETE" and budget["current_phase"] is None
            and budget["global_budget_seconds"] == limit and budget["replay_tail_budget_seconds"] == tail
            and "reserve_failure" not in budget
            and reserve == estimated_reserve(budget["cleanup_estimate"])
            and 0 <= _cleanup_duration(budget) <= reserve and elapsed > 0 and remaining > 0
            and isclose(elapsed + remaining, limit, abs_tol=0.000002)
            and budget["margin_seconds"] == remaining
            and tuple(row["phase"] for row in phases) == PHASES):
        return False
    previous = 0
    for row in phases:
        start, end = row["started_elapsed_seconds"], row["completed_elapsed_seconds"]
        if not (row["status"] == "COMPLETE" and previous <= start <= end <= elapsed):
            return False
        previous = end
    sample_budget = phases[2]["discard_sample"]
    protected = reserve + tail + COVERAGE_SECONDS
    allocation = sample_budget["allocated_seconds"]
    sample_start = limit - sample_budget["remaining_seconds"]
    return (phases[2]["started_elapsed_seconds"] - 0.000001 <= sample_start
            and sample_start + sample_budget["elapsed_seconds"] <= phases[2]["completed_elapsed_seconds"] + 0.000001
            and sample_budget["protected_seconds"] == protected
            and isclose(allocation * SAMPLE_DIVISOR, sample_budget["remaining_seconds"] - protected)
            and 0 <= sample_budget["elapsed_seconds"] < allocation
            and 0 < phases[3]["allocated_seconds"] <= tail)


def _read(path):
    try:
        value = json.loads(path.read_bytes())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError, RecursionError):
        return {}


def _digest(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _zero(value):
    return type(value) is int and value == 0


def receipt(contract, cutoff, seal_digest, proofs):
    result = {
        "version": "close-certification/v1", "campaign_id": contract["campaign_id"],
        "code_head": contract["code_head"], "contract_digest": contract["contract_digest"],
        "cutoff_utc": cutoff, "stop_seal_digest": seal_digest, "proofs": proofs,
        "verdict": "PASS" if REQUIRED <= proofs.keys() and all(
            p.get("status") == "PASS" for p in proofs.values()
        ) else "FAIL",
    }
    return {**result, "digest": canonical_digest(result)}


def evaluate(root, contract, final, chains, *, files=None):
    """Malformed proof data must never turn a completed shutdown into an exception."""
    try:
        if files is None:
            files = manifest.capture(root)
        change = manifest.check(root, files, full=False)
        proof = {"status": "FAIL" if change else "PASS", "digest": canonical_digest(files),
                 **({"cause": change} if change else {})}
        return _evaluate(root, contract, final, chains, proof)
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OverflowError, RuntimeError, OSError) as exc:
        data = final if isinstance(final, dict) else {}
        frozen = contract if isinstance(contract, dict) else {}
        identity = {key: frozen.get(key) if isinstance(frozen.get(key), str) else None
                    for key in ("campaign_id", "code_head", "contract_digest")}
        cutoff, seal = data.get("cutoff_utc"), data.get("stop_seal_digest")
        return receipt(identity, cutoff if isinstance(cutoff, str) else None, seal if _digest(seal) else None, {
            "evidence": {"status": "FAIL", "cause": f"MALFORMED_CLOSE_EVIDENCE:{type(exc).__name__}"},
        })


def _evaluate(root, contract, final, chains, manifest_proof):
    """Use positive checks for each mandatory proof. No default success or optional bypass."""
    reports = root / "reports"
    seal, replay, outcome, coverage, cleanup, budget = (_read(reports / f"{name}.json") for name in ARTIFACTS)
    cid = contract["campaign_id"]
    cutoff = final.get("cutoff_utc")
    proofs = {}

    def check(name, data, ok):
        item = {"status": "PASS" if ok else "FAIL"}
        if data:
            item["digest"] = canonical_digest(data)
        if not ok:
            cause = data.get("reason") or data.get("report_error") or data.get("error")
            state = data.get("status")
            item["cause"] = cause or (state if state not in (None, "MATCH", "COMPLETE") else
                                      "MISSING" if not data else "INVALID_OR_INCONSISTENT")
        proofs[name] = item

    seal_digest = final.get("stop_seal_digest")
    check("stop_seal", seal, bool(cutoff) and cutoff == seal.get("cutoff_utc") == canonical_utc(cutoff)
          and cid == seal.get("campaign_id") == final.get("campaign_id")
          and seal.get("contract_digest") == contract["contract_digest"]
          and (seal.get("code") or {}).get("head") == contract["code_head"]
          and seal_digest == seal.get("seal_digest") == canonical_digest(
              {k: v for k, v in seal.items() if k != "seal_digest"}))
    rows = replay.get("chains")
    check("replay", replay, replay.get("campaign_id") == cid
          and replay.get("status") == final.get("replay_status") == "MATCH"
          and isinstance(rows, dict) and bool(chains) and set(rows) == set(chains)
          and all(isinstance(rows[c], dict) and rows[c].get("status") == "MATCH" for c in chains))
    register = final.get("candidate_register") or {}
    check("candidate_register", register, register.get("status") == "COMPLETE"
          and register.get("sync_complete") is True and _zero(register.get("dropped_writes"))
          and register.get("receipt_errors") == [] and (root / REGISTER_FILENAME).is_file()
          and drop_receipts_clear(root / REGISTER_FILENAME))
    worker_error = final.get("outcome_reference_error") or outcome.get("worker_error") or outcome.get("report_error")
    check("reference_worker", {"error": worker_error, "worker_running": outcome.get("worker_running")},
          not worker_error and outcome.get("worker_running") is False
          and (root / "outcome-reference.sqlite3").is_file())
    for name, key, required in (
        ("discard_sample", "discard_sample", ("draw_digest", "point_digest")),
        ("reference_scheduler", "scheduler_evidence", ("input_output_digest",)),
    ):
        data = final.get(name) or {}
        if name == "discard_sample":
            valid = (data.get("version") == sample.contract_version(contract) and data.get("cohort") == sample.COHORT
                     and isinstance(data.get("strata"), list))
        else:
            valid = data.get("scheduler") == "v2"
            if contract["policy"].get("liquidity_loss_verification"):
                required += ("liquidity_lookup_digest",)
        check(name, data, valid and data.get("status") == "COMPLETE" and data.get("cutoff_utc") == cutoff
              and data == outcome.get(key) and all(_digest(data.get(k)) for k in required))
    expected = {(c, k, h // 60) for c in chains for k in ("admitted", sample.COHORT) for h in sample.HORIZONS}
    rows = coverage.get("rows") or []
    check("reference_coverage", coverage, coverage.get("status") == "COMPLETE"
          and coverage.get("cutoff_utc") == cutoff and canonical_digest(coverage) == final.get("reference_coverage_digest")
          and (not contract["policy"].get("liquidity_adjudication")
               or diagnostics.complete(coverage, contract["policy"]))
          and len(rows) == len(expected)
          and {(r.get("chain"), r.get("cohort"), r.get("horizon_minutes")) for r in rows} == expected)
    check("identity", {"failures": final.get("identity_failures"), "duplicates": final.get("duplicate_finals"),
                       "heads": final.get("evidence_prefix_heads")},
          _zero(final.get("identity_failures")) and _zero(final.get("duplicate_finals"))
          and final.get("identity_status") == "MATCH"
          and bool(final.get("evidence_prefix_heads")) and final["evidence_prefix_heads"] == seal.get("evidence_prefix_heads"))
    check("temporal", {"violations": final.get("temporal_violations"), "checked": final.get("temporal_checked")},
          final.get("temporal_status") == "COMPLETE" and _zero(final.get("temporal_violations"))
          and type(final.get("temporal_checked")) is int
          and final["temporal_checked"] > 0
          and (manifest.campaign_paths(root).feature_root / "feature-evidence.sqlite3").is_file())
    drain = final.get("drain") or {}
    check("drain", drain, drain.get("admission_closed") is True and drain.get("blocking_total_complete") is True
          and drain.get("boundary_utc") == cutoff and _zero(drain.get("blocking_total"))
          and _zero(drain.get("admitted_delta")))
    provider = drain.get("provider_activity") or {}
    check("provider", provider, _zero(provider.get("requests_in_flight")))
    check("pending", {"pending": final.get("pending"), "unresolved": cleanup.get("unresolved_pending_work")},
          _zero(final.get("pending")) and _zero(cleanup.get("unresolved_pending_work")))
    databases = cleanup.get("databases") or {}
    present = [row for row in databases.values() if row.get("status") != "ABSENT"]
    check("sqlite", cleanup, cleanup.get("campaign_id") == cid and cleanup.get("reason") is None
          and cleanup.get("sqlite_integrity_failures") == [] and cleanup.get("sqlite_diagnostic_errors") == {}
          and bool(present) and all(row.get("quick_check") == row.get("integrity_check") == "ok" for row in present))
    check("sidecars", {"residual": cleanup.get("residual_sidecars")}, cleanup.get("residual_sidecars") == []
          and final.get("cleanup_residual_sidecars") == [] and bool(present)
          and all(row.get("wal_present") is False and row.get("shm_present") is False for row in present))
    check("processes", {"writers": cleanup.get("open_writers"), "orphans": cleanup.get("orphan_processes")},
          _zero(cleanup.get("open_writers")) and cleanup.get("orphan_processes") == [])
    try:
        coherent = _coherent_budget(budget, contract, seal_digest)
    except (KeyError, IndexError, AttributeError, TypeError, ValueError, ArithmeticError):
        coherent = False
    check("budget", budget, coherent)
    if isinstance(budget.get("phases"), list) and len(budget["phases"]) == len(PHASES):
        try:
            duration = _cleanup_duration(budget)
            reserve = budget["cleanup_report_reserve_seconds"]
            if budget.get("reserve_failure") == RESERVE_UNAVAILABLE:
                proofs["budget"]["cause"] = RESERVE_UNAVAILABLE
            elif duration > reserve:
                proofs["budget"]["cause"] = "CLEANUP_REPORT_RESERVE_EXCEEDED"
            proofs["budget"].update(cleanup_report_seconds=duration, cleanup_report_reserve_seconds=reserve)
        except (KeyError, TypeError, ArithmeticError):
            pass
    proofs["evidence_manifest"] = manifest_proof
    return receipt(contract, cutoff, seal_digest, proofs)


def verification_error(root, contract, lifecycle, chains, *, full, publication=None):
    """Recheck the linked receipt even if a cached readiness report says ready."""
    try:
        if publication is None and not (root / manifest.PUBLICATION).exists():
            # A concurrent replay must not record a permanent CHANGED cause
            # while the manager is publishing a valid CLOSED receipt.
            pending = _read(root / manifest.INTENT)
            receipt = lifecycle.get("certification")
            if (lifecycle.get("state") == "CLOSED" and lifecycle.get("certification_verdict") == "PASS"
                    and isinstance(receipt, dict) and _digest(pending.get("receipt_digest"))
                    and pending["receipt_digest"] == receipt.get("digest")
                    and pending.get("sha256") and not pending.get("failure")):
                return PENDING
        final = _read(root / "reports/final-report.json")
        cert = final.get("certification") or {}
        finalization = _read(root / "reports/finalization.json")
        if not (contract["policy"].get("close_certification") is True
                and lifecycle.get("state") == "CLOSED" and lifecycle.get("campaign_id") == contract["campaign_id"]
                and finalization.get("campaign_id") == contract["campaign_id"]
                and finalization.get("admission_closed") is True
                and finalization.get("finalization_status") == "COMPLETE"
                and finalization.get("finalization_phase") == "CLOSED"
                and finalization.get("stop_seal_digest") == final.get("stop_seal_digest")
                and contract["contract_digest"] == canonical_digest(
                    {k: v for k, v in contract.items() if k != "contract_digest"})
                and lifecycle.get("certification_verdict") == finalization.get("certification_verdict") == "PASS"
                and cert.get("verdict") == "PASS" and cert == lifecycle.get("certification")
                and cert == finalization.get("certification")):
            return FAILED
        proof = cert["proofs"]["evidence_manifest"]
        files = manifest.load(root)
        if publication is None:
            publication = _read(root / manifest.PUBLICATION)
        if (proof["digest"] != canonical_digest(files) or publication.get("receipt_digest") != cert["digest"]
                or publication.get("digest") != canonical_digest({k: v for k, v in publication.items() if k != "digest"})):
            return "CHANGED:MANIFEST_DIGEST"
        change = (manifest.check(root, files, full=full)
                  or manifest.check(root, publication["files"], full=full, carriers=True))
        if change:
            return f"CHANGED:{change}"
        if cert != _evaluate(root, contract, final, chains, {"status": "PASS", "digest": proof["digest"]}):
            return "CHANGED:RECEIPT"
        return None
    except (OSError, KeyError, IndexError, ValueError, TypeError, AttributeError, RuntimeError, ArithmeticError) as error:
        return f"CHANGED:{type(error).__name__}"


def verified(root, contract, lifecycle, chains, *, full=True):
    return verification_error(root, contract, lifecycle, chains, full=full) is None


def replay_result(root, contract, lifecycle, chains):
    """Only the independent full-scope report for this exact close can clear readiness."""
    try:
        path = manifest.campaign_paths(root).readiness_root / "offline-replay.json"
        path.stat()
        if path.resolve() != path:
            return "ERROR", None
    except FileNotFoundError:
        return "pending", None
    except (IndexError, ValueError, OSError, RuntimeError):
        return "ERROR", None
    data = _read(path)
    try:
        head = contract["code_head"]
        # A recorded full check can detect changes invisible to stat alone.
        proof = data.get("certification") or {}
        cause = proof.get("cause")
        if (data.get("status") == "ERROR" and isinstance(cause, str) and cause.startswith("CHANGED:")
                and data.get("campaign_id") == contract["campaign_id"] and data.get("code_head") == head
                and proof.get("digest") == lifecycle["certification"]["digest"]):
            return "ERROR", cause
        if (data["schema_version"] == "m3m3-offline-replay/v1"
                and data["campaign_id"] == contract["campaign_id"] and data["campaign_state"] == "CLOSED"
                and data.get("chain_scope", list(chains)) == list(chains)
                and data["code_head"] == head and data["executed_code_head"] == head.lower()
                and data["code_head_match"] is True and data["sources_unchanged"] is True
                and data["executed_tree_clean"] is True
                and data["status"] == "MATCH" and set(data["chains"]) == set(chains)
                and all(data["chains"][chain]["status"] == "MATCH" for chain in chains)
                and data["certification"]["digest"] == lifecycle["certification"]["digest"]
                and all(data[key]["status"] == "MATCH"
                        for key in ("certification", "discard_sample", "reference_scheduler"))):
            return "MATCH", None
    except (AttributeError, KeyError, TypeError):
        pass
    return "ERROR", None


def classification_blocker(root):
    path = root / "classification.json"
    try:
        path.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        return "CAMPAIGN_CLASSIFICATION_UNREADABLE"
    verdict = _read(path).get("classification")
    if not isinstance(verdict, str) or not verdict.strip():
        return "CAMPAIGN_CLASSIFICATION_UNREADABLE"
    verdict = verdict.strip().upper()
    return f"CAMPAIGN_{verdict}" if verdict in {"INVALID", "ABORTED"} else None


def require_reassessment(root, contract, lifecycle, chains):
    if blocker := classification_blocker(root):
        raise ValueError(blocker)
    error = verification_error(root, contract, lifecycle, chains, full=True)
    if error:
        raise ValueError(FAILED if error == FAILED else f"{FAILED}:{error}")
    replay, _ = replay_result(root, contract, lifecycle, chains)
    if replay != "MATCH":
        raise ValueError(REPLAY_PENDING if replay == "pending" else REPLAY_ERROR)


def readiness_blocker(fields):
    if not fields:
        return None
    if fields.get("classification_blocker"):
        return fields["classification_blocker"]
    if fields["certification_verdict"] != "PASS":
        return PENDING if fields["certification_verdict"] == "PENDING" else FAILED
    if fields.get("independent_replay") != "MATCH":
        return REPLAY_PENDING if fields.get("independent_replay") == "pending" else REPLAY_ERROR
    return None


def status_fields(root, contract, lifecycle, chains):
    policy = contract.get("policy", {})
    if not isinstance(policy, dict) or type(policy.get("close_certification", False)) is not bool:
        return {"certification_verdict": "FAIL"}
    if not (policy.get("close_certification") or "certification" in lifecycle):
        return {}
    blocker = classification_blocker(root)
    extra = {"classification_blocker": blocker} if blocker else {}
    if lifecycle.get("state") not in {"CLOSED", "FAILED"} and not (root / manifest.PUBLICATION).is_file():
        return {"certification_verdict": "PENDING", **extra}
    error = verification_error(root, contract, lifecycle, chains, full=False)
    if error == PENDING:
        return {"certification_verdict": "PENDING", **extra}
    replay, recorded_change = replay_result(root, contract, lifecycle, chains)
    error = error or recorded_change
    summary = f"verified at close; independent replay: {replay}"
    if error:
        if error == FAILED and (root / manifest.PUBLICATION).is_file():
            error = "CHANGED:RECEIPT_OR_CONTRACT"
        summary = f"{error}; independent replay: {replay}"
    return {"certification_verdict": "FAIL" if error else "PASS",
            **extra, "certification_summary": summary, "independent_replay": replay,
            **({"certification_cause": error} if error else {})}
