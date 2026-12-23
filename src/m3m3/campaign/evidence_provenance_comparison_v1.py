"""Bounded provenance comparison for the shadow campaign manager."""
from __future__ import annotations

from contextlib import ExitStack
import json
import os
from pathlib import Path

from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.decision.evidence_provenance_contract_v1 import EvidenceStreamV1, EvidenceTimeV1
from m3m3.storage.evidence_provenance_comparison_v1 import (
    COMPARISON_REPORT_MAX_BYTES, COMPARISON_STORAGE_LIMIT, DEFAULT_MINIMUM_FREE_DISK_BYTES, attempt_comparison_v1,
    _legacy_reader, compare_feature_page_v1, compare_market_page_v1, comparison_storage_limited_v1,
    legacy_market_pending_v1, open_comparison_journal_v1,
    require_comparison_disk_reserve_v1,
)
from m3m3.storage.evidence_provenance_v1 import (
    FEATURE_STREAM, MARKET_STREAM, PAGE_ROWS, EvidenceHeadV1, EvidenceIntegrityErrorV1, _require, checkpoint_v1,
)

STRICT_MARKET_ROWS = 256
STRICT_FEATURE_ROWS = 2048
STRICT_GRAPH_PAGES = 256
STRICT_INTAKE_ROWS = 256


def write_comparison_report_v1(path: Path, report: dict, *, minimum_free_disk_bytes: int) -> None:
    payload = (json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
    _require(len(payload) <= COMPARISON_REPORT_MAX_BYTES, COMPARISON_STORAGE_LIMIT)
    directory = path.parent
    require_comparison_disk_reserve_v1(directory if directory.is_dir() else directory.parent, minimum_free_disk_bytes)
    directory.mkdir(exist_ok=True)
    # The campaign writer guard serializes publication. Reuse the staging file after a restart.
    temporary = path.with_name(f".{path.name}.write.tmp")
    try:
        with temporary.open("wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def compare_campaign_v1(feature, market_db, bridges, clock, *,
                        minimum_free_disk_bytes=DEFAULT_MINIMUM_FREE_DISK_BYTES, strict=False,
                        check_budget=None, should_yield=None, anchors=None, source_cuts=None,
                        market_excluded=()) -> dict:
    with ExitStack() as stack:
        report = {"mode": "STRICT" if strict else "COMPARISON", "feature_scan": {}, "producers": {}, "bridge": {}}
        paths = {MARKET_STREAM: market_db, FEATURE_STREAM: feature if strict else feature.path}
        journals = {}
        cuts = {}
        seen = {}

        def attempt(operation, action):
            return action() if strict else attempt_comparison_v1(operation, action)

        def stream_key(journal):
            return f"{journal.stream.store}:{journal.stream.stream}"

        def check_anchor(journal):
            prior = (anchors or {}).get(stream_key(journal))
            if prior is not None:
                try:
                    journal.anchor(EvidenceHeadV1(prior["sequence"], prior["digest"]))
                except EvidenceIntegrityErrorV1 as error:
                    error.record_id = prior.get("id")
                    raise

        def remember_head(journal, head):
            last = journal.at(head.sequence) if head.sequence else None
            seen[stream_key(journal)] = {"sequence": head.sequence, "digest": head.digest,
                                        "id": None if last is None else last.record_id}

        def open_source(stream):
            if not strict and comparison_storage_limited_v1(paths[stream]):
                report["producers"][stream.store] = {"status": "ERROR", "code": COMPARISON_STORAGE_LIMIT}
                return
            result = attempt(
                f"open.{stream.store}", lambda: stack.enter_context(
                    open_comparison_journal_v1(paths[stream], stream, readonly=True, strict=strict),
                ),
            )
            if isinstance(result, dict):
                report["producers"][stream.store] = result
            else:
                check_anchor(result)
                journals[stream] = result

        if strict:
            with _legacy_reader(market_db) as db:
                report["market_scan"] = compare_market_page_v1(
                    db, EvidenceTimeV1(clock(), "market_publication"),
                    minimum_free_disk_bytes=minimum_free_disk_bytes, strict=True,
                    through=None if source_cuts is None else source_cuts["market"], check_budget=check_budget,
                    limit=STRICT_MARKET_ROWS, should_yield=should_yield, excluded=market_excluded,
                )
        open_source(MARKET_STREAM)
        if check_budget is not None:
            check_budget()
        def scan_features():
            return compare_feature_page_v1(
                paths[FEATURE_STREAM], EvidenceTimeV1(clock(), "comparison"), journals,
                minimum_free_disk_bytes=minimum_free_disk_bytes, strict=strict,
                through=None if source_cuts is None else source_cuts["feature"], check_budget=check_budget,
                limit=STRICT_FEATURE_ROWS if strict else PAGE_ROWS, should_yield=should_yield,
            )

        report["feature_scan"] = scan_features() if strict else attempt_comparison_v1("feature_scan", scan_features)
        open_source(FEATURE_STREAM)
        for stream, journal in journals.items():
            head = attempt(f"head.{stream.store}", journal.head)
            report["producers"][stream.store] = head if isinstance(head, dict) else {
                "sequence": head.sequence, "digest": head.digest,
            }
            if isinstance(head, EvidenceHeadV1):
                cuts[stream] = head
                if strict:
                    remember_head(journal, head)
                    stack.enter_context(journal.cached_verification(journals, limit=STRICT_GRAPH_PAGES * PAGE_ROWS))
        market_pending = report["market_scan"]["pending"] if strict else (
            attempt_comparison_v1("market_scan_cursor", lambda: legacy_market_pending_v1(
                journals[MARKET_STREAM], market_db,
            )) if MARKET_STREAM in cuts else None
        )
        report["market_scan_pending"] = market_pending
        boundary = EvidenceTimeV1(clock(), "comparison_intake")
        for chain, bridge in bridges.items():
            if check_budget is not None:
                check_budget()
            owner = attempt(f"open.{chain}.bridge", lambda: stack.enter_context(
                open_comparison_journal_v1(
                    bridge if strict else bridge.state.path, EvidenceStreamV1("bridge", f"{chain}-mainnet"),
                    minimum_free_disk_bytes=minimum_free_disk_bytes, strict=strict,
                ),
            ))
            if isinstance(owner, dict):
                report["bridge"][chain] = owner
                continue
            if strict and owner.db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='ep_v1_state'",
            ).fetchone() is None:
                with owner.transaction():
                    pass
            check_anchor(owner)
            intake, proofs = {}, {}

            def receive(source, cut):
                if not strict:
                    return owner.intake_page(source, boundary, cut, journals)
                frontier = owner.state(f"intake:{source.stream.store}", {}).get("sequence", 0)
                _require(frontier <= cut.sequence, "INTAKE_HEAD_ROLLBACK")
                result = {"rows": 0, "scanned": 0, "frontier": frontier, "remaining": cut.sequence - frontier}
                batches = STRICT_GRAPH_PAGES * PAGE_ROWS // STRICT_INTAKE_ROWS
                for _ in range(batches):
                    if should_yield is not None and should_yield():
                        break
                    batch = owner.intake_page(source, boundary, cut, journals, limit=STRICT_INTAKE_ROWS,
                                              check_budget=check_budget, should_yield=should_yield)
                    result = {**batch, "rows": result["rows"] + batch["rows"],
                              "scanned": result["scanned"] + batch["scanned"]}
                    if not batch["rows"] or not batch["remaining"]:
                        break
                return result

            def certify(source, cut):
                if not strict:
                    return checkpoint_v1(owner, source, cut, journals)
                return checkpoint_v1(owner, source, cut, journals, page_limit=STRICT_GRAPH_PAGES,
                                     should_yield=should_yield, check_budget=check_budget)

            for stream, cut in cuts.items():
                if check_budget is not None:
                    check_budget()
                source = journals[stream]
                intake[stream.store] = attempt(f"intake.{chain}.{stream.store}", lambda: receive(source, cut))
                proofs[stream.store] = attempt(f"proof.{chain}.{stream.store}", lambda: certify(source, cut))
            proofs["intake"] = attempt(f"proof.{chain}.intake", lambda: certify(owner, owner.head()))
            if check_budget is not None:
                check_budget()
            if strict:
                remember_head(owner, owner.head())
            statuses = {result.get("status") for result in (*intake.values(), *proofs.values())}
            if ("ERROR" in statuses or len(cuts) != len(paths) or isinstance(market_pending, dict)
                    or report["feature_scan"].get("status") == "ERROR"):
                status = "ERROR"
            elif "FAILED" in statuses:
                status = "FAILED"
            elif ("PENDING" in statuses or market_pending or report["feature_scan"]["pending"]
                  or any(result["remaining"] for result in intake.values())):
                status = "PENDING"
            else:
                status = "MATCH"
            report["bridge"][chain] = {"status": status, "intake": intake, "proofs": proofs}
        if strict:
            report["anchors"] = seen
        return report
