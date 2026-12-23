"""Resolve explicit pool currencies from local captures. Reads files, prints JSON."""
import argparse
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.ingestion.evm.pool_currency_v1 import (
    FACTORY_CAPTURE_SCHEMA, PoolCurrencyIndexV1, V3_METADATA_SCHEMA, V4_INITIALIZE_CAPTURE_SCHEMA,
    parse_factory_capture, parse_pool_currency_capture, parse_v3_metadata, parse_v4_initialize_capture,
)
from m3m3.events.wallet_v1 import evidence_hash
from m3m3.ingestion.evm.wallet_v1 import TRANSFER_TOPIC, canonical_json, decode_json

STATUSES = ("RESOLVED", "PARTIAL", "UNRESOLVED", "CONFLICT")
REPORT_SCHEMAS = {"evm-recon/v1", "evm-swap-replay/v1", "evm-pool-currency-replay/v1"}


def replay_paths(paths):
    files = set()
    for path in paths:
        path = Path(path).resolve()
        files.update(path.rglob("*.json") if path.is_dir() else [path])
    report = {
        "schema_version": "evm-pool-currency-replay/v1", "files_seen": len(files),
        "receipts_processed": 0, "metadata_processed": 0, "factory_captures_processed": 0,
        "factory_evidences": 0, "v4_initialize_captures_processed": 0, "initialize_evidences": 0,
        "receipts_failed": 0, "upstream_logs_omitted": 0, "files_rejected": [],
        "files_ignored": [], "evidence_rejections": [], "transfer_rejections": [], "sources": [],
        "counts": dict.fromkeys(STATUSES, 0),
        "by_kind": {kind: dict.fromkeys(STATUSES, 0) for kind in ("V3_STYLE", "V4_STYLE")},
        "resolutions": [],
    }
    index, swaps = PoolCurrencyIndexV1(), []
    for path in sorted(files):
        source = str(path)
        try:
            raw = path.read_bytes()
            value = decode_json(raw)
            if not isinstance(value, dict):
                raise ValueError("expected capture or metadata object")
            schema = value.get("schema_version")
            if schema is not None and not isinstance(schema, str):
                raise ValueError("schema_version must be a string")
            if schema in REPORT_SCHEMAS:
                report["files_ignored"].append({"source_reference": source, "reason": "SUMMARY_NOT_RAW_EVIDENCE"})
                continue
            if value.get("schema_version") == V3_METADATA_SCHEMA:
                evidence = parse_v3_metadata(raw)
                index.add(evidence)
                report["metadata_processed"] += 1
                report["sources"].append({"source_reference": source, "raw_evidence_hash": evidence.raw_evidence_hash})
                continue
            if value.get("schema_version") == FACTORY_CAPTURE_SCHEMA:
                evidences = parse_factory_capture(raw)
                for evidence in evidences:
                    index.add(evidence)
                report["factory_captures_processed"] += 1
                report["factory_evidences"] += len(evidences)
                report["sources"].append({"source_reference": source, "raw_evidence_hash": evidence_hash(raw)})
                continue
            if value.get("schema_version") == V4_INITIALIZE_CAPTURE_SCHEMA:
                evidences = parse_v4_initialize_capture(raw)
                for evidence in evidences:
                    index.add(evidence)
                report["v4_initialize_captures_processed"] += 1
                report["initialize_evidences"] += len(evidences)
                report["sources"].append({"source_reference": source, "raw_evidence_hash": evidence_hash(raw)})
                continue
            result = parse_pool_currency_capture(raw, source_reference=source)
        except (OSError, ValueError) as exc:
            report["files_rejected"].append({"source_reference": source, "reason": str(exc)})
            continue
        report["receipts_processed"] += 1
        report["receipts_failed"] += int(result.swaps.receipt_failed)
        report["upstream_logs_omitted"] += result.swaps.upstream_logs_omitted
        report["sources"].append({"source_reference": source, "raw_evidence_hash": result.swaps.raw_evidence_hash})
        logs = value["rpc"]["receipt"]["result"]["logs"]
        for rejection in result.swaps.rejections:
            log = logs[rejection["log_position"]]
            topics = log.get("topics") if isinstance(log, dict) else None
            is_transfer = isinstance(topics, list) and topics and str(topics[0]).lower() == TRANSFER_TOPIC
            category = "transfer_rejections" if is_transfer else "evidence_rejections"
            report[category].append(rejection | {"source_reference": source})
        report["evidence_rejections"].extend(r | {"source_reference": source} for r in result.initialize_rejections)
        swaps.extend(result.swaps.evidences)
        for evidence in result.pool_evidences:
            index.add(evidence)
        report["initialize_evidences"] += len(result.pool_evidences)
    for swap in sorted(swaps, key=lambda e: (e.evidence_id, e.raw_evidence_hash, e.source_reference or "")):
        resolution = index.resolve(swap)
        report["counts"][resolution.resolution_status] += 1
        report["by_kind"][swap.evidence_kind][resolution.resolution_status] += 1
        report["resolutions"].append(resolution.to_dict() | {"swap": swap.to_dict()})
    report["swap_evidences_processed"] = len(swaps)
    report["unique_swap_evidence_ids"] = sorted({e.evidence_id for e in swaps})
    report["pool_mappings"] = index.mappings()
    report["pool_evidence_ids"] = [e.evidence_id for e in index.evidences]
    report["conflicting_pool_keys"] = [m["pool_key"] for rows in report["pool_mappings"].values() for m in rows if m["conflict"]]
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="*", type=Path, help="receipt files or directories")
    parser.add_argument("--metadata", nargs="+", type=Path, default=[], help="archived V3 call observations")
    parser.add_argument("--factory-events", nargs="+", type=Path, default=[], help="archived factory eth_getLogs captures")
    parser.add_argument("--initialize", nargs="+", type=Path, default=[], help="receipt captures containing Initialize logs")
    args = parser.parse_args(argv)
    paths = args.captures + args.metadata + args.factory_events + args.initialize
    if not paths:
        parser.error("at least one local input is required")
    try:
        report = replay_paths(paths)
        print(canonical_json(report).decode())
        no_inputs = not (report["receipts_processed"] or report["metadata_processed"]
                         or report["factory_captures_processed"] or report["v4_initialize_captures_processed"])
        return 2 if no_inputs or report["files_rejected"] or report["evidence_rejections"] else 0
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
