"""Replay local receipt captures into ABI evidence. No network or database IO."""
import argparse
from collections import Counter
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.ingestion.evm.swap_v1 import parse_swap_capture
from m3m3.ingestion.evm.wallet_v1 import canonical_json


def replay_paths(paths, *, chain=None):
    files = set()
    for path in paths:
        path = Path(path).resolve()
        if path.is_dir():
            files.update(path.rglob("*.json"))
        else:
            files.add(path)
    report = {"schema_version": "evm-swap-replay/v1", "files_seen": len(files),
              "receipts_processed": 0, "receipts_failed": 0, "receipts_rejected": 0,
              "V3_STYLE": 0, "V4_STYLE": 0, "malformed_logs": 0,
              "upstream_logs_omitted": 0, "errors": [], "evidences": [], "sources": []}
    emitters, ignored, transactions = Counter(), Counter(), set()
    for path in sorted(files):
        try:
            result = parse_swap_capture(path.read_bytes(), chain=chain, source_reference=str(path))
        except (OSError, ValueError) as exc:
            report["receipts_rejected"] += 1
            report["errors"].append({"source_reference": str(path), "reason": str(exc)})
            continue
        report["receipts_processed"] += 1
        report["receipts_failed"] += int(result.receipt_failed)
        report["malformed_logs"] += len(result.rejections)
        report["upstream_logs_omitted"] += result.upstream_logs_omitted
        report["sources"].append({"source_reference": str(path), "raw_evidence_hash": result.raw_evidence_hash,
                                  "logs_processed": result.logs_processed, "rejections": list(result.rejections)})
        ignored.update(result.ignored_topics)
        for evidence in result.evidences:
            report[evidence.evidence_kind] += 1
            emitters[evidence.emitter_address] += 1
            transactions.add(evidence.tx_hash)
            report["evidences"].append(evidence.to_dict() | {"correlated_transfers": result.correlated_transfers(evidence)})
    report["emitters"] = dict(sorted(emitters.items()))
    report["tx_hashes"] = sorted(transactions)
    report["ignored_topics"] = dict(sorted(ignored.items()))
    report["unique_evidence_count"] = len({e["evidence_id"] for e in report["evidences"]})
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path, help="receipt capture file(s) or directories")
    parser.add_argument("--chain", help="explicit namespace; default eip155:<capture chain_id>")
    args = parser.parse_args(argv)
    try:
        report = replay_paths(args.captures, chain=args.chain)
        print(canonical_json(report).decode())
        return 2 if not report["files_seen"] or report["receipts_rejected"] or report["malformed_logs"] else 0
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
