"""Build pool-perspective swap legs from local captures. Reads files, prints JSON."""
import argparse
from collections import defaultdict
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.events.wallet_v1 import evidence_hash
from m3m3.ingestion.evm.pool_currency_v1 import (
    FACTORY_CAPTURE_SCHEMA, PoolCurrencyIndexV1, V3_METADATA_SCHEMA,
    V4_INITIALIZE_CAPTURE_SCHEMA, parse_factory_capture,
    parse_pool_currency_capture, parse_v3_metadata, parse_v4_initialize_capture,
)
from m3m3.ingestion.evm.transaction_legs_v1 import attribute_swap_legs
from m3m3.ingestion.evm.transaction_context_v1 import (
    CAPTURE_SCHEMA as TRANSACTION_CONTEXT_CAPTURE_SCHEMA,
    TransactionContextIndexV1, parse_transaction_context_capture,
)
from m3m3.ingestion.evm.wallet_v1 import (
    TRANSFER_TOPIC, _quantity, canonical_json, decode_json, evm_address,
)

REPORT_SCHEMA = "evm-transaction-leg-replay/v1"
REPORT_SCHEMAS = {
    "evm-recon/v1", "evm-swap-replay/v1", "evm-pool-currency-replay/v1",
    "evm-wallet-perspective-replay/v1", REPORT_SCHEMA,
}
RESOLUTION_STATUSES = ("RESOLVED", "PARTIAL", "UNRESOLVED", "CONFLICT")
CORRELATION_STATUSES = (
    "NO_TRANSFER_EVIDENCE", "ONE_EXACT_AMOUNT_CANDIDATE",
    "MULTIPLE_EXACT_AMOUNT_CANDIDATES", "NON_EXACT_CANDIDATES_ONLY",
    "NATIVE_NO_ERC20_TRANSFER", "TRANSFER_EVIDENCE_REJECTED",
)


def _transfer_rejection_positions(value, result):
    logs = value["rpc"]["receipt"]["result"]["logs"]
    positions = set()
    for rejection in result.swaps.rejections:
        position = rejection["log_position"]
        log = logs[position]
        topics = log.get("topics") if isinstance(log, dict) else None
        if isinstance(topics, list) and topics and str(topics[0]).lower() == TRANSFER_TOPIC:
            positions.add(position)
    return positions


def replay_paths(paths):
    files = set()
    for supplied in paths:
        path = Path(supplied).resolve()
        files.update(path.rglob("*.json") if path.is_dir() else [path])
    report = {
        "schema_version": REPORT_SCHEMA, "files_seen": len(files),
        "receipts_processed": 0, "metadata_processed": 0,
        "factory_captures_processed": 0, "v4_initialize_captures_processed": 0,
        "pool_evidences_processed": 0, "files_rejected": [], "files_ignored": [],
        "transaction_context_captures_processed": 0,
        "transaction_contexts_processed": 0,
        "transaction_context_counts": {"FOUND": 0, "MISSING": 0, "CONFLICT": 0},
        "transaction_context_mismatches": [],
        "evidence_rejections": [], "transfer_rejections": [], "sources": [],
        "upstream_logs_omitted": 0,
        "resolution_counts": dict.fromkeys(RESOLUTION_STATUSES, 0),
        "correlation_counts": dict.fromkeys(CORRELATION_STATUSES, 0),
        "legs_generated": 0, "currency_kind_counts": {"ERC20": 0, "NATIVE": 0},
        "pool_delta_counts": {"INCREASE": 0, "DECREASE": 0, "ZERO": 0},
        "transfer_candidates": 0, "attributions": [], "transactions": [],
    }
    index = PoolCurrencyIndexV1()
    context_index = TransactionContextIndexV1()
    swaps = []
    receipt_context = {}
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
                report["files_ignored"].append(
                    {"source_reference": source, "reason": "SUMMARY_NOT_RAW_EVIDENCE"})
                continue
            if schema == V3_METADATA_SCHEMA:
                evidence = parse_v3_metadata(raw)
                index.add(evidence)
                report["metadata_processed"] += 1
                report["sources"].append(
                    {"source_reference": source, "raw_evidence_hash": evidence.raw_evidence_hash})
                continue
            if schema == FACTORY_CAPTURE_SCHEMA:
                evidences = parse_factory_capture(raw)
                for evidence in evidences:
                    index.add(evidence)
                report["factory_captures_processed"] += 1
                report["sources"].append(
                    {"source_reference": source, "raw_evidence_hash": evidence_hash(raw)})
                continue
            if schema == V4_INITIALIZE_CAPTURE_SCHEMA:
                evidences = parse_v4_initialize_capture(raw)
                for evidence in evidences:
                    index.add(evidence)
                report["v4_initialize_captures_processed"] += 1
                report["sources"].append(
                    {"source_reference": source, "raw_evidence_hash": evidence_hash(raw)})
                continue
            if schema == TRANSACTION_CONTEXT_CAPTURE_SCHEMA:
                contexts = parse_transaction_context_capture(raw, source_reference=source)
                for context in contexts:
                    context_index.add(context)
                report["transaction_context_captures_processed"] += 1
                report["sources"].append(
                    {"source_reference": source, "raw_evidence_hash": evidence_hash(raw)})
                continue
            result = parse_pool_currency_capture(raw, source_reference=source)
            receipt = value["rpc"]["receipt"]["result"]
            receipt_observed = {}
            if "transactionIndex" in receipt:
                receipt_observed["transaction_index"] = _quantity(
                    receipt["transactionIndex"], "receipt transaction index")
            if "from" in receipt:
                receipt_observed["from_address"] = evm_address(receipt["from"])
            if "to" in receipt:
                receipt_observed["to_address"] = (
                    None if receipt["to"] is None else evm_address(receipt["to"]))
        except (OSError, ValueError) as exc:
            report["files_rejected"].append({"source_reference": source, "reason": str(exc)})
            continue
        report["receipts_processed"] += 1
        report["upstream_logs_omitted"] += result.swaps.upstream_logs_omitted
        report["sources"].append(
            {"source_reference": source, "raw_evidence_hash": result.swaps.raw_evidence_hash})
        transfer_rejections = _transfer_rejection_positions(value, result)
        for rejection in result.swaps.rejections:
            item = rejection | {"source_reference": source}
            (report["transfer_rejections"] if rejection["log_position"] in transfer_rejections
             else report["evidence_rejections"]).append(item)
        report["evidence_rejections"].extend(
            rejection | {"source_reference": source}
            for rejection in result.initialize_rejections)
        for swap in result.swaps.evidences:
            swaps.append(swap)
            receipt_context[(swap.evidence_id, swap.raw_evidence_hash)] = (
                result.swaps.transfers,
                bool(transfer_rejections or result.swaps.upstream_logs_omitted),
                receipt_observed,
            )
        for evidence in result.pool_evidences:
            index.add(evidence)
    report["pool_evidences_processed"] = len(index.evidences)
    report["transaction_contexts_processed"] = len(context_index.contexts)
    context_resolutions = {}
    for swap in swaps:
        key = (swap.chain, swap.tx_hash)
        if key in context_resolutions:
            continue
        resolution = context_index.resolve(*key)
        mismatched_fields = []
        if resolution.resolution_status == "FOUND":
            context = resolution.context
            if context.block_number != swap.block_number:
                mismatched_fields.append("block_number")
            receipt_observed = receipt_context[(swap.evidence_id, swap.raw_evidence_hash)][2]
            for field in ("transaction_index", "from_address", "to_address"):
                if field in receipt_observed and receipt_observed[field] != getattr(context, field):
                    mismatched_fields.append(field)
        if mismatched_fields:
            report["transaction_context_mismatches"].append({
                "chain": swap.chain, "tx_hash": swap.tx_hash,
                "fields": mismatched_fields,
                "reason": "RECEIPT_OR_SWAP_CONTEXT_MISMATCH",
            })
            context_resolutions[key] = ("CONFLICT", resolution, None)
            report["transaction_context_counts"]["CONFLICT"] += 1
        else:
            context_resolutions[key] = (
                resolution.resolution_status, resolution,
                resolution.context if resolution.resolution_status == "FOUND" else None)
            report["transaction_context_counts"][resolution.resolution_status] += 1
    transactions = defaultdict(list)
    transaction_transfers = {}
    transaction_receipt_hashes = {}
    for swap in sorted(swaps, key=lambda item: (
            item.tx_hash, item.log_index, item.evidence_id, item.raw_evidence_hash)):
        resolution = index.resolve(swap)
        _, _, context = context_resolutions[(swap.chain, swap.tx_hash)]
        transfers, transfer_rejected, _ = receipt_context[(swap.evidence_id, swap.raw_evidence_hash)]
        transaction_key = (swap.chain, swap.tx_hash)
        existing_transfers = transaction_transfers.setdefault(transaction_key, transfers)
        if existing_transfers != transfers:
            raise ValueError("one transaction has contradictory validated Transfer sets")
        existing_hash = transaction_receipt_hashes.setdefault(transaction_key, swap.raw_evidence_hash)
        if existing_hash != swap.raw_evidence_hash:
            raise ValueError("one transaction has contradictory receipt provenance")
        attribution = attribute_swap_legs(
            swap, resolution, transfers=transfers, pool_evidences=index.evidences,
            transfer_evidence_rejected=transfer_rejected,
            transaction_native_value_wei=None if context is None else context.value_wei,
            transaction_context_id=None if context is None else context.context_id,
        )
        report["resolution_counts"][resolution.resolution_status] += 1
        for leg in attribution.legs:
            report["legs_generated"] += 1
            report["currency_kind_counts"][leg.currency_kind] += 1
            report["pool_delta_counts"][leg.pool_delta] += 1
            report["correlation_counts"][leg.correlation_status] += 1
            report["transfer_candidates"] += len(leg.transfer_candidates)
        row = {"swap": swap.to_dict(), "resolution": resolution.to_dict(),
               "attribution": attribution.to_dict()}
        report["attributions"].append(row)
        transactions[(swap.chain, swap.tx_hash)].append({
            "swap_evidence_id": swap.evidence_id, "swap_log_index": swap.log_index,
            "leg_ids": [leg.leg_id for leg in attribution.legs],
        })
    transaction_rows = []
    for (chain, tx_hash), rows in sorted(transactions.items()):
        status, resolution, context = context_resolutions[(chain, tx_hash)]
        transaction_rows.append({
            "chain": chain, "tx_hash": tx_hash,
            "context_resolution": resolution.to_dict(),
            "effective_context_status": status,
            "transaction_native_value_wei": (
                None if context is None else str(context.value_wei)),
            "receipt_raw_evidence_hash": transaction_receipt_hashes[(chain, tx_hash)],
            "validated_transfers": list(transaction_transfers[(chain, tx_hash)]),
            "swaps": rows,
        })
    report["transactions"] = transaction_rows
    report["swap_evidences_processed"] = len(swaps)
    report["unique_swap_evidence_ids"] = sorted({swap.evidence_id for swap in swaps})
    report["unique_transaction_hashes"] = sorted(key[1] for key in transactions)
    report["pool_references"] = sorted({swap.emitter_address for swap in swaps})
    report["pool_ids"] = sorted({swap.pool_id for swap in swaps if swap.pool_id is not None})
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path,
                        help="local receipt, pool metadata, or capture files/directories")
    args = parser.parse_args(argv)
    try:
        report = replay_paths(args.inputs)
        print(canonical_json(report).decode())
        no_inputs = not (report["receipts_processed"] or report["metadata_processed"]
                         or report["factory_captures_processed"]
                         or report["v4_initialize_captures_processed"])
        return 2 if no_inputs or report["files_rejected"] or report["evidence_rejections"] else 0
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
