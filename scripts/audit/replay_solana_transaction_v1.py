"""Replay standard Solana transaction evidence from local JSON only."""
import argparse
import hashlib
from pathlib import Path
import re
import sys

if __package__ in (None, ""):
    repository_root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repository_root))
    sys.path.insert(0, str(repository_root / "src"))

from m3m3.events.solana_transaction_v1 import solana_address, solana_signature
from m3m3.ingestion.evm.wallet_v1 import canonical_json, decode_json
from m3m3.ingestion.solana.transaction_v1 import (
    parse_get_transaction_response, project_solana_wallet_deltas,
)
CAPTURE_SCHEMA = "solana-transaction-capture/v1"
GET_TRANSACTION_CONFIG = {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}
SUPPORTED_CAPTURE_CONFIGS = (
    {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0},
    GET_TRANSACTION_CONFIG,
)
REPORT_SCHEMA = "solana-transaction-replay/v1"


def _responses(path):
    raw = path.read_bytes()
    value = decode_json(raw)
    if isinstance(value, dict) and value.get("schema_version") == CAPTURE_SCHEMA:
        payload = {key: value[key] for key in ("schema_version", "chain", "query", "entries")}
        if (set(value) != set(payload) | {"payload_hash"}
                or value.get("chain") != "solana:mainnet"
                or not isinstance(value.get("query"), dict)
                or value["query"].get("config") not in SUPPORTED_CAPTURE_CONFIGS
                or value.get("payload_hash") != hashlib.sha256(canonical_json(payload)).hexdigest()
                or not isinstance(value.get("entries"), list)):
            raise ValueError("invalid Solana transaction capture")
        result = []
        for entry in value["entries"]:
            if not isinstance(entry, dict) or set(entry) != {
                    "signature", "response", "raw_response_hash", "canonical_response_hash"}:
                raise ValueError("invalid capture entry")
            signature = solana_signature(entry["signature"])
            encoded = canonical_json(entry["response"])
            if (entry["canonical_response_hash"] != hashlib.sha256(encoded).hexdigest()
                    or not isinstance(entry["raw_response_hash"], str)
                    or not re.fullmatch(r"[0-9a-f]{64}", entry["raw_response_hash"])):
                raise ValueError("invalid response hash")
            result.append((encoded, signature))
        return result
    return [(raw, None)]


def replay_paths(paths, wallet_targets=None):
    wallet_targets = wallet_targets or {}
    targets = {solana_signature(signature): solana_address(wallet)
               for signature, wallet in wallet_targets.items()}
    files = set()
    for supplied in paths:
        path = Path(supplied).resolve()
        files.update(path.rglob("*.json") if path.is_dir() else [path])
    report = {
        "schema_version": REPORT_SCHEMA, "files_seen": len(files),
        "files_rejected": [], "transactions_processed": 0,
        "successful": 0, "failed": 0, "outer_instructions": 0,
        "inner_instructions": 0, "account_keys": 0, "loaded_account_keys": 0,
        "token_delta_statuses": dict.fromkeys(("INCREASE", "DECREASE", "ZERO"), 0),
        "token_account_lifecycle": dict.fromkeys((
            "PERSISTING", "ACCOUNT_APPEARED", "ACCOUNT_DISAPPEARED"), 0),
        "owner_conflicts": 0, "wallet_projections": [], "unused_wallet_targets": [],
        "evidences": [],
    }
    seen = set()
    for path in sorted(files):
        try:
            for raw, expected in _responses(path):
                evidence = parse_get_transaction_response(
                    raw, source_identifier=str(path), expected_signature=expected)
                if evidence.evidence_id in seen:
                    continue
                seen.add(evidence.evidence_id)
                report["transactions_processed"] += 1
                report["successful" if evidence.success else "failed"] += 1
                report["outer_instructions"] += len(evidence.outer_instructions)
                report["inner_instructions"] += len(evidence.inner_instructions)
                report["account_keys"] += len(evidence.ordered_account_keys)
                report["loaded_account_keys"] += sum(
                    item.source == "lookupTable" for item in evidence.ordered_account_keys)
                for delta in evidence.token_deltas:
                    report["token_delta_statuses"][delta.delta_status] += 1
                    report["token_account_lifecycle"][delta.lifecycle_status] += 1
                    report["owner_conflicts"] += int(delta.owner_status == "OWNER_CONFLICT")
                if evidence.signature in targets:
                    report["wallet_projections"].append(project_solana_wallet_deltas(
                        evidence, targets[evidence.signature]).to_dict())
                report["evidences"].append(evidence.to_dict())
        except (OSError, ValueError) as exc:
            report["files_rejected"].append({
                "source_reference": str(path), "reason": str(exc)})
    processed_signatures = {item["signature"] for item in report["evidences"]}
    report["unused_wallet_targets"] = sorted(set(targets) - processed_signatures)
    report["signatures"] = sorted(processed_signatures)
    return report


def _wallet_target(value):
    if "=" not in value:
        raise argparse.ArgumentTypeError("wallet target must be SIGNATURE=ADDRESS")
    signature, address = value.split("=", 1)
    try:
        return solana_signature(signature), solana_address(address)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path)
    parser.add_argument("--wallet", action="append", type=_wallet_target, default=[])
    args = parser.parse_args(argv)
    wallets = dict(args.wallet)
    if len(wallets) != len(args.wallet):
        parser.error("duplicate wallet target signature")
    report = replay_paths(args.inputs, wallets)
    print(canonical_json(report).decode())
    return 2 if report["files_rejected"] or not report["transactions_processed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
