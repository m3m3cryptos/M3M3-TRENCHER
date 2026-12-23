"""Replay explicit wallet perspectives from local EVM evidence only."""
import argparse
from pathlib import Path
import sys

if __package__ in (None, ""):
    repository_root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repository_root))
    sys.path.insert(0, str(repository_root / "src"))

from m3m3.events.evm_swap_v1 import EvmSwapEvidenceV1
from m3m3.events.evm_transaction_context_v1 import EvmTransactionContextV1
from m3m3.events.evm_transaction_leg_v1 import EvmSwapLegV1, EvmTransferCandidateV1
from m3m3.ingestion.evm.wallet_perspective_v1 import attribute_wallet_perspective
from m3m3.ingestion.evm.wallet_v1 import _hex_data, canonical_json, evm_address
from scripts.audit.replay_evm_transaction_legs_v1 import replay_paths as replay_leg_paths

REPORT_SCHEMA = "evm-wallet-perspective-replay/v1"


def _context(value):
    fields = dict(value)
    fields.pop("context_id")
    fields["value_wei"] = int(fields["value_wei"])
    return EvmTransactionContextV1(**fields)


def _swap(value):
    fields = dict(value)
    for name in ("evidence_id", "token0_address", "token1_address", "protocol"):
        fields.pop(name)
    for name in ("amount0_raw", "amount1_raw", "sqrt_price_x96", "liquidity"):
        fields[name] = int(fields[name])
    return EvmSwapEvidenceV1(**fields)


def _leg(value):
    fields = dict(value)
    fields.pop("leg_id")
    fields["amount_raw"] = int(fields["amount_raw"])
    fields["absolute_amount_raw"] = int(fields["absolute_amount_raw"])
    fields["resolution_evidence_ids"] = tuple(fields["resolution_evidence_ids"])
    fields["transfer_candidates"] = tuple(EvmTransferCandidateV1(
        transfer_log_index=item["transfer_log_index"], token_emitter=item["token_emitter"],
        from_address=item["from_address"], to_address=item["to_address"],
        raw_amount=int(item["raw_amount"]), relative_position=item["relative_position"],
        exact_amount_match=item["exact_amount_match"],
        address_touch=tuple(item["address_touch"]),
    ) for item in fields["transfer_candidates"])
    return EvmSwapLegV1(**fields)


def replay_paths(paths, target_wallets):
    if not isinstance(target_wallets, dict) or not target_wallets:
        raise ValueError("explicit tx_hash -> wallet_address targets are required")
    targets = {
        _hex_data(tx_hash, 32, "target transaction hash"): evm_address(wallet)
        for tx_hash, wallet in target_wallets.items()
    }
    leg_report = replay_leg_paths(paths)
    report = {
        "schema_version": REPORT_SCHEMA,
        "transactions_seen": len(leg_report["transactions"]),
        "targets_supplied": len(targets), "missing_targets": [], "unused_targets": [],
        "context_unavailable": [], "perspectives_created": 0,
        "direct_erc20_in": 0, "direct_erc20_out": 0, "self_transfers": 0,
        "top_level_native_in": 0, "top_level_native_out": 0,
        "top_level_native_self": 0, "candidate_related_legs": 0,
        "exact_amount_related_legs": 0, "swap_sender_matches": 0,
        "v3_recipient_matches": 0, "coverage_counts": dict.fromkeys((
            "DIRECT_ERC20_EVIDENCE", "TOP_LEVEL_NATIVE_EVIDENCE",
            "MIXED_DIRECT_EVIDENCE", "NO_DIRECT_WALLET_FLOW",
            "INCOMPLETE_NATIVE_VISIBILITY"), 0),
        "currencies_with_direct_flow": [], "perspectives": [],
        "leg_replay_summary": {
            "swaps": leg_report["swap_evidences_processed"],
            "legs": leg_report["legs_generated"],
            "context_counts": leg_report["transaction_context_counts"],
            "files_rejected": leg_report["files_rejected"],
            "evidence_rejections": leg_report["evidence_rejections"],
        },
    }
    seen_targets, direct_currencies = set(), set()
    for transaction in leg_report["transactions"]:
        tx_hash = transaction["tx_hash"]
        if tx_hash not in targets:
            report["missing_targets"].append(tx_hash)
            continue
        seen_targets.add(tx_hash)
        resolution = transaction["context_resolution"]
        if transaction["effective_context_status"] != "FOUND" or resolution["context"] is None:
            report["context_unavailable"].append(tx_hash)
            continue
        context = _context(resolution["context"])
        attribution_rows = [row for row in leg_report["attributions"]
                            if row["swap"]["tx_hash"] == tx_hash
                            and row["swap"]["chain"] == transaction["chain"]]
        swaps = tuple(_swap(row["swap"]) for row in attribution_rows)
        legs = tuple(_leg(leg) for row in attribution_rows
                     for leg in row["attribution"]["legs"])
        perspective = attribute_wallet_perspective(
            wallet_address=targets[tx_hash], context=context, swaps=swaps, legs=legs,
            transfers=tuple(transaction["validated_transfers"]),
            receipt_raw_evidence_hash=transaction["receipt_raw_evidence_hash"],
        )
        report["perspectives_created"] += 1
        for flow in perspective.direct_erc20_flows:
            if flow.direction == "IN":
                report["direct_erc20_in"] += 1
            elif flow.direction == "OUT":
                report["direct_erc20_out"] += 1
            else:
                report["self_transfers"] += 1
            direct_currencies.add(flow.currency_address)
            report["candidate_related_legs"] += len(flow.candidate_related_leg_ids)
            report["exact_amount_related_legs"] += len(flow.exact_amount_related_leg_ids)
        for flow in perspective.top_level_native_flows:
            key = {"TOP_LEVEL_NATIVE_IN": "top_level_native_in",
                   "TOP_LEVEL_NATIVE_OUT": "top_level_native_out",
                   "TOP_LEVEL_NATIVE_SELF": "top_level_native_self"}[flow.direction]
            report[key] += 1
        report["swap_sender_matches"] += sum(
            item.wallet_matches_swap_sender for item in perspective.swap_address_matches)
        report["v3_recipient_matches"] += sum(
            item.wallet_matches_v3_recipient for item in perspective.swap_address_matches)
        for flag in perspective.coverage_flags:
            report["coverage_counts"][flag] += 1
        report["perspectives"].append(perspective.to_dict())
    report["missing_targets"].sort()
    report["context_unavailable"].sort()
    report["unused_targets"] = sorted(set(targets) - seen_targets)
    report["currencies_with_direct_flow"] = sorted(direct_currencies)
    report["transactions_requiring_internal_evidence"] = sorted(
        item["tx_hash"] for item in report["perspectives"]
        if ("NATIVE_INTERNAL_FLOW_UNOBSERVED" in item["limitations"]
            or "NO_DIRECT_WALLET_FLOW" in item["coverage_flags"]))
    relevant = len(report["transactions_requiring_internal_evidence"])
    total = report["perspectives_created"]
    report["sample_decision"] = {
        "choice": "B" if total and relevant * 4 >= total else "A",
        "criterion": "B_WHEN_AT_LEAST_25_PERCENT_REQUIRE_INTERNAL_FLOW_EVIDENCE",
        "transactions_requiring_internal_evidence": relevant,
        "perspectives_evaluated": total,
    }
    return report


def _target(value):
    if "=" not in value:
        raise argparse.ArgumentTypeError("target must be TX_HASH=WALLET_ADDRESS")
    tx_hash, wallet = value.split("=", 1)
    try:
        return _hex_data(tx_hash, 32, "target transaction hash"), evm_address(wallet)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path)
    parser.add_argument("--target", action="append", type=_target, required=True,
                        metavar="TX_HASH=WALLET_ADDRESS")
    args = parser.parse_args(argv)
    targets = dict(args.target)
    if len(targets) != len(args.target):
        parser.error("duplicate target transaction hash")
    report = replay_paths(args.inputs, targets)
    print(canonical_json(report).decode())
    incomplete = (report["missing_targets"] or report["unused_targets"]
                  or report["context_unavailable"]
                  or report["leg_replay_summary"]["files_rejected"]
                  or report["leg_replay_summary"]["evidence_rejections"])
    return 2 if incomplete else 0


if __name__ == "__main__":
    raise SystemExit(main())
