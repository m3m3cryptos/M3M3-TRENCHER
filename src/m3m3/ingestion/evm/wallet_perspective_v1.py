"""Pure wallet-relative observations from validated transaction evidence."""
from collections import defaultdict

from m3m3.events.evm_swap_v1 import EvmSwapEvidenceV1
from m3m3.events.evm_transaction_context_v1 import EvmTransactionContextV1
from m3m3.events.evm_transaction_leg_v1 import EvmSwapLegV1
from m3m3.events.evm_wallet_perspective_v1 import (
    COVERAGE_FLAGS, EvmDirectErc20FlowV1, EvmTopLevelNativeFlowV1,
    EvmTransferSwapPositionV1, EvmWalletCurrencyFlowV1,
    EvmWalletPerspectiveV1, EvmWalletSwapAddressMatchV1,
)
from .transaction_legs_v1 import _raw_transfer_amount
from .wallet_v1 import evm_address


def _validated_inputs(context, swaps, legs, receipt_raw_evidence_hash):
    if not isinstance(context, EvmTransactionContextV1):
        raise ValueError("validated transaction context required")
    if (type(swaps) is not tuple or not swaps
            or any(not isinstance(item, EvmSwapEvidenceV1) for item in swaps)):
        raise ValueError("nonempty immutable validated swaps required")
    if (type(legs) is not tuple or not legs
            or any(not isinstance(item, EvmSwapLegV1) for item in legs)):
        raise ValueError("nonempty immutable validated legs required")
    if any(item.chain != context.chain or item.tx_hash != context.tx_hash for item in swaps + legs):
        raise ValueError("all evidence must have the exact context chain and transaction hash")
    swap_ids = {item.evidence_id for item in swaps}
    if any(leg.swap_evidence_id not in swap_ids for leg in legs):
        raise ValueError("every leg must belong to a supplied swap")
    if any(leg.transaction_context_id != context.context_id for leg in legs):
        raise ValueError("every leg must reference the supplied transaction context")
    if (not isinstance(receipt_raw_evidence_hash, str)
            or len(receipt_raw_evidence_hash) != 64
            or any(character not in "0123456789abcdef" for character in receipt_raw_evidence_hash)):
        raise ValueError("receipt evidence SHA-256 required")


def _direct_flows(context, wallet, swaps, legs, transfers, receipt_raw_evidence_hash):
    result, seen_indexes = [], set()
    for transfer in transfers:
        if not isinstance(transfer, dict):
            raise ValueError("validated Transfer dictionaries required")
        index = transfer.get("log_index")
        if type(index) is not int or index < 0 or index in seen_indexes:
            raise ValueError("unique nonnegative Transfer log indexes required")
        seen_indexes.add(index)
        token = evm_address(transfer.get("token_emitter"))
        from_address = evm_address(transfer.get("from"))
        to_address = evm_address(transfer.get("to"))
        amount = _raw_transfer_amount(transfer.get("raw_amount"))
        if from_address != wallet and to_address != wallet:
            continue
        direction = ("SELF_TRANSFER" if from_address == wallet and to_address == wallet
                     else "OUT" if from_address == wallet else "IN")
        candidates = tuple(sorted(
            (leg for leg in legs if leg.currency_kind == "ERC20"
             and leg.currency_address == token), key=lambda leg: leg.leg_id))
        exact = tuple(leg for leg in candidates if leg.absolute_amount_raw == amount)
        positions = tuple(EvmTransferSwapPositionV1(
            swap_evidence_id=swap.evidence_id, swap_log_index=swap.log_index,
            relative_position="BEFORE_SWAP" if index < swap.log_index else "AFTER_SWAP",
        ) for swap in sorted(swaps, key=lambda item: (item.log_index, item.evidence_id)))
        result.append(EvmDirectErc20FlowV1(
            chain=context.chain, tx_hash=context.tx_hash, wallet_address=wallet,
            currency_address=token, amount_raw=amount, transfer_log_index=index,
            from_address=from_address, to_address=to_address, direction=direction,
            candidate_related_leg_ids=tuple(leg.leg_id for leg in candidates),
            exact_amount_related_leg_ids=tuple(leg.leg_id for leg in exact),
            before_after_swap_positions=positions,
            source_raw_evidence_hash=receipt_raw_evidence_hash,
        ))
    return tuple(sorted(result, key=lambda item: item.transfer_log_index))


def _currency_flows(legs, flows):
    currencies = {leg.currency_address for leg in legs if leg.currency_kind == "ERC20"}
    currencies.update(flow.currency_address for flow in flows)
    grouped = defaultdict(list)
    for flow in flows:
        grouped[flow.currency_address].append(flow)
    result = []
    for currency in sorted(currencies):
        items = grouped[currency]
        direct_in = sum(item.amount_raw for item in items if item.direction == "IN")
        direct_out = sum(item.amount_raw for item in items if item.direction == "OUT")
        has_in = any(item.direction == "IN" for item in items)
        has_out = any(item.direction == "OUT" for item in items)
        has_self = any(item.direction == "SELF_TRANSFER" for item in items)
        status = ("DIRECT_IN_AND_OUT" if has_in and has_out else
                  "DIRECT_IN_ONLY" if has_in else
                  "DIRECT_OUT_ONLY" if has_out else
                  "SELF_ONLY" if has_self else "NO_DIRECT_FLOW")
        result.append(EvmWalletCurrencyFlowV1(
            currency_address=currency, flow_status=status,
            flow_ids=tuple(sorted(item.flow_id for item in items)),
            direct_in_total_raw=direct_in, direct_out_total_raw=direct_out,
            direct_net_raw=direct_in - direct_out,
        ))
    return tuple(result)


def _native_flows(context, wallet):
    if context.value_wei == 0:
        return ()
    if context.from_address == wallet and context.to_address == wallet:
        direction = "TOP_LEVEL_NATIVE_SELF"
    elif context.from_address == wallet:
        direction = "TOP_LEVEL_NATIVE_OUT"
    elif context.to_address == wallet:
        direction = "TOP_LEVEL_NATIVE_IN"
    else:
        return ()
    return (EvmTopLevelNativeFlowV1(
        direction=direction, amount_wei=context.value_wei,
        from_address=context.from_address, to_address=context.to_address,
        transaction_context_id=context.context_id,
    ),)


def attribute_wallet_perspective(*, wallet_address, context, swaps, legs, transfers,
                                 receipt_raw_evidence_hash):
    """Describe direct evidence for exactly the caller-supplied wallet address."""
    wallet = evm_address(wallet_address)
    _validated_inputs(context, swaps, legs, receipt_raw_evidence_hash)
    if not isinstance(transfers, tuple):
        raise ValueError("validated Transfers must be an immutable tuple")
    ordered_swaps = tuple(sorted(swaps, key=lambda item: item.evidence_id))
    ordered_legs = tuple(sorted(legs, key=lambda item: item.leg_id))
    flows = _direct_flows(
        context, wallet, ordered_swaps, ordered_legs, transfers, receipt_raw_evidence_hash)
    currency_flows = _currency_flows(ordered_legs, flows)
    native_flows = _native_flows(context, wallet)
    matches = tuple(EvmWalletSwapAddressMatchV1(
        swap_evidence_id=swap.evidence_id,
        wallet_matches_swap_sender=wallet == swap.sender,
        wallet_matches_v3_recipient=(
            swap.evidence_kind == "V3_STYLE" and wallet == swap.recipient),
    ) for swap in ordered_swaps)
    has_erc20 = bool(flows)
    has_native = bool(native_flows)
    native_leg_present = any(leg.currency_kind == "NATIVE" for leg in ordered_legs)
    selected_flags = set()
    if has_erc20:
        selected_flags.add("DIRECT_ERC20_EVIDENCE")
    if has_native:
        selected_flags.add("TOP_LEVEL_NATIVE_EVIDENCE")
    if has_erc20 and has_native:
        selected_flags.add("MIXED_DIRECT_EVIDENCE")
    if not has_erc20 and not has_native:
        selected_flags.add("NO_DIRECT_WALLET_FLOW")
    limitations = set()
    if native_leg_present:
        selected_flags.add("INCOMPLETE_NATIVE_VISIBILITY")
        limitations.add("NATIVE_INTERNAL_FLOW_UNOBSERVED")
    return EvmWalletPerspectiveV1(
        chain=context.chain, tx_hash=context.tx_hash, wallet_address=wallet,
        transaction_context_id=context.context_id,
        swap_evidence_ids=tuple(swap.evidence_id for swap in ordered_swaps),
        leg_ids=tuple(leg.leg_id for leg in ordered_legs),
        wallet_is_tx_from=wallet == context.from_address,
        wallet_is_tx_to=wallet == context.to_address,
        swap_address_matches=matches, direct_erc20_flows=flows,
        currency_flows=currency_flows, top_level_native_flows=native_flows,
        coverage_flags=tuple(flag for flag in COVERAGE_FLAGS if flag in selected_flags),
        limitations=tuple(sorted(limitations)),
    )
