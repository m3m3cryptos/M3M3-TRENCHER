"""Pure attribution of resolved swap deltas to ordered currencies and Transfers."""
import re

from m3m3.events.evm_pool_currency_v1 import (
    EvmPoolCurrencyEvidenceV1, ResolvedSwapCurrenciesV1,
)
from m3m3.events.evm_swap_v1 import EvmSwapEvidenceV1
from m3m3.events.evm_transaction_leg_v1 import (
    ADDRESS_TOUCHES, EvmSwapLegAttributionV1, EvmSwapLegV1, EvmTransferCandidateV1,
)


def _raw_transfer_amount(value):
    if type(value) is int:
        amount = value
    elif isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]*", value):
        amount = int(value)
    else:
        raise ValueError("Transfer amount must be a canonical unsigned integer")
    if not 0 <= amount < 1 << 256:
        raise ValueError("Transfer amount outside uint256")
    return amount


def _address_touch(swap, from_address, to_address):
    endpoints = {from_address, to_address}
    labels = []
    if swap.emitter_address in endpoints:
        labels.append("EMITTER")
    if swap.evidence_kind == "V3_STYLE" and swap.emitter_address in endpoints:
        labels.append("POOL")
    if swap.sender in endpoints:
        labels.append("SENDER")
    if swap.recipient is not None and swap.recipient in endpoints:
        labels.append("RECIPIENT")
    return tuple(label for label in ADDRESS_TOUCHES if label in labels) or ("OTHER",)


def _transfer_candidates(swap, currency_address, absolute_amount, transfers):
    candidates = []
    for transfer in transfers:
        if not isinstance(transfer, dict):
            raise ValueError("validated Transfer dictionaries required")
        if transfer.get("token_emitter") != currency_address:
            continue
        index = transfer.get("log_index")
        if type(index) is not int or index < 0 or index == swap.log_index:
            raise ValueError("Transfer log index must be distinct and nonnegative")
        from_address, to_address = transfer.get("from"), transfer.get("to")
        amount = _raw_transfer_amount(transfer.get("raw_amount"))
        candidates.append(EvmTransferCandidateV1(
            transfer_log_index=index, token_emitter=currency_address,
            from_address=from_address, to_address=to_address, raw_amount=amount,
            relative_position="BEFORE_SWAP" if index < swap.log_index else "AFTER_SWAP",
            exact_amount_match=amount == absolute_amount,
            address_touch=_address_touch(swap, from_address, to_address),
        ))
    return tuple(sorted(candidates, key=lambda item: (
        item.transfer_log_index, item.token_emitter, item.from_address, item.to_address, item.raw_amount)))


def _correlation_status(currency_kind, candidates, transfer_evidence_rejected):
    if currency_kind == "NATIVE":
        return "NATIVE_NO_ERC20_TRANSFER"
    if transfer_evidence_rejected:
        return "TRANSFER_EVIDENCE_REJECTED"
    exact = sum(candidate.exact_amount_match for candidate in candidates)
    if exact == 1:
        return "ONE_EXACT_AMOUNT_CANDIDATE"
    if exact > 1:
        return "MULTIPLE_EXACT_AMOUNT_CANDIDATES"
    if candidates:
        return "NON_EXACT_CANDIDATES_ONLY"
    return "NO_TRANSFER_EVIDENCE"


def _unique_metadata(resolution, pool_evidences):
    selected = []
    wanted = set(resolution.resolution_evidence_ids)
    for evidence in pool_evidences:
        if not isinstance(evidence, EvmPoolCurrencyEvidenceV1):
            raise ValueError("validated pool evidence required")
        if evidence.evidence_id in wanted:
            selected.append(evidence)
    fees = {evidence.fee for evidence in selected if evidence.fee is not None}
    hooks = {evidence.hooks_address for evidence in selected if evidence.hooks_address is not None}
    return (next(iter(fees)) if len(fees) == 1 else None,
            next(iter(hooks)) if len(hooks) == 1 else None)


def attribute_swap_legs(swap, resolution, *, transfers=(), pool_evidences=(),
                        transfer_evidence_rejected=False, transaction_native_value_wei=None,
                        transaction_context_id=None):
    """Create two pool-perspective legs only for fully resolved currencies."""
    if not isinstance(swap, EvmSwapEvidenceV1) or not isinstance(resolution, ResolvedSwapCurrenciesV1):
        raise ValueError("validated swap and resolution required")
    if resolution.swap_evidence_id != swap.evidence_id:
        raise ValueError("resolution does not belong to swap")
    if type(transfer_evidence_rejected) is not bool:
        raise ValueError("transfer rejection indicator must be boolean")
    if transaction_native_value_wei is not None and (
            type(transaction_native_value_wei) is not int
            or not 0 <= transaction_native_value_wei < 1 << 256):
        raise ValueError("transaction native value must be uint256 or None")
    if transaction_context_id is not None and not re.fullmatch(r"[0-9a-f]{64}", transaction_context_id):
        raise ValueError("transaction context ID must be SHA-256 hex or None")
    if resolution.resolution_status != "RESOLVED":
        return EvmSwapLegAttributionV1(
            swap_evidence_id=swap.evidence_id, resolution_status=resolution.resolution_status,
            legs=(), diagnostic=f"NO_DEFINITIVE_LEGS_{resolution.resolution_status}",
            transaction_native_value_wei=transaction_native_value_wei,
            transfer_evidence_rejected=transfer_evidence_rejected,
            transaction_context_id=transaction_context_id,
        )
    initialization_fee, hooks_address = _unique_metadata(resolution, pool_evidences)
    currencies = (resolution.currency0, resolution.currency1)
    amounts = (swap.amount0_raw, swap.amount1_raw)
    legs = []
    for leg_index, (currency, amount) in enumerate(zip(currencies, amounts)):
        candidates = (() if currency.currency_kind == "NATIVE" else
                      _transfer_candidates(swap, currency.address, abs(amount), transfers))
        legs.append(EvmSwapLegV1(
            swap_evidence_id=swap.evidence_id, chain=swap.chain, tx_hash=swap.tx_hash,
            swap_log_index=swap.log_index, leg_index=leg_index,
            currency_kind=currency.currency_kind, currency_address=currency.address,
            amount_raw=amount, absolute_amount_raw=abs(amount),
            pool_delta="INCREASE" if amount > 0 else "DECREASE" if amount < 0 else "ZERO",
            evidence_kind=swap.evidence_kind, pool_reference=swap.emitter_address,
            sender=swap.sender, recipient=swap.recipient, pool_id=swap.pool_id,
            resolution_evidence_ids=resolution.resolution_evidence_ids,
            swap_raw_evidence_hash=swap.raw_evidence_hash,
            correlation_status=_correlation_status(
                currency.currency_kind, candidates, transfer_evidence_rejected),
            transfer_candidates=candidates, transaction_context_id=transaction_context_id,
            swap_fee=swap.fee,
            initialization_fee=initialization_fee, hooks_address=hooks_address,
        ))
    return EvmSwapLegAttributionV1(
        swap_evidence_id=swap.evidence_id, resolution_status="RESOLVED", legs=tuple(legs),
        diagnostic="DEFINITIVE_POOL_DELTA_LEGS_CREATED",
        transaction_native_value_wei=transaction_native_value_wei,
        transfer_evidence_rejected=transfer_evidence_rejected,
        transaction_context_id=transaction_context_id,
    )
