"""Conservative SPL wallet-to-wallet transfer extraction from canonical evidence."""
from __future__ import annotations

from collections import defaultdict

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1, CanonicalWalletTradeV1
from m3m3.events.downstream_token_flow_v1 import CanonicalWalletAssetTransferV1
from m3m3.events.solana_transaction_v1 import SolanaTransactionEvidenceV1, solana_address

SPL_TOKEN_PROGRAM_IDS = frozenset({
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
})


def _reference(instruction):
    return (f"outer:{instruction.outer_instruction_index}" if instruction.inner_parent_index is None
            else f"inner:{instruction.inner_parent_index}:{instruction.inner_order}")


def _owner(delta):
    if delta.owner_status == "OWNER_CONFLICT":
        return None
    if delta.lifecycle_status == "ACCOUNT_APPEARED":
        return delta.owner_post if delta.owner_pre is None else None
    if delta.lifecycle_status == "ACCOUNT_DISAPPEARED":
        return delta.owner_pre if delta.owner_post is None else None
    return delta.owner_pre if delta.owner_pre is not None and delta.owner_pre == delta.owner_post else None


def _amount(parsed):
    info = parsed["info"]
    token_amount = info.get("tokenAmount")
    value = token_amount.get("amount") if isinstance(token_amount, dict) else info.get("amount")
    if not isinstance(value, str) or not value.isdigit() or int(value) <= 0:
        return None
    return int(value)


def extract_solana_wallet_asset_transfers(
        evidence, *, source_wallet, target_asset, canonical_trades=()):
    """Extract demonstrated non-trade SPL transfers from one transaction.

    A canonical BUY or SELL for the source wallet, transaction and target asset
    vetoes propagation extraction for that asset. This prevents swap routing
    transfers from becoming wallet-to-wallet propagation edges.
    """
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated Solana transaction evidence required")
    wallet = solana_address(source_wallet, "source wallet")
    if (not isinstance(target_asset, CanonicalAssetReferenceV1)
            or target_asset.kind != "TOKEN"):
        raise ValueError("explicit canonical token target required")
    mint = solana_address(target_asset.identifier, "target mint")
    canonical_trades = tuple(canonical_trades)
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in canonical_trades):
        raise ValueError("validated canonical trades required")
    if (not evidence.success or evidence.block_time_utc is None
            or any(item.chain == evidence.chain and item.tx_hash == evidence.signature
                   and item.wallet_address == wallet
                   and target_asset in {item.target.asset, item.quote.asset}
                   and item.trade_type in {"BUY", "SELL"} for item in canonical_trades)):
        return ()

    deltas = {(item.account_address, item.mint): item for item in evidence.token_deltas}
    candidates = []
    for instruction in evidence.outer_instructions + evidence.inner_instructions:
        parsed = instruction.parsed_data
        if (not isinstance(parsed, dict) or parsed.get("type") not in {"transfer", "transferChecked"}
                or not isinstance(parsed.get("info"), dict)
                or instruction.program_id not in SPL_TOKEN_PROGRAM_IDS):
            continue
        info = parsed["info"]
        source, destination = info.get("source"), info.get("destination")
        if not isinstance(source, str) or not isinstance(destination, str) or source == destination:
            continue
        source_delta = deltas.get((source, mint))
        destination_delta = deltas.get((destination, mint))
        if source_delta is None or destination_delta is None:
            continue
        if _owner(source_delta) != wallet:
            continue
        destination_owner = _owner(destination_delta)
        if (destination_owner is None or destination_owner == wallet
                or wallet == source or destination_owner == destination):
            continue
        if source_delta.raw_delta >= 0 or destination_delta.raw_delta <= 0:
            continue
        if source_delta.decimals != destination_delta.decimals:
            continue
        raw_amount = _amount(parsed)
        if raw_amount is None:
            continue
        if parsed["type"] == "transferChecked":
            token_amount = info.get("tokenAmount")
            if info.get("mint") != mint or not isinstance(token_amount, dict):
                continue
            if token_amount.get("decimals") != source_delta.decimals:
                continue
        else:
            endpoint_mints = {
                item.mint for item in evidence.token_deltas
                if item.account_address in {source, destination}}
            if endpoint_mints != {mint}:
                continue
        candidates.append((instruction, source_delta, destination_delta,
                           destination_owner, raw_amount))

    outgoing, incoming = defaultdict(int), defaultdict(int)
    for _, source_delta, destination_delta, _, amount in candidates:
        outgoing[source_delta.account_address] += amount
        incoming[destination_delta.account_address] += amount
    if any(total > -deltas[(account, mint)].raw_delta for account, total in outgoing.items()):
        return ()
    if any(total > deltas[(account, mint)].raw_delta for account, total in incoming.items()):
        return ()

    transfers = []
    for instruction, source_delta, destination_delta, destination_owner, raw_amount in candidates:
        exact_source = outgoing[source_delta.account_address] == -source_delta.raw_delta
        exact_destination = incoming[destination_delta.account_address] == destination_delta.raw_delta
        complete = exact_source and exact_destination
        transfers.append(CanonicalWalletAssetTransferV1.from_raw(
            chain=evidence.chain, tx_hash=evidence.signature,
            block_timestamp_utc=evidence.block_time_utc, asset=target_asset,
            raw_amount=raw_amount, decimals=source_delta.decimals,
            source_wallet=wallet, destination_wallet=destination_owner,
            source_asset_account=source_delta.account_address,
            destination_asset_account=destination_delta.account_address,
            source_event_reference=_reference(instruction),
            source_evidence_id=evidence.evidence_id,
            raw_evidence_hash=evidence.raw_evidence_hash,
            source_identifier=evidence.source_identifier,
            evidence_coverage="COMPLETE" if complete else "PARTIAL",
            reason_codes=("EXACT_BILATERAL_EVIDENCE",) if complete else (
                "BILATERAL_DELTA_PARTIAL",),
        ))
    unique = {item.transfer_id: item for item in transfers}
    return tuple(sorted(unique.values(), key=lambda item: (
        item.block_timestamp_utc, item.transfer_id)))
