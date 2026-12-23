"""Pure explicit-wallet Solana asset consolidation and trade classification."""
from m3m3.events.solana_transaction_v1 import SolanaTransactionEvidenceV1, solana_address
from m3m3.events.solana_wallet_trade_v1 import (
    LIFECYCLE_ORDER, SolanaAssetReferenceV1, SolanaAssetTransferCorrelationV1,
    SolanaEphemeralTokenAccountEvidenceV1, SolanaWalletAssetDeltaV1,
    SolanaWalletTradeClassificationV1,
)
from m3m3.ingestion.solana.transaction_v1 import project_solana_wallet_deltas


def _instruction_reference(instruction):
    if instruction.inner_parent_index is None:
        return f"outer:{instruction.outer_instruction_index}"
    return f"inner:{instruction.inner_parent_index}:{instruction.inner_order}"


def _parsed_instructions(evidence):
    return tuple(item for item in evidence.outer_instructions + evidence.inner_instructions
                 if isinstance(item.parsed_data, dict)
                 and isinstance(item.parsed_data.get("info"), dict))


def _ephemeral_accounts(evidence, wallet):
    token_snapshot_accounts = {
        item.account_address for item in evidence.pre_token_balances + evidence.post_token_balances}
    created, initialized, closed = {}, {}, {}
    for instruction in _parsed_instructions(evidence):
        parsed, info = instruction.parsed_data, instruction.parsed_data["info"]
        reference = _instruction_reference(instruction)
        instruction_type = parsed.get("type")
        if instruction_type in {"create", "createIdempotent"} and info.get("wallet") == wallet:
            account, mint = info.get("account"), info.get("mint")
            if isinstance(account, str) and isinstance(mint, str):
                created.setdefault((account, mint), []).append(reference)
        if (isinstance(instruction_type, str) and instruction_type.startswith("initializeAccount")
                and info.get("owner") == wallet):
            account, mint = info.get("account"), info.get("mint")
            if isinstance(account, str) and isinstance(mint, str):
                initialized.setdefault((account, mint), []).append(reference)
        if instruction_type == "closeAccount" and info.get("owner") == wallet:
            account = info.get("account")
            if isinstance(account, str):
                closed.setdefault(account, []).append(reference)
    result = []
    for key in sorted(set(created) & set(initialized)):
        account, mint = key
        if account in closed and account not in token_snapshot_accounts:
            references = tuple(created[key] + initialized[key] + closed[account])
            result.append(SolanaEphemeralTokenAccountEvidenceV1(account, mint, references))
    return tuple(result)


def _spl_delta(evidence, projection, asset):
    same_mint = tuple(item for item in evidence.token_deltas if item.mint == asset.mint)
    owned = tuple(item for item in projection.token_deltas if item.mint == asset.mint)
    decimals = {item.decimals for item in owned}
    def owner_missing(item):
        if item.lifecycle_status == "ACCOUNT_APPEARED":
            return item.owner_post is None
        if item.lifecycle_status == "ACCOUNT_DISAPPEARED":
            return item.owner_pre is None
        return item.owner_pre is None or item.owner_post is None
    owner_status = (
        "CONFLICT" if any(item.owner_status == "OWNER_CONFLICT" for item in same_mint) else
        "MISSING" if any(owner_missing(item) and item.raw_delta for item in same_mint) else
        "SUFFICIENT" if owned else "NOT_OBSERVED"
    )
    arithmetic_status = (
        "NOT_AVAILABLE" if not owned else
        "DECIMALS_CONFLICT" if len(decimals) != 1 else "EXACT"
    )
    return SolanaWalletAssetDeltaV1(
        asset=asset,
        raw_delta=None if not owned else sum(item.raw_delta for item in owned),
        decimals=next(iter(decimals)) if len(decimals) == 1 else None,
        contributing_token_accounts=tuple(sorted({item.account_address for item in owned})),
        lifecycle_states=tuple(
            state for state in LIFECYCLE_ORDER
            if any(item.lifecycle_status == state for item in owned)),
        owner_evidence_status=owner_status,
        arithmetic_status=arithmetic_status,
    )


def _native_delta(projection):
    observable = bool(projection.wallet_account_indexes)
    raw_delta = (projection.fee_adjusted_lamport_delta if projection.wallet_is_fee_payer
                 else projection.raw_lamport_delta) if observable else None
    return SolanaWalletAssetDeltaV1(
        asset=SolanaAssetReferenceV1.native(), raw_delta=raw_delta,
        decimals=9 if observable else None, contributing_token_accounts=(),
        lifecycle_states=(), owner_evidence_status="NOT_APPLICABLE",
        arithmetic_status="EXACT" if observable else "NOT_AVAILABLE")


def consolidate_solana_wallet_assets(evidence, explicit_wallet_address):
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated Solana transaction evidence required")
    wallet = solana_address(explicit_wallet_address, "explicit wallet address")
    projection = project_solana_wallet_deltas(evidence, wallet)
    result = []
    if projection.wallet_account_indexes:
        result.append(_native_delta(projection))
    for mint in sorted(projection.mints):
        result.append(_spl_delta(evidence, projection, SolanaAssetReferenceV1.spl(mint)))
    return tuple(result)


def _asset_delta(evidence, projection, asset):
    return (_native_delta(projection) if asset.kind == "NATIVE"
            else _spl_delta(evidence, projection, asset))


def _account_mints(evidence, ephemeral):
    result = {}
    for balance in evidence.pre_token_balances + evidence.post_token_balances:
        result.setdefault(balance.account_address, set()).add(balance.mint)
    for delta in evidence.token_deltas:
        result.setdefault(delta.account_address, set()).add(delta.mint)
    for item in ephemeral:
        result.setdefault(item.account_address, set()).add(item.mint)
    return result


def _transfer_correlation(evidence, role, delta, ephemeral):
    asset = delta.asset
    if asset.kind == "NATIVE" or delta.raw_delta is None:
        return SolanaAssetTransferCorrelationV1(
            role, asset, "NOT_AVAILABLE", delta.raw_delta, None, ())
    wallet_accounts = set(delta.contributing_token_accounts)
    account_mints = _account_mints(evidence, ephemeral)
    signed_amounts, references = [], []
    ambiguous = False
    for instruction in _parsed_instructions(evidence):
        parsed, info = instruction.parsed_data, instruction.parsed_data["info"]
        if parsed.get("type") not in {"transfer", "transferChecked"}:
            continue
        source, destination = info.get("source"), info.get("destination")
        if source not in wallet_accounts and destination not in wallet_accounts:
            continue
        if source in wallet_accounts and destination in wallet_accounts:
            continue
        token_amount = info.get("tokenAmount")
        amount = (token_amount.get("amount") if isinstance(token_amount, dict)
                  else info.get("amount"))
        if not isinstance(amount, str) or not amount.isdigit():
            ambiguous = True
            continue
        mint = info.get("mint")
        endpoint_mints = set()
        for endpoint in (source, destination):
            endpoint_mints.update(account_mints.get(endpoint, ()))
        if mint is None:
            if endpoint_mints != {asset.mint}:
                ambiguous = True
                continue
            mint = asset.mint
        elif endpoint_mints and endpoint_mints != {mint}:
            ambiguous = True
            continue
        if mint != asset.mint:
            continue
        signed_amounts.append(int(amount) if destination in wallet_accounts else -int(amount))
        references.append(_instruction_reference(instruction))
    if ambiguous:
        status = "AMBIGUOUS"
    elif not signed_amounts:
        status = "NOT_AVAILABLE"
    elif sum(signed_amounts) != delta.raw_delta:
        status = "NO_EXACT_MATCH"
    elif len(signed_amounts) == 1:
        status = "EXACT_SINGLE"
    else:
        status = "EXACT_PARTITION_SUM"
    return SolanaAssetTransferCorrelationV1(
        role, asset, status, delta.raw_delta,
        None if not signed_amounts else sum(signed_amounts), tuple(references))


def classify_solana_wallet_trade(
        evidence, *, explicit_wallet_address, target_asset, quote_asset):
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated Solana transaction evidence required")
    if not isinstance(target_asset, SolanaAssetReferenceV1) or not isinstance(
            quote_asset, SolanaAssetReferenceV1):
        raise ValueError("explicit validated target and quote assets required")
    wallet = solana_address(explicit_wallet_address, "explicit wallet address")
    projection = project_solana_wallet_deltas(evidence, wallet)
    target_delta = _asset_delta(evidence, projection, target_asset)
    quote_delta = _asset_delta(evidence, projection, quote_asset)
    ephemeral = _ephemeral_accounts(evidence, wallet)
    correlations = (
        _transfer_correlation(evidence, "TARGET", target_delta, ephemeral),
        _transfer_correlation(evidence, "QUOTE", quote_delta, ephemeral),
    )
    consolidated = consolidate_solana_wallet_assets(evidence, wallet)
    selected = {target_asset.key, quote_asset.key}
    additional = tuple(item for item in consolidated
                       if item.asset.key not in selected and item.raw_delta not in {None, 0})

    reasons, flags = set(), {"EXPLICIT_INPUTS"}
    wallet_present = bool(projection.wallet_account_indexes or projection.token_deltas)
    if wallet_present:
        flags.add("EXPLICIT_WALLET_EVIDENCE")
    else:
        reasons.add("WALLET_EVIDENCE_MISSING")
    if not evidence.success:
        reasons.add("TRANSACTION_FAILED")
    if target_asset == quote_asset:
        reasons.add("TARGET_EQUALS_QUOTE")
    for role, delta, correlation in zip(("TARGET", "QUOTE"),
                                        (target_delta, quote_delta), correlations):
        if delta.raw_delta is None:
            reasons.add(f"{role}_NOT_OBSERVED")
        elif delta.raw_delta == 0:
            reasons.add(f"{role}_ZERO_DELTA")
        if delta.owner_evidence_status == "MISSING":
            reasons.add(f"{role}_OWNER_EVIDENCE_INSUFFICIENT")
        elif delta.owner_evidence_status == "CONFLICT":
            reasons.add(f"{role}_OWNER_CONFLICT")
        if delta.arithmetic_status == "DECIMALS_CONFLICT":
            reasons.add(f"{role}_DECIMALS_CONFLICT")
        if delta.asset.kind == "SPL" and delta.raw_delta is not None:
            flags.add(f"{role}_SPL_BALANCE_DELTA")
        if delta.asset.kind == "NATIVE" and projection.wallet_is_fee_payer:
            flags.add(f"{role}_NATIVE_FEE_ADJUSTED")
        if correlation.status in {"NO_EXACT_MATCH", "AMBIGUOUS"}:
            reasons.add(f"{role}_TRANSFER_CORRELATION_CONFLICT")
        elif correlation.status == "NOT_AVAILABLE":
            flags.add(f"{role}_TRANSFER_CORRELATION_LIMITED")
        else:
            flags.add(f"{role}_TRANSFER_{correlation.status}")
    if additional:
        reasons.add("ADDITIONAL_WALLET_ASSET_DELTA")
    if ephemeral:
        flags.add("EPHEMERAL_ROUTING_EVIDENCE")

    target_raw, quote_raw = target_delta.raw_delta, quote_delta.raw_delta
    classification = "UNKNOWN"
    if not reasons:
        if target_raw > 0 and quote_raw < 0:
            classification = "BUY"
            reasons.add("TARGET_INCREASE_QUOTE_DECREASE")
        elif target_raw < 0 and quote_raw > 0:
            classification = "SELL"
            reasons.add("TARGET_DECREASE_QUOTE_INCREASE")
        else:
            reasons.add("ASSET_DELTAS_HAVE_SAME_SIGN")

    insufficient = (
        not wallet_present
        or any(item.raw_delta is None or item.owner_evidence_status in {"MISSING", "CONFLICT"}
               or item.arithmetic_status != "EXACT" for item in (target_delta, quote_delta))
    )
    coverage = "INSUFFICIENT" if insufficient else "PARTIAL" if ephemeral else "COMPLETE"
    return SolanaWalletTradeClassificationV1(
        source_evidence_id=evidence.evidence_id, chain=evidence.chain,
        signature=evidence.signature, wallet=wallet,
        target_asset=target_asset, quote_asset=quote_asset,
        target_raw_delta=target_raw, target_decimals=target_delta.decimals,
        quote_raw_delta=quote_raw, quote_decimals=quote_delta.decimals,
        classification=classification, reason_codes=tuple(sorted(reasons)),
        evidence_flags=tuple(sorted(flags)), wallet_delta_coverage=coverage,
        transfer_correlation=correlations, target_asset_delta=target_delta,
        quote_asset_delta=quote_delta,
        additional_wallet_asset_deltas=additional,
        ephemeral_execution_evidence=ephemeral,
    )
