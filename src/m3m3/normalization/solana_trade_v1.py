"""Pure adapter from classified Solana wallet trades to the canonical contract."""
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.solana_transaction_v1 import SolanaTransactionEvidenceV1
from m3m3.events.solana_wallet_trade_v1 import (
    SolanaAssetReferenceV1, SolanaWalletTradeClassificationV1,
)
from m3m3.ingestion.solana.wallet_trade_v1 import consolidate_solana_wallet_assets


def _canonical_asset(asset):
    if not isinstance(asset, SolanaAssetReferenceV1):
        raise ValueError("validated Solana asset required")
    return (CanonicalAssetReferenceV1.native() if asset.kind == "NATIVE"
            else CanonicalAssetReferenceV1.token(asset.mint))


def _consolidated_delta(evidence, classification, selected_asset):
    rows = consolidate_solana_wallet_assets(evidence, classification.wallet)
    matches = tuple(item for item in rows if item.asset == selected_asset)
    if len(matches) != 1:
        raise ValueError("selected asset is not uniquely observable for the wallet")
    return matches[0]


def canonicalize_solana_wallet_trade(evidence, classification):
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated Solana transaction evidence required")
    if not isinstance(classification, SolanaWalletTradeClassificationV1):
        raise ValueError("validated Solana wallet trade classification required")
    if classification.source_evidence_id != evidence.evidence_id:
        raise ValueError("classification/evidence ID mismatch")
    if classification.chain != evidence.chain:
        raise ValueError("classification/evidence chain mismatch")
    if classification.signature != evidence.signature:
        raise ValueError("classification/evidence transaction mismatch")
    wallet_evidenced = (
        any(item.address == classification.wallet for item in evidence.ordered_account_keys)
        or any(classification.wallet in {item.owner_pre, item.owner_post}
               for item in evidence.token_deltas)
    )
    if not wallet_evidenced:
        raise ValueError("classification wallet is absent from evidence")
    if classification.target_asset_delta.asset != classification.target_asset or (
            classification.quote_asset_delta.asset != classification.quote_asset):
        raise ValueError("classification selected assets contradict its deltas")
    if ((classification.target_raw_delta, classification.target_decimals) != (
            classification.target_asset_delta.raw_delta,
            classification.target_asset_delta.decimals)
            or (classification.quote_raw_delta, classification.quote_decimals) != (
                classification.quote_asset_delta.raw_delta,
                classification.quote_asset_delta.decimals)):
        raise ValueError("classification raw amounts contradict its asset deltas")
    if classification.target_asset == classification.quote_asset:
        raise ValueError("classification target and quote assets must differ")
    if classification.classification not in {"BUY", "SELL"}:
        raise ValueError("UNKNOWN classification cannot produce a canonical trade")
    if not evidence.success:
        raise ValueError("failed transaction cannot produce a canonical trade")
    if evidence.block_time_utc is None:
        raise ValueError("canonical trade requires demonstrated block time")

    target_delta = _consolidated_delta(evidence, classification, classification.target_asset)
    quote_delta = _consolidated_delta(evidence, classification, classification.quote_asset)
    if (target_delta != classification.target_asset_delta
            or quote_delta != classification.quote_asset_delta):
        raise ValueError("classification asset deltas contradict source evidence")
    if target_delta.raw_delta is None or target_delta.decimals is None or (
            quote_delta.raw_delta is None or quote_delta.decimals is None):
        raise ValueError("canonical trade requires exact raw deltas and decimals")
    if classification.classification == "BUY":
        signs_valid = target_delta.raw_delta > 0 and quote_delta.raw_delta < 0
    else:
        signs_valid = target_delta.raw_delta < 0 and quote_delta.raw_delta > 0
    if not signs_valid:
        raise ValueError("classification direction contradicts signed asset deltas")

    return CanonicalWalletTradeV1(
        chain=evidence.chain, tx_hash=evidence.signature,
        wallet_address=classification.wallet,
        block_timestamp_utc=evidence.block_time_utc,
        trade_type=classification.classification,
        target=CanonicalAssetAmountV1.from_raw(
            _canonical_asset(classification.target_asset),
            abs(target_delta.raw_delta), target_delta.decimals),
        quote=CanonicalAssetAmountV1.from_raw(
            _canonical_asset(classification.quote_asset),
            abs(quote_delta.raw_delta), quote_delta.decimals),
        source_evidence_id=evidence.evidence_id,
        source_classification_id=classification.classification_id,
        source_identifier=evidence.source_identifier,
        raw_evidence_hash=evidence.raw_evidence_hash,
        evidence_coverage=classification.wallet_delta_coverage,
        classification_reason_codes=classification.reason_codes,
    )
