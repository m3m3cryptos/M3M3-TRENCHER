"""Offline Solana evidence-to-classification-to-canonical-trade replay."""
import argparse
from pathlib import Path
import sys

if __package__ in (None, ""):
    repository_root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repository_root))
    sys.path.insert(0, str(repository_root / "src"))

from m3m3.events.solana_wallet_trade_v1 import SolanaAssetReferenceV1
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_trade_v1 import classify_solana_wallet_trade
from m3m3.normalization.solana_trade_v1 import canonicalize_solana_wallet_trade
from scripts.audit.replay_solana_transaction_v1 import _responses

REPORT_SCHEMA = "solana-canonical-wallet-trade-replay/v1"


def replay_canonical_trades(path, *, wallet, target_asset, quote_asset):
    trades = []
    for raw, expected_signature in _responses(Path(path).resolve()):
        evidence = parse_get_transaction_response(
            raw, source_identifier=str(Path(path).resolve()),
            expected_signature=expected_signature)
        classification = classify_solana_wallet_trade(
            evidence, explicit_wallet_address=wallet,
            target_asset=target_asset, quote_asset=quote_asset)
        trade = canonicalize_solana_wallet_trade(evidence, classification)
        trades.append({
            "source_classification_id": classification.classification_id,
            "canonical_trade": trade.to_dict(),
        })
    return {"schema_version": REPORT_SCHEMA, "trades": trades}


def _asset(kind, mint, parser):
    if kind == "NATIVE":
        if mint is not None:
            parser.error("native asset must not specify a mint")
        return SolanaAssetReferenceV1.native()
    if mint is None:
        parser.error("SPL asset requires a mint")
    return SolanaAssetReferenceV1.spl(mint)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--wallet", required=True)
    parser.add_argument("--target-kind", choices=("NATIVE", "SPL"), required=True)
    parser.add_argument("--target-mint")
    parser.add_argument("--quote-kind", choices=("NATIVE", "SPL"), required=True)
    parser.add_argument("--quote-mint")
    args = parser.parse_args(argv)
    report = replay_canonical_trades(
        args.capture, wallet=args.wallet,
        target_asset=_asset(args.target_kind, args.target_mint, parser),
        quote_asset=_asset(args.quote_kind, args.quote_mint, parser))
    print(canonical_json(report).decode())
    return 0 if report["trades"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
