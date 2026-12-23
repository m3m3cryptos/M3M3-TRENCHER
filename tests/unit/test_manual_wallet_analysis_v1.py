"""Manual Wallet Analysis V1 acceptance and regression tests."""
from dataclasses import replace
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sqlite3

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.downstream_token_flow_v1 import (
    CanonicalWalletAssetTransferV1, WalletAssetBalanceEvidenceV1,
)
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.fused_v1 import open_fused_v1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.wallet_intelligence.manual_analysis_v1 import (
    analyze_wallet, main, render_text,
)

CHAIN = "solana:mainnet"
WALLET = "FLp6zRgsuVK6MwhdPafFLpJEgAt87SzSe9Cpk2ifwaaa"
CHILD = "ChildWallet111111111111111111111111111111111"
GRANDCHILD = "GrandchildWallet1111111111111111111111111111"
TOKEN_A = CanonicalAssetReferenceV1.token("TokenAlpha111111111111111111111111111111111")
TOKEN_B = CanonicalAssetReferenceV1.token("TokenBeta2222222222222222222222222222222222")
USDC = CanonicalAssetReferenceV1.token("USDC1111111111111111111111111111111111111")
NOW = "2026-09-18T01:00:00Z"


def amount(asset, raw, decimals=6):
    return CanonicalAssetAmountV1.from_raw(asset, raw, decimals)


def trade(number, kind="BUY", target=TOKEN_A, wallet=WALLET, second=None,
          target_raw=1_000_000, quote_raw=100_000):
    second = number if second is None else second
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, f"tx-{number}", wallet,
        f"2026-09-18T00:{second // 60:02d}:{second % 60:02d}Z", kind,
        amount(target, target_raw), amount(USDC, quote_raw), marker, marker,
        "fixture:manual-wallet", marker)


def transfer(number, source, destination, raw, target=TOKEN_A, second=20):
    marker = f"{number:064x}"
    return CanonicalWalletAssetTransferV1.from_raw(
        chain=CHAIN, tx_hash=f"transfer-{number}",
        block_timestamp_utc=f"2026-09-18T00:00:{second:02d}Z",
        asset=target, raw_amount=raw, decimals=6,
        source_wallet=source, destination_wallet=destination,
        source_asset_account=f"source-{number}",
        destination_asset_account=f"destination-{number}",
        source_event_reference=f"instruction-{number}", source_evidence_id=marker,
        raw_evidence_hash=marker, source_identifier="fixture:transfer",
        evidence_coverage="COMPLETE", reason_codes=())


def price(number, second, value, target=TOKEN_A):
    marker = f"{number:064x}"
    return CanonicalMarketPriceObservationV1(
        CHAIN, target, f"2026-09-18T00:{second // 60:02d}:{second % 60:02d}Z",
        Decimal(value), "USD_REFERENCE", "fixture:price", marker, "ACCEPT")


def balance(wallet, raw, number, second):
    return WalletAssetBalanceEvidenceV1(
        CHAIN, wallet, TOKEN_A,
        f"2026-09-18T00:00:{second:02d}Z", raw, 6,
        f"{number:064x}", "fixture:balance")


@pytest.fixture
def stores(tmp_path):
    values = (
        CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3"),
        CanonicalWalletAssetTransferStoreV1(tmp_path / "transfers.sqlite3"),
        LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite3"),
        open_fused_v1(tmp_path / "shadow.sqlite3"),
    )
    yield values
    for value in values: value.close()


def analyze(stores, monkeypatch, *, prices=(), start=None, end=None, now=lambda: NOW):
    monkeypatch.setattr(
        "m3m3.wallet_intelligence.manual_analysis_v1.load_fused_market_prices",
        lambda connection, chain=None: tuple(prices))
    return analyze_wallet(
        wallet=WALLET, chain=CHAIN, trade_store=stores[0],
        transfer_store=stores[1], lineage_store=stores[2],
        fused_connection=stores[3], start=start, end=end, now=now)


def test_empty_wallet_is_deterministic_and_has_no_scores(stores, monkeypatch):
    one = analyze(stores, monkeypatch)
    two = analyze(stores, monkeypatch)
    assert one.to_dict() == two.to_dict()
    assert one.coverage["canonical_trades"] == 0
    encoded = json.dumps(one.to_dict(), sort_keys=True).lower()
    assert all(word not in encoded for word in (
        '"score"', '"rank"', '"tier"', '"recommendation"', '"pnl"', '"confidence"'))


def test_shadow_without_fused_namespace_reports_zero_market_coverage(stores):
    empty_shadow = sqlite3.connect(":memory:")
    try:
        result = analyze_wallet(
            wallet=WALLET, chain=CHAIN, trade_store=stores[0],
            transfer_store=stores[1], lineage_store=stores[2],
            fused_connection=empty_shadow, now=lambda: NOW)
        assert result.coverage["fused_market_observations_available"] == 0
    finally:
        empty_shadow.close()


@pytest.mark.parametrize("kind", ["BUY", "SELL"])
def test_buy_only_and_sell_only(stores, monkeypatch, kind):
    stores[0].append(trade(1, kind))
    result = analyze(stores, monkeypatch)
    assert result.activity[f"{kind.lower()}_count"] == 1
    assert result.activity[f"{'sell' if kind == 'BUY' else 'buy'}_count"] == 0


def test_multiple_tokens_repeated_buys_and_revisits(stores, monkeypatch):
    for row in (trade(1), trade(2, target=TOKEN_B), trade(3, target=TOKEN_A)):
        stores[0].append(row)
    result = analyze(stores, monkeypatch)
    assert result.coverage["unique_tokens"] == 2
    assert result.behavior["repeat_buys"] == 1
    assert result.behavior["token_revisit_count"] == 1


def test_sequence_composition_and_observed_rotation(stores, monkeypatch):
    stores[0].append(trade(1, "BUY", TOKEN_A, quote_raw=100))
    stores[0].append(trade(2, "SELL", TOKEN_A, target_raw=100, quote_raw=50))
    stores[0].append(trade(3, "BUY", TOKEN_B, quote_raw=50))
    result = analyze(stores, monkeypatch)
    rotations = result.behavior["capital_rotation_sequences"]
    assert len(rotations) == 1 and rotations[0]["trade_count"] == 3
    assert [item["identifier"] for item in rotations[0]["asset_path"]] == [
        USDC.identifier, TOKEN_A.identifier, USDC.identifier, TOKEN_B.identifier]


def test_capital_flow_keeps_exact_inflow_outflow_net_under_small_context(stores, monkeypatch):
    raw = 79_803_346_560
    stores[0].append(trade(1, target_raw=raw, quote_raw=4_162_261))
    with localcontext() as context:
        context.prec = 5
        result = analyze(stores, monkeypatch)
    target = next(row for row in result.capital_flow["assets"]
                  if row["asset"]["identifier"] == TOKEN_A.identifier)
    assert target["inflow_raw"] == raw
    assert target["inflow_exact"] == "79803.346560"
    assert target["net_exact"] == "79803.346560"
    assert result.capital_flow["wallet_balance_inferred"] is False
    assert not any(isinstance(value, float) for row in result.capital_flow["assets"]
                   for value in row.values())


def test_pending_evaluable_and_insufficient_outcomes_are_separate(stores, monkeypatch):
    stores[0].append(trade(1, second=10))
    prices = (price(10, 0, "1"), price(11, 310, "2"),
              price(12, 600, "0.5"))
    result = analyze(stores, monkeypatch, prices=prices,
                     now=lambda: "2026-09-18T00:05:30Z")
    five = result.outcomes["horizons"]["300"]["BUY"]
    thirty = result.outcomes["horizons"]["1800"]["BUY"]
    assert five["pending"] == 0 and five["evaluable"] == 1
    assert five["plus_100_2x_reached"] == 1
    assert thirty["pending"] == 1 and thirty["insufficient"] == 0
    result = analyze(stores, monkeypatch, prices=(), now=lambda: NOW)
    assert result.outcomes["horizons"]["300"]["BUY"]["insufficient"] == 1


def add_live_lineage(stores, *, mixed=False, direct_sell=False, retransfer=False):
    root = trade(1, second=1); stores[0].append(root)
    watch = stores[2].register_root_buy(root, now_utc="2026-09-18T00:00:02Z")
    stores[2].append_balance(watch.lineage_id, balance(WALLET, 0, 90, 0))
    first = transfer(20, WALLET, CHILD, 700_000, second=20); stores[1].append(first)
    stores[2].append_balance(watch.lineage_id, WalletAssetBalanceEvidenceV1(
        CHAIN, CHILD, TOKEN_A, first.block_timestamp_utc,
        50 if mixed else 0, 6, first.source_evidence_id, "fixture:receipt"))
    stores[0].append(trade(30, "SELL", TOKEN_A, CHILD, second=30, target_raw=200_000))
    if direct_sell:
        stores[0].append(trade(31, "SELL", TOKEN_A, WALLET, second=31, target_raw=100_000))
    if retransfer:
        second = transfer(21, CHILD, GRANDCHILD, 100_000, second=40)
        stores[1].append(second)
        stores[2].append_balance(watch.lineage_id, WalletAssetBalanceEvidenceV1(
            CHAIN, GRANDCHILD, TOKEN_A, second.block_timestamp_utc, 0, 6,
            second.source_evidence_id, "fixture:receipt"))
    return watch


def test_downstream_transfer_sell_root_sell_and_retransfer(stores, monkeypatch):
    add_live_lineage(stores, direct_sell=True, retransfer=True)
    result = analyze(stores, monkeypatch)
    assert result.downstream["buy_lineages"] == 1
    assert result.downstream["root_direct_sells"] == 1
    assert result.downstream["tokens_transferred_downstream"] == 1
    assert result.downstream["downstream_recipients"] == 2
    assert result.downstream["downstream_canonical_sells"] == 1
    assert result.downstream["retransfers"] == 1
    assert len(result.graph["relationships"]) == 2
    assert result.graph["common_ownership_inferred"] is False


def test_mixed_inventory_keeps_downstream_sell_ambiguous(stores, monkeypatch):
    add_live_lineage(stores, mixed=True)
    result = analyze(stores, monkeypatch)
    assert result.downstream["mixed_inventory_nodes"] == 1
    assert result.downstream["ambiguous_attribution_nodes"] == 1
    lineage = result.downstream["lineages"][0]
    child = next(row for row in lineage["nodes"] if row["wallet_address"] == CHILD)
    assert child["remaining_observed_raw"] is None
    assert child["downstream_sell_attribution"] == "AMBIGUOUS"


def test_partial_exit_and_observable_holding_duration_require_evidence(stores, monkeypatch):
    add_live_lineage(stores, direct_sell=True)
    result = analyze(stores, monkeypatch)
    assert result.behavior["partial_exits_demonstrated"] == 1
    assert result.behavior["observable_holding_durations"]


def test_time_window_and_chain_isolation(stores, monkeypatch):
    stores[0].append(trade(1, second=1))
    other = replace(trade(2, second=40), chain="robinhood:mainnet")
    stores[0].append(other)
    stores[0].append(trade(3, second=50))
    result = analyze(stores, monkeypatch,
                     start="2026-09-18T00:00:30Z", end="2026-09-18T00:00:55Z")
    assert result.coverage["canonical_trades"] == 1
    assert result.identity["analysis_start"] == "2026-09-18T00:00:30.000000Z"


def test_text_and_json_outputs_use_market_outcome_not_pnl(stores, monkeypatch, capsys, tmp_path):
    stores[0].append(trade(1))
    result = analyze(stores, monkeypatch)
    text = render_text(result)
    assert "MARKET OUTCOME AFTER TRADE" in text
    assert "not wallet PnL" in text
    payload = json.dumps(result.to_dict(), sort_keys=True)
    assert '"schema_version": "manual-wallet-analysis/v1"' in payload

    for store in stores: store.close()
    paths = [tmp_path / name for name in (
        "trades.sqlite3", "transfers.sqlite3", "lineages.sqlite3", "shadow.sqlite3")]
    assert main(["--chain", CHAIN, "--wallet", WALLET,
                 "--trade-db", str(paths[0]), "--transfer-db", str(paths[1]),
                 "--lineage-db", str(paths[2]), "--shadow-db", str(paths[3]),
                 "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out)["schema_version"] == "manual-wallet-analysis/v1"


def test_core_has_no_network_or_chain_client_imports():
    source = (Path(__file__).resolve().parents[2]
              / "src/m3m3/wallet_intelligence/manual_analysis_v1.py").read_text().lower()
    assert all(value not in source for value in (
        "urllib", "requests", "httpx", "solanawalletactivityrpcv1",
        "gmgn", "private_key", "send_transaction", "machine learning", "llm"))
