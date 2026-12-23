"""Read-only composition of canonical wallet-intelligence evidence."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3

from m3m3.events.manual_wallet_analysis_v1 import ManualWalletAnalysisV1
from m3m3.events.wallet_capital_flow_v1 import exact_signed_decimal
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.normalization.fused_market_price_v1 import CHAIN_NAMES, load_fused_market_prices
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.wallet_intelligence.capital_flow_v1 import (
    project_trade_asset_flows, project_wallet_capital_flow_history,
)
from m3m3.wallet_intelligence.downstream_token_flow_v1 import (
    LineageWatchPolicyV1, evaluate_wallet_token_lineage,
)
from m3m3.wallet_intelligence.trade_outcome_v1 import evaluate_trade_market_outcome
from m3m3.wallet_graph.activity import graph_transfer_evidence

HORIZONS = (300, 600, 1800)


def _micros(value):
    parsed = datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _asset_key(asset):
    return asset.identity


def _asset_dict(asset, metadata=None):
    metadata = {} if metadata is None else metadata
    descriptive = metadata.get(asset.identifier, {}) if asset.identifier is not None else {}
    identifier = asset.identifier
    if asset.kind == "NATIVE":
        display = "NATIVE"
    else:
        display = identifier if len(identifier) < 9 else f"{identifier[:4]}...{identifier[-4:]}"
    label = descriptive.get("symbol") or descriptive.get("name")
    return {"kind": asset.kind, "identifier": identifier,
            "symbol": descriptive.get("symbol"), "name": descriptive.get("name"),
            "display": f"{label} ({display})" if label else display}


def _asset_metadata(connection, chain):
    fused_chain = next((key for key, value in CHAIN_NAMES.items() if value == chain), None)
    if fused_chain is None:
        return {}
    exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fused_v1_snapshots'").fetchone()
    if exists is None:
        return {}
    result = {}
    for address, payload in connection.execute(
            "SELECT address,snapshot_json FROM fused_v1_snapshots "
            "WHERE upper(chain)=? ORDER BY fused_at_utc,snapshot_id", (fused_chain,)):
        identity = json.loads(payload).get("identity", {})
        symbol, name = identity.get("symbol"), identity.get("name")
        if symbol or name:
            result[address] = {"symbol": symbol, "name": name}
    return result


def _fused_prices(connection, chain):
    exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fused_v1_snapshots'").fetchone()
    return () if exists is None else load_fused_market_prices(connection, chain=chain)


def _format_exact(raw, decimals):
    return format(exact_signed_decimal(raw, decimals), "f")


def _median_text(values):
    rows = sorted(values)
    if not rows:
        return None
    middle = len(rows) // 2
    if len(rows) % 2:
        return str(rows[middle])
    total = rows[middle - 1] + rows[middle]
    sign = "-" if total < 0 else ""
    absolute = abs(total)
    return f"{sign}{absolute // 2}" + (".5" if absolute % 2 else "")


def _return_summary(values):
    rows = [item for item in values if item is not None]
    return {
        "available": len(rows),
        "positive": sum(item > 0 for item in rows),
        "zero": sum(item == 0 for item in rows),
        "negative": sum(item < 0 for item in rows),
        "minimum_bps": min(rows) if rows else None,
        "median_bps": _median_text(rows),
        "maximum_bps": max(rows) if rows else None,
    }


def _outcome_section(trades, prices, as_of_utc):
    as_of = _micros(as_of_utc)
    result = {"label": "MARKET OUTCOME AFTER TRADE", "horizons": {}}
    for horizon in HORIZONS:
        by_type = {}
        for trade_type in ("BUY", "SELL"):
            selected = [item for item in trades if item.trade_type == trade_type]
            pending = [item for item in selected
                       if _micros(item.block_timestamp_utc) + horizon * 1_000_000 > as_of]
            matured = [item for item in selected if item not in pending]
            outcomes = [evaluate_trade_market_outcome(item, prices, horizon) for item in matured]
            evaluable = [item for item in outcomes if item.coverage_status != "INSUFFICIENT"]
            insufficient = [item for item in outcomes if item.coverage_status == "INSUFFICIENT"]
            by_type[trade_type] = {
                "pending": len(pending), "evaluable": len(evaluable),
                "insufficient": len(insufficient),
                "close_return": _return_summary(
                    [item.close_return_bps for item in evaluable]),
                "mfe": _return_summary(
                    [item.max_favorable_excursion_bps for item in evaluable]),
                "mae": _return_summary(
                    [item.max_adverse_excursion_bps for item in evaluable]),
                "plus_20_reached": sum(item.hit_plus_20pct is True for item in evaluable),
                "plus_50_reached": sum(item.hit_plus_50pct is True for item in evaluable),
                "plus_100_2x_reached": sum(item.hit_plus_100pct is True for item in evaluable),
                "sell_followed_by_20_drop": sum(
                    item.sell_followed_by_20pct_drop is True for item in evaluable),
                "sell_followed_by_50_drop": sum(
                    item.sell_followed_by_50pct_drop is True for item in evaluable),
            }
        result["horizons"][str(horizon)] = by_type
    return result


def _capital_flow(trades, chain, wallet, sequences, metadata):
    buckets = {}
    for trade in trades:
        for flow in project_trade_asset_flows(trade):
            row = buckets.setdefault(flow.asset, {
                "decimals": flow.decimals, "inflow": 0, "outflow": 0,
                "event_ids": [],
            })
            if row["decimals"] != flow.decimals:
                raise ValueError("same canonical asset has contradictory decimals")
            if flow.raw_delta > 0:
                row["inflow"] += flow.raw_delta
            else:
                row["outflow"] += -flow.raw_delta
            row["event_ids"].extend(flow.contributing_event_ids)
    assets = []
    for asset in sorted(buckets, key=_asset_key):
        row = buckets[asset]; net = row["inflow"] - row["outflow"]
        assets.append({
            "asset": _asset_dict(asset, metadata), "decimals": row["decimals"],
            "inflow_raw": row["inflow"],
            "inflow_exact": _format_exact(row["inflow"], row["decimals"]),
            "outflow_raw": row["outflow"],
            "outflow_exact": _format_exact(row["outflow"], row["decimals"]),
            "net_raw": net, "net_exact": _format_exact(net, row["decimals"]),
            "contributing_event_ids": sorted(set(row["event_ids"])),
        })
    return {"scope": "OBSERVED_CANONICAL_TRADES", "wallet_balance_inferred": False,
            "assets": assets, "sequence_count": len(sequences)}


def _lineage_evaluations(trades, all_chain_trades, transfers, lineage_store, analysis_end):
    by_root = {row.root_buy_event_id: row for row in lineage_store.list_lineages()}
    evaluations = []
    for root in (item for item in trades if item.trade_type == "BUY"):
        watch = by_root.get(root.event_id)
        if watch is None or watch.chain != root.chain:
            continue
        end = analysis_end or watch.expires_at_utc
        scoped_transfers = [item for item in transfers
                            if item.block_timestamp_utc < end]
        scoped_trades = [item for item in all_chain_trades
                         if item.block_timestamp_utc < end]
        balances = [item for item in lineage_store.list_balances(watch.lineage_id)
                    if item.observed_at_utc < end]
        evaluations.append(evaluate_wallet_token_lineage(
            root, scoped_transfers, scoped_trades, balances,
            policy=LineageWatchPolicyV1(
                watch.max_hops, watch.max_wallets,
                max(1, (_micros(watch.expires_at_utc)
                        - _micros(watch.root_timestamp_utc)) // 1_000_000))))
    return tuple(evaluations)


def _downstream_section(evaluations):
    nodes = [node for item in evaluations for node in item.nodes]
    child_nodes = [node for node in nodes if node.hop_depth > 0]
    edges = {edge.transfer_id: edge for item in evaluations for edge in item.edges}
    root_direct = [node for node in nodes if node.hop_depth == 0
                   and node.observed_canonical_sell_raw > 0]
    return {
        "buy_lineages": len(evaluations),
        "root_direct_sells": len(root_direct),
        "tokens_transferred_downstream": sum(
            item.status.propagated_raw_amount > 0 for item in evaluations),
        "downstream_recipients": len({edge.child_wallet for edge in edges.values()}),
        "downstream_canonical_sells": sum(
            node.observed_canonical_sell_raw > 0 for node in child_nodes),
        "retransfers": sum(edge.hop_depth > 1 for edge in edges.values()),
        "mixed_inventory_nodes": sum(node.inventory_status == "MIXED" for node in nodes),
        "unknown_inventory_nodes": sum(node.inventory_status == "UNKNOWN" for node in nodes),
        "ambiguous_attribution_nodes": sum(
            node.downstream_sell_attribution == "AMBIGUOUS" for node in nodes),
        "lineages": [item.to_dict() for item in evaluations],
    }


def _behavior(trades, sequences, evaluations, metadata):
    buys = Counter(item.target.asset for item in trades if item.trade_type == "BUY")
    visits = Counter(item.target.asset for item in trades)
    holdings = []
    by_asset_buys = defaultdict(list)
    for trade in trades:
        if trade.trade_type == "BUY":
            by_asset_buys[trade.target.asset].append(trade)
        else:
            prior = [item for item in by_asset_buys[trade.target.asset]
                     if item.block_timestamp_utc <= trade.block_timestamp_utc]
            if prior:
                anchor = prior[-1]
                holdings.append({
                    "asset": _asset_dict(trade.target.asset, metadata),
                    "buy_event_id": anchor.event_id, "sell_event_id": trade.event_id,
                    "observed_duration_seconds": _format_exact(
                        _micros(trade.block_timestamp_utc)
                        - _micros(anchor.block_timestamp_utc), 6),
                })
    partial = []
    for evaluation in evaluations:
        root = next(node for node in evaluation.nodes if node.hop_depth == 0)
        if (root.inventory_status == "CLEAN" and root.observed_canonical_sell_raw > 0
                and root.remaining_observed_raw is not None
                and root.remaining_observed_raw > 0):
            partial.append(evaluation.lineage.lineage_id)
    rotations = [{"sequence_id": item.sequence_id,
                  "asset_path": [_asset_dict(asset, metadata) for asset in item.asset_path],
                  "trade_count": item.trade_count}
                 for item in sequences if item.trade_count > 1]
    recipient_counts = Counter(edge.child_wallet for item in evaluations for edge in item.edges)
    return {
        "repeat_buys": sum(max(0, count - 1) for count in buys.values()),
        "repeat_buy_assets": [{"asset": _asset_dict(asset, metadata), "buy_count": count}
                              for asset, count in sorted(buys.items(), key=lambda row: _asset_key(row[0]))
                              if count > 1],
        "partial_exits_demonstrated": len(partial),
        "partial_exit_lineage_ids": sorted(partial),
        "token_revisit_count": sum(max(0, count - 1) for count in visits.values()),
        "observable_holding_durations": holdings,
        "capital_rotation_sequences": rotations,
        "recurrent_recipients": [{"wallet": wallet, "transfer_count": count}
                                 for wallet, count in sorted(recipient_counts.items())
                                 if count > 1],
    }


def _graph(evaluations, wallet, transfers, metadata):
    edges = {edge.transfer_id: edge for item in evaluations for edge in item.edges}
    canonical = graph_transfer_evidence(
        item for item in transfers if item.transfer_id in edges)
    relationships = [{
        "relationship_type": evidence.relation_type,
        "source_wallet": evidence.transfer.source_wallet,
        "destination_wallet": evidence.transfer.destination_wallet,
        "asset": _asset_dict(evidence.transfer.asset, metadata),
        "raw_amount": evidence.transfer.raw_amount,
        "exact_amount": format(evidence.transfer.exact_amount, "f"),
        "decimals": evidence.transfer.decimals,
        "transfer_id": evidence.transfer.transfer_id,
        "hop_depth": edges[evidence.transfer.transfer_id].hop_depth,
    } for evidence in canonical]
    counterparties = Counter()
    for row in relationships:
        if row["source_wallet"] == wallet:
            counterparties[row["destination_wallet"]] += 1
        if row["destination_wallet"] == wallet:
            counterparties[row["source_wallet"]] += 1
    return {"relationships": relationships,
            "recurrent_counterparties": [
                {"wallet": address, "relationship_count": count}
                for address, count in sorted(counterparties.items()) if count > 1],
            "common_ownership_inferred": False}


def analyze_wallet(*, wallet, chain, trade_store, transfer_store, lineage_store,
                   fused_connection, activity_store=None, start=None, end=None,
                   now=_now, recent_limit=10, max_gap_seconds=300):
    if not isinstance(wallet, str) or not wallet or not isinstance(chain, str) or not chain:
        raise ValueError("wallet and chain required")
    start = None if start is None else utc_timestamp(start)
    end = None if end is None else utc_timestamp(end)
    if start is not None and end is not None and start >= end:
        raise ValueError("analysis start must precede end")
    as_of = end or utc_timestamp(now())
    trades = tuple(trade_store.query(wallet=wallet, chain=chain, start=start, end=end))
    history = project_wallet_capital_flow_history(
        trade_store, wallet=wallet, chain=chain, start=start, end=end,
        max_gap_seconds=max_gap_seconds)
    sequences = history["sequences"]
    all_chain_trades = tuple(trade_store.query(chain=chain, start=start, end=end))
    transfers = tuple(transfer_store.query(chain=chain, start=start, end=end))
    prices = tuple(_fused_prices(fused_connection, chain))
    metadata = _asset_metadata(fused_connection, chain)
    prices = tuple(item for item in prices if item.observed_at_utc <= as_of)
    target_assets = {item.target.asset for item in trades}
    relevant_prices = tuple(item for item in prices if item.asset in target_assets)
    evaluations = _lineage_evaluations(
        trades, all_chain_trades, transfers, lineage_store, end)
    activity_count = None
    if activity_store is not None:
        activity_count = activity_store.count_observations(
            chain=chain, wallet_address=wallet)
    recent = sorted(trades, key=lambda item: (
        item.block_timestamp_utc, item.event_id), reverse=True)[:recent_limit]
    coverage = {
        "canonical_trades": len(trades), "unique_tokens": len(target_assets),
        "first_observed_trade": trades[0].block_timestamp_utc if trades else None,
        "last_observed_trade": trades[-1].block_timestamp_utc if trades else None,
        "fused_market_observations_available": len(relevant_prices),
        "evaluable_outcomes": 0, "lineages_observed": len(evaluations),
        "transfer_evidence_observed": len({edge.transfer_id for item in evaluations
                                            for edge in item.edges}),
        "activity_observations": activity_count,
    }
    outcomes = _outcome_section(trades, relevant_prices, as_of)
    coverage["evaluable_outcomes"] = sum(
        values[trade_type]["evaluable"]
        for values in outcomes["horizons"].values()
        for trade_type in ("BUY", "SELL"))
    return ManualWalletAnalysisV1(
        identity={"chain": chain, "wallet": wallet, "analysis_start": start,
                  "analysis_end": end, "as_of_utc": as_of},
        coverage=coverage,
        activity={
            "buy_count": sum(item.trade_type == "BUY" for item in trades),
            "sell_count": sum(item.trade_type == "SELL" for item in trades),
            "unique_target_tokens": len(target_assets),
            "recent_canonical_trades": [item.to_dict() for item in recent],
        },
        capital_flow=_capital_flow(trades, chain, wallet, sequences, metadata),
        outcomes=outcomes,
        downstream=_downstream_section(evaluations),
        behavior=_behavior(trades, sequences, evaluations, metadata),
        graph=_graph(evaluations, wallet, transfers, metadata),
    )


def render_text(analysis):
    if not isinstance(analysis, ManualWalletAnalysisV1):
        raise ValueError("validated manual wallet analysis required")
    data = analysis.to_dict(); identity = data["identity"]
    activity = data["activity"]; coverage = data["coverage"]
    lines = ["WALLET ANALYSIS", _abbreviate(identity["wallet"]),
             f"Chain: {identity['chain']}", "", "ACTIVITY",
             f"Trades: {coverage['canonical_trades']}",
             f"BUY: {activity['buy_count']}", f"SELL: {activity['sell_count']}",
             f"Tokens: {activity['unique_target_tokens']}", "",
             "MARKET OUTCOME AFTER TRADE"]
    for horizon in HORIZONS:
        lines.append(f"{horizon}s")
        for trade_type in ("BUY", "SELL"):
            row = data["outcomes"]["horizons"][str(horizon)][trade_type]
            lines.append(
                f"{trade_type} pending/evaluable/insufficient: "
                f"{row['pending']}/{row['evaluable']}/{row['insufficient']}")
            lines.append(
                f"{trade_type} +20%/+50%/2x reached: "
                f"{row['plus_20_reached']}/{row['plus_50_reached']}/"
                f"{row['plus_100_2x_reached']}")
    downstream = data["downstream"]
    lines += ["", "DOWNSTREAM", f"Lineages: {downstream['buy_lineages']}",
              f"Root direct sells: {downstream['root_direct_sells']}",
              f"Transferred tokens: {downstream['tokens_transferred_downstream']}",
              f"Recipients: {downstream['downstream_recipients']}",
              f"Downstream canonical sells: {downstream['downstream_canonical_sells']}",
              f"Mixed inventory nodes: {downstream['mixed_inventory_nodes']}",
              f"Ambiguous attribution nodes: {downstream['ambiguous_attribution_nodes']}",
              "", "OBSERVED CAPITAL FLOW"]
    for row in data["capital_flow"]["assets"]:
        lines.append(
            f"{row['asset']['display']}: inflow {row['inflow_exact']}, "
            f"outflow {row['outflow_exact']}, net {row['net_exact']}")
    if not data["capital_flow"]["assets"]: lines.append("NOT_AVAILABLE")
    lines += [
              "", "CAPITAL ROTATION"]
    rotations = data["behavior"]["capital_rotation_sequences"]
    lines.extend(" -> ".join(asset["display"] for asset in row["asset_path"])
                 for row in rotations)
    if not rotations: lines.append("NOT_AVAILABLE")
    lines += ["", "DATA COVERAGE",
              f"Canonical trades: {coverage['canonical_trades']}",
              f"Fused market observations: {coverage['fused_market_observations_available']}",
              f"Evaluable market outcomes: {coverage['evaluable_outcomes']}",
              f"Transfer evidence: {coverage['transfer_evidence_observed']}",
              "", "Market outcomes describe the market after a trade; they are not wallet PnL."]
    return "\n".join(lines) + "\n"


def _abbreviate(value):
    return value if len(value) < 9 else f"{value[:4]}...{value[-4:]}"


def _parser():
    parser = argparse.ArgumentParser(description="Manual Wallet Analysis V1")
    parser.add_argument("--chain", required=True)
    parser.add_argument("--wallet", required=True)
    parser.add_argument("--trade-db", type=Path, required=True)
    parser.add_argument("--transfer-db", type=Path, required=True)
    parser.add_argument("--lineage-db", type=Path, required=True)
    parser.add_argument("--shadow-db", type=Path, required=True)
    parser.add_argument("--activity-db", type=Path)
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--format", choices=("text", "json"), default="text")
    parser.add_argument("--recent-limit", type=int, default=10)
    parser.add_argument("--max-gap-seconds", type=int, default=300)
    return parser


def _require_files(args):
    paths = [args.trade_db, args.transfer_db, args.lineage_db, args.shadow_db]
    if args.activity_db is not None: paths.append(args.activity_db)
    if any(not path.is_file() for path in paths):
        raise ValueError("all input stores must already exist")


def main(argv=None):
    args = _parser().parse_args(argv)
    _require_files(args)
    if args.recent_limit < 0:
        raise ValueError("recent limit must be nonnegative")
    from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
    activity = None
    shadow = sqlite3.connect(
        f"file:{args.shadow_db.resolve().as_posix()}?mode=ro", uri=True)
    shadow.row_factory = sqlite3.Row
    try:
        with (CanonicalWalletTradeStoreV1(args.trade_db) as trades,
              CanonicalWalletAssetTransferStoreV1(args.transfer_db) as transfers,
              LiveTokenLineageWatchStoreV1(args.lineage_db) as lineages):
            if args.activity_db is not None:
                activity = SolanaWalletActivityStoreV1(args.activity_db)
            analysis = analyze_wallet(
                wallet=args.wallet, chain=args.chain, trade_store=trades,
                transfer_store=transfers, lineage_store=lineages,
                fused_connection=shadow, activity_store=activity,
                start=args.start, end=args.end, recent_limit=args.recent_limit,
                max_gap_seconds=args.max_gap_seconds)
            if args.format == "json":
                print(json.dumps(analysis.to_dict(), sort_keys=True, separators=(",", ":")))
            else:
                print(render_text(analysis), end="")
    finally:
        if activity is not None: activity.close()
        shadow.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
