import sqlite3
import unittest

from m3m3.ingestion.gmgn.adapter import normalize_gmgn
from m3m3.storage.legacy_schema import ensure_legacy_schema
from m3m3.storage.repositories import save_snapshot, save_snapshot_evidence
from m3m3.storage.schema import ensure_intelligence_schema


class CanonicalPipelineIntegrationTests(unittest.TestCase):
    def payload(self):
        return {
            "info": {
                "address": "So11111111111111111111111111111111111111112",
                "symbol": "PIPE",
                "name": "Pipeline Token",
                "price": {"price": 2.0, "volume_5m": 500, "buy_volume_5m": 300, "sell_volume_5m": 200, "buys_5m": 10, "sells_5m": 5, "swaps_5m": 15},
                "market_cap": 10000,
                "liquidity": 2000,
                "holder_count": 100,
                "creation_timestamp": 900,
                "pool": {"initial_liquidity": 1000, "pool_address": "POOL"},
                "dev": {"creator_address": "DEV", "creator_token_balance": 0},
                "stat": {"creator_created_count": 1},
                "wallet_tags_stat": {"smart_wallets": 10, "fresh_wallets": 20, "bundler_wallets": 2, "sniper_wallets": 3},
                "launchpad_progress": 0.25,
            },
            "security": {"can_sell": 1, "can_not_sell": 0, "buy_tax": 2, "sell_tax": 3},
        }

    def test_raw_to_canonical_snapshot_to_sqlite(self):
        snapshot = normalize_gmgn(self.payload(), chain="solana", observed_at="2026-09-13T14:00:00Z", now=1000, raw_ref="integration:fixture")
        connection = sqlite3.connect(":memory:")
        try:
            ensure_legacy_schema(connection)
            ensure_intelligence_schema(connection)
            token = {
                "chain": snapshot.identity.chain,
                "address": snapshot.identity.address,
                "symbol": snapshot.identity.symbol,
                "name": snapshot.identity.name,
                "creator": snapshot.creator.get("creator_address"),
                "launchpad": snapshot.raw.get("normalized", {}).get("launchpad", {}).get("launchpad"),
                "launchpad_platform": snapshot.raw.get("normalized", {}).get("launchpad", {}).get("launchpad_platform"),
                "created_timestamp": snapshot.raw.get("normalized", {}).get("identity", {}).get("creation_timestamp"),
                "market_cap": snapshot.market.get("market_cap"),
                "liquidity": snapshot.market.get("liquidity"),
                "price": snapshot.market.get("price"),
                "holder_count": snapshot.market.get("holder_count"),
                "volume_5m": snapshot.flow.get("volume_5m"),
                "buy_volume_5m": snapshot.flow.get("buy_volume_5m"),
                "sell_volume_5m": snapshot.flow.get("sell_volume_5m"),
                "smart_degen_count": snapshot.wallets.get("smart_wallets"),
                "sniper_count": snapshot.wallets.get("sniper_wallets"),
            }
            snapshot_id = save_snapshot(connection, token, snapshot.observed_at)
            self.assertIsNotNone(snapshot_id)
            save_snapshot_evidence(connection, snapshot_id, "gmgn", snapshot.raw)
            row = connection.execute("SELECT chain,address,symbol,market_cap,liquidity,holder_count FROM tokens JOIN snapshots ON snapshots.token_id=tokens.id").fetchone()
            self.assertEqual(row[:3], ("sol", snapshot.identity.address, "PIPE"))
            self.assertEqual(row[3:], (10000.0, 2000.0, 100))
            evidence = connection.execute("SELECT source,payload_json FROM snapshot_evidence WHERE snapshot_id=?", (snapshot_id,)).fetchone()
            self.assertEqual(evidence[0], "gmgn")
            self.assertIn("normalized", evidence[1])
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
