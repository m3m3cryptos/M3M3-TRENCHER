import unittest

from m3m3.ingestion.gmgn.adapter import GMGNAdapter, normalize_gmgn


class GMGNAdapterTests(unittest.TestCase):
    def payload(self):
        return {
            "info": {
                "address": "So11111111111111111111111111111111111111112",
                "symbol": "TEST",
                "name": "Test Token",
                "price": {
                    "price": 2,
                    "volume_5m": 500,
                    "buy_volume_5m": 300,
                    "sell_volume_5m": 200,
                    "buys_5m": 10,
                    "sells_5m": 5,
                    "swaps_5m": 15,
                },
                "market_cap": 10000,
                "liquidity": 2000,
                "holder_count": 100,
                "creation_timestamp": 900,
                "wallet_tags_stat": {
                    "smart_wallets": 10,
                    "fresh_wallets": 20,
                    "bundler_wallets": 5,
                    "sniper_wallets": 3,
                },
                "stat": {
                    "creator_created_count": 2,
                    "creator_open_count": 1,
                },
                "dev": {
                    "creator_address": "Dev111111111111111111111111111111111111111",
                    "creator_token_balance": 0,
                },
                "pool": {"initial_liquidity": 1000},
                "launchpad_progress": 0.25,
            },
            "security": {
                "can_sell": 1,
                "can_not_sell": 0,
                "buy_tax": 2,
                "sell_tax": 3,
            },
        }

    def test_composes_extraction_and_derived_metrics(self):
        snapshot = GMGNAdapter().normalize(
            self.payload(), chain="solana", observed_at="2026-09-13T14:00:00+00:00", now=1000
        )
        self.assertEqual(snapshot.identity.chain, "sol")
        self.assertEqual(snapshot.identity.symbol, "TEST")
        self.assertEqual(snapshot.identity.label(), "TEST So11...1112")
        self.assertEqual(snapshot.derived["token_age_seconds"], 100)
        self.assertEqual(snapshot.derived["buy_pressure_5m"], 0.6)
        self.assertEqual(snapshot.derived["liquidity_change"], 1.0)
        self.assertEqual(snapshot.derived["sellability"], "YES")
        self.assertEqual(snapshot.wallets["smart_wallets"], 10)

    def test_retains_quality_and_raw_audit_evidence(self):
        snapshot = normalize_gmgn(
            self.payload(), chain="sol", observed_at="2026-09-13T14:00:00Z", now=1000, raw_ref="fixture:test"
        )
        self.assertEqual(snapshot.provenance.raw_ref, "fixture:test")
        self.assertIn("data_quality", snapshot.raw)
        self.assertIn("raw_audit", snapshot.raw)
        self.assertGreater(snapshot.raw["data_quality"]["normalized_fields"], 0)
        self.assertIn("address", snapshot.raw["raw_audit"]["info_top_level_keys"])


if __name__ == "__main__":
    unittest.main()
