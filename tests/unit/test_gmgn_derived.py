import unittest

from m3m3.ingestion.gmgn.derived import buy_pressure, build_derived, ratio


class GMGNDerivedTests(unittest.TestCase):
    def test_ratio_handles_zero_and_missing(self):
        self.assertEqual(ratio(25, 100), 0.25)
        self.assertIsNone(ratio(25, 0))
        self.assertIsNone(ratio(None, 100))

    def test_buy_pressure_uses_volume_not_trade_count(self):
        flow = {"buy_volume_5m": 75, "sell_volume_5m": 25}
        self.assertEqual(buy_pressure(flow, "5m"), 0.75)

    def test_buy_pressure_preserves_zero_buy_volume(self):
        flow = {"buy_volume_1m": 0, "sell_volume_1m": 100}
        self.assertEqual(buy_pressure(flow, "1m"), 0.0)

    def test_build_derived_is_deterministic_when_now_is_supplied(self):
        normalized = {
            "identity": {"creation_timestamp": 900.0},
            "market": {"market_cap": 10000.0, "liquidity": 2000.0, "holder_count": 100},
            "flow": {
                "volume_5m": 500.0,
                "buy_volume_5m": 300.0,
                "sell_volume_5m": 200.0,
            },
            "pool": {"initial_liquidity": 1000.0},
            "creator": {"creator_created_count": 2, "creator_token_balance": 0},
            "wallets": {
                "smart_wallets": 10,
                "fresh_wallets": 20,
                "bundler_wallets": 5,
                "sniper_wallets": 3,
            },
            "launchpad": {"launchpad_progress": 0.25},
            "security": {"buy_tax": 2, "sell_tax": 3, "can_sell": 1, "can_not_sell": 0},
        }
        derived = build_derived(normalized, now=1000.0)
        self.assertEqual(derived["token_age_seconds"], 100.0)
        self.assertEqual(derived["liquidity_to_market_cap"], 0.2)
        self.assertEqual(derived["liquidity_change"], 1.0)
        self.assertEqual(derived["buy_pressure_5m"], 0.6)
        self.assertEqual(derived["volume_to_market_cap_5m"], 0.05)
        self.assertEqual(derived["net_buy_to_market_cap_5m"], 0.01)
        self.assertEqual(derived["smart_wallet_share"], 0.1)
        self.assertEqual(derived["fresh_wallet_share"], 0.2)
        self.assertEqual(derived["launchpad_progress_percent"], 25.0)
        self.assertEqual(derived["total_tax"], 5.0)
        self.assertEqual(derived["sellability"], "YES")


if __name__ == "__main__":
    unittest.main()
