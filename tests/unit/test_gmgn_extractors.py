import unittest

from m3m3.ingestion.gmgn.extractors import (
    extract_creator,
    extract_flow,
    extract_market,
    extract_security,
    extract_wallets,
)


class GMGNExtractorTests(unittest.TestCase):
    def test_market_prefers_direct_market_cap(self):
        result = extract_market({
            "market_cap": 1234,
            "price": {"price": 2},
            "circulating_supply": 9999,
            "liquidity": 500,
            "holder_count": 12,
        })
        self.assertEqual(result["market_cap"], 1234.0)
        self.assertEqual(result["market_cap_source"], "gmgn_direct")
        self.assertEqual(result["holder_count"], 12)

    def test_market_derives_market_cap_when_direct_value_missing(self):
        result = extract_market({"price": {"price": 2}, "circulating_supply": 1000})
        self.assertEqual(result["market_cap"], 2000.0)
        self.assertEqual(result["market_cap_source"], "price_circulating_supply")

    def test_flow_preserves_zero_and_converts_types(self):
        result = extract_flow({"price": {"volume_5m": 0, "buys_5m": "4", "sell_volume_5m": "2.5"}})
        self.assertEqual(result["volume_5m"], 0.0)
        self.assertEqual(result["buys_5m"], 4)
        self.assertEqual(result["sell_volume_5m"], 2.5)

    def test_wallets_are_aggregate_observations(self):
        result = extract_wallets({"wallet_tags_stat": {"smart_wallets": "3", "sniper_wallets": 2}, "stat": {"fresh_wallet_rate": "0.4"}})
        self.assertEqual(result["smart_wallets"], 3)
        self.assertEqual(result["sniper_wallets"], 2)
        self.assertEqual(result["fresh_wallet_rate"], 0.4)

    def test_creator_extracts_history_and_ath(self):
        result = extract_creator({"dev": {"creator_address": "DEV", "ath_token_info": {"ath_mc": "5000"}}, "stat": {"creator_created_count": "7"}})
        self.assertEqual(result["creator_address"], "DEV")
        self.assertEqual(result["creator_created_count"], 7)
        self.assertEqual(result["creator_ath_mc"], 5000.0)

    def test_security_counts_only_explicit_blackholes(self):
        result = extract_security({"lock_summary": {"lock_detail": [{"is_blackhole": True, "percent": "0.4"}, {"is_blackhole": False, "percent": "0.2"}]}})
        self.assertEqual(result["lock_blackhole_count"], 1)
        self.assertAlmostEqual(result["lock_blackhole_percent"], 0.6, places=12)


if __name__ == "__main__":
    unittest.main()
