import unittest

from m3m3.ingestion.gmgn.quality import audit_raw, build_data_quality, calculate_flow_coverage, flatten


class GMGNQualityTests(unittest.TestCase):
    def test_flatten_keeps_lists_as_leaves(self):
        result = flatten({"market": {"price": 1}, "tags": ["smart", "fresh"]})
        self.assertEqual(result["market.price"], 1)
        self.assertEqual(result["tags"], ["smart", "fresh"])

    def test_flow_coverage_counts_present_values(self):
        result = calculate_flow_coverage({"volume_1m": 10, "buys_1m": 2})
        self.assertEqual(result["1m"]["present"], 2)
        self.assertEqual(result["1m"]["total"], 6)
        self.assertAlmostEqual(result["1m"]["ratio"], 2 / 6)
        self.assertEqual(result["5m"]["present"], 0)

    def test_data_quality_preserves_market_cap_source(self):
        normalized = {
            "market": {"price": 1, "market_cap": 100, "market_cap_source": "gmgn_direct", "liquidity": 20},
            "flow": {"volume_1h": 50},
            "creator": {"creator_address": "DEV"},
            "wallets": {"smart_wallets": 2},
            "security": {"honeypot": False},
            "pool": {"pool_address": "POOL"},
        }
        result = build_data_quality(normalized, {"price": 1}, {"honeypot": False})
        self.assertTrue(result["info_available"])
        self.assertTrue(result["security_available"])
        self.assertEqual(result["market_cap_source"], "gmgn_direct")
        self.assertTrue(result["creator_available"])
        self.assertTrue(result["wallet_intelligence_available"])
        self.assertTrue(result["pool_available"])

    def test_raw_audit_reports_nested_field_names(self):
        result = audit_raw(
            {"price": {"price": 1}, "dev": {"creator_address": "D"}, "wallet_tags_stat": {"smart_wallets": 1}},
            {"lock_summary": {"is_locked": True}},
        )
        self.assertEqual(result["info_top_level_fields"], 3)
        self.assertEqual(result["price_fields"], ["price"])
        self.assertEqual(result["dev_fields"], ["creator_address"])
        self.assertEqual(result["wallet_fields"], ["smart_wallets"])
        self.assertEqual(result["security_lock_fields"], ["is_locked"])


if __name__ == "__main__":
    unittest.main()
