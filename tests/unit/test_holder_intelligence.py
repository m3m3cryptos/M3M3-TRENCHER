import unittest

from m3m3.wallet_intelligence import holder_metrics


class HolderIntelligenceTests(unittest.TestCase):
    def test_pool_row_is_excluded_and_chip_features_are_observed(self):
        rows = [
            {"address": "POOL", "addr_type": 2, "amount_percentage": 50},
            {"address": "DEV", "amount_percentage": 30, "tags": ["creator"], "buy_volume_cur": 100, "sell_volume_cur": 0},
            {"address": "A", "amount_percentage": 20, "maker_token_tags": ["bundler", "fresh_wallet"], "sell_volume_cur": 10, "sell_tx_count_cur": 1},
        ]
        result = holder_metrics({"holders": rows}, creator_address="DEV")
        self.assertEqual(result["returned_holders"], 2)
        self.assertAlmostEqual(result["top5_concentration"], 50.0)
        self.assertEqual(result["tag_counts"]["bundler"], 1)
        self.assertTrue(result["dev_buying"])
        self.assertFalse(result["dev_selling"])
        self.assertEqual(result["top5_selling_count"], 1)

    def test_unknown_metrics_are_not_fabricated(self):
        result = holder_metrics([{"address": "A", "amount_percentage": 100}])
        self.assertIsNone(result["high_balance_count"])
        self.assertIsNone(result["low_balance_count"])
        self.assertEqual(result["diamond_hands_count"], 0)

    def test_tagged_holders_preserve_observed_chip_and_dev_metrics(self):
        rows = [
            {"address": "POOL", "addr_type": 2, "amount_percentage": 50},
            {
                "address": "DEV",
                "amount_percentage": 30,
                "tags": ["dev", "bundler"],
                "buy_amount": 10,
                "realized_profit": 2,
            },
            {
                "address": "SNIPER",
                "amount_percentage": 20,
                "tags": ["sniper", "fresh_wallet"],
                "buy_amount": 5,
            },
        ]

        result = holder_metrics(rows, creator_address="DEV", snapshot_epoch=1_789_060_000)

        self.assertEqual(result["returned_holders"], 2)
        self.assertEqual(result["top10_concentration"], 50.0)
        self.assertEqual(result["tag_counts"]["bundler"], 1)
        self.assertEqual(result["tag_counts"]["sniper"], 1)
        self.assertEqual(result["tag_counts"]["fresh_wallet"], 1)
        self.assertEqual(result["tag_counts"]["dev"], 1)
        self.assertEqual(result["dev_realized_profit"], 2.0)
        self.assertEqual(result["top5_profitable_count"], 1)
        self.assertEqual(result["diamond_hands_count"], 2)


if __name__ == "__main__":
    unittest.main()
