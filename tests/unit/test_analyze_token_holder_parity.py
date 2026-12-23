import unittest

from m3m3.wallet_intelligence import holder_metrics as canonical_holder_metrics
from scanner.analyze_token import holder_metrics as legacy_holder_metrics


class AnalyzeTokenHolderParityTests(unittest.TestCase):
    def test_legacy_analyzer_matches_canonical_holder_layer(self):
        rows = [
            {
                "address": "DEV",
                "amount_percentage": 42,
                "tags": ["creator", "smart_money"],
                "buy_volume_cur": 250,
                "sell_volume_cur": 0,
                "buy_tx_count_cur": 2,
                "holding_days": 1.5,
            },
            {
                "address": "A",
                "amount_percentage": 18,
                "maker_token_tags": ["bundler", "fresh_wallet"],
                "sell_volume_cur": 25,
                "sell_tx_count_cur": 1,
            },
            {
                "address": "B",
                "amount_percentage": 10,
                "tags": ["sniper", "kol"],
                "buy_volume_cur": 10,
                "sell_volume_cur": 0,
            },
            {"address": "POOL", "addr_type": 2, "amount_percentage": 30},
        ]
        payload = {"holders": rows}
        legacy = legacy_holder_metrics(payload, creator_address="DEV", snapshot_epoch=2_000_000_000)
        canonical = canonical_holder_metrics(payload, creator_address="DEV", snapshot_epoch=2_000_000_000)
        self.assertEqual(legacy, canonical)


if __name__ == "__main__":
    unittest.main()
