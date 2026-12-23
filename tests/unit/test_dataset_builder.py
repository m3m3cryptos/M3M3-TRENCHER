import unittest
from datetime import datetime, timezone

from m3m3.ml.dataset.builder import (
    calculate_derived_features,
    create_dataset_row,
    strip_future_columns,
)


class DatasetBuilderTests(unittest.TestCase):
    def test_derived_features_are_entry_time_metrics(self):
        current = {"market_cap": 200.0, "liquidity": 75.0, "volume_24h": 50.0, "buys_24h": 3, "sells_24h": 1}
        previous = {"market_cap": 100.0, "liquidity": 50.0, "volume_24h": 25.0}
        result = calculate_derived_features(current, previous)
        self.assertEqual(result["mc_multiple"], 2.0)
        self.assertEqual(result["buy_pressure"], 0.75)
        self.assertEqual(result["sell_pressure"], 0.25)

    def test_dataset_row_does_not_contain_future_labels(self):
        token = {"id": 1, "chain": "sol", "address": "A", "symbol": "TEST", "name": "Test"}
        snapshots = [
            {"id": 10, "timestamp": "2026-01-01T00:00:00+00:00", "market_cap": 100.0},
            {"id": 11, "timestamp": "2026-01-01T00:01:00+00:00", "market_cap": 200.0},
        ]
        prepared = __import__("m3m3.ml.dataset.builder", fromlist=["prepare_snapshots"]).prepare_snapshots(snapshots)
        row = create_dataset_row(token, prepared, 0)
        self.assertNotIn("winner", row)
        self.assertNotIn("future_max_market_cap", row)
        self.assertNotIn("time_to_max", row)
        self.assertEqual(row["market_cap"], 100.0)

    def test_strip_future_columns_is_a_final_safety_barrier(self):
        cleaned = strip_future_columns([{"market_cap": 10, "winner": 1, "target_30m": 2}])
        self.assertNotIn("winner", cleaned[0])
        self.assertNotIn("target_30m", cleaned[0])
        self.assertEqual(cleaned[0]["market_cap"], 10)


if __name__ == "__main__":
    unittest.main()
