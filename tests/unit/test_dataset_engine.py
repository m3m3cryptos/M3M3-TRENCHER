import unittest
from datetime import datetime, timedelta

from m3m3.ml.dataset import build_token_dataset, strip_future_columns


class DatasetEngineTests(unittest.TestCase):
    def test_each_snapshot_becomes_an_entry_without_future_fields(self):
        base = datetime(2026, 1, 1, 12, 0, 0)
        token = {"id": 1, "chain": "sol", "address": "A", "symbol": "X", "name": "X"}
        snapshots = [
            {"id": 10, "timestamp": base.isoformat(), "market_cap": 100, "liquidity": 50, "buys_24h": 10, "sells_24h": 5},
            {"id": 11, "timestamp": (base + timedelta(seconds=30)).isoformat(), "market_cap": 120, "liquidity": 60, "buys_24h": 12, "sells_24h": 6},
        ]
        rows = build_token_dataset(token, snapshots)
        self.assertEqual(len(rows), 2)
        self.assertNotIn("future_30s_max_mc", rows[0])
        self.assertEqual(rows[1]["mc_multiple"], 1.2)

    def test_safety_barrier_drops_unapproved_fields(self):
        cleaned = strip_future_columns([{"token_id": 1, "market_cap": 100, "future_30s_hit_2x": 1, "unexpected": "x"}])
        self.assertNotIn("future_30s_hit_2x", cleaned[0])
        self.assertNotIn("unexpected", cleaned[0])
        self.assertEqual(cleaned[0]["market_cap"], 100)


if __name__ == "__main__":
    unittest.main()
