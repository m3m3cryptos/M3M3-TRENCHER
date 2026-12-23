import unittest
from datetime import datetime, timedelta

from m3m3.ml.labels.builder import build_labels, calculate_statistics


class LabelEngineTests(unittest.TestCase):
    def test_labels_use_only_strictly_future_snapshots(self):
        base = datetime(2026, 1, 1, 12, 0, 0)
        dataset = [{"token_id": 1, "snapshot_id": 10, "chain": "sol", "address": "A", "symbol": "X", "timestamp": base.isoformat()}]
        snapshots = [
            {"id": 10, "token_id": 1, "timestamp": base.isoformat(), "market_cap": 100},
            {"id": 11, "token_id": 1, "timestamp": (base + timedelta(seconds=30)).isoformat(), "market_cap": 120},
            {"id": 12, "token_id": 1, "timestamp": (base + timedelta(seconds=60)).isoformat(), "market_cap": 200},
        ]
        labels, stats = build_labels(dataset, snapshots)
        self.assertEqual(stats["matched_rows"], 1)
        self.assertEqual(labels[0]["future_30s_hit_20pct"], 1)
        self.assertEqual(labels[0]["future_30s_hit_2x"], 0)
        self.assertEqual(labels[0]["future_60s_hit_2x"], 1)

    def test_statistics_are_derived_from_future_labels(self):
        labels = [{"future_30s_available": 1, "future_30s_hit_20pct": 1, "future_30s_hit_50pct": 0,
                   "future_30s_hit_2x": 0, "future_30s_hit_3x": 0, "future_30s_hit_5x": 0, "future_30s_hit_10x": 0}]
        stats = calculate_statistics(labels)
        self.assertEqual(stats["30"]["rows_available"], 1)
        self.assertEqual(stats["30"]["20pct"], 1)

    def test_labels_sort_and_normalize_snapshot_times_before_future_lookup(self):
        dataset = [{"token_id": 1, "snapshot_id": 10, "timestamp": "2026-01-01T12:00:00+00:00"}]
        snapshots = [
            {"id": 12, "token_id": 1, "timestamp": "2026-01-01T13:00:30+01:00", "market_cap": 130},
            {"id": 10, "token_id": 1, "timestamp": "2026-01-01T12:00:00", "market_cap": 100},
            {"id": 11, "token_id": 1, "timestamp": "2026-01-01T12:00:30Z", "market_cap": 120},
        ]

        labels, stats = build_labels(dataset, snapshots)

        self.assertEqual(stats["matched_rows"], 1)
        self.assertEqual(labels[0]["future_30s_snapshot_count"], 2)
        self.assertEqual(labels[0]["future_30s_hit_20pct"], 1)


if __name__ == "__main__":
    unittest.main()
