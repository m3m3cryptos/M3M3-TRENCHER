import unittest

from scripts.audit.dataset_quality import audit_labels, audit_rows, feature_stats


class DatasetQualityTests(unittest.TestCase):
    def test_feature_stats_near_constant_uses_numeric_denominator(self):
        result = feature_stats([1, 1, 1, 2, None, "text"])
        self.assertEqual(result["missing_pct"], 16.667)
        self.assertEqual(result["numeric_non_null"], 4)
        self.assertEqual(result["near_constant_pct"], 75.0)

    def test_audit_rows_only_reports_canonical_ml_features(self):
        rows = [
            {
                "token_id": 1,
                "snapshot_id": 10,
                "chain": "sol",
                "address": "A",
                "symbol": "TEST",
                "name": "Test",
                "timestamp": "2026-01-01T00:00:00+00:00",
                "market_cap": 100.0,
                "future_max_market_cap": 500.0,
            },
            {
                "token_id": 1,
                "snapshot_id": 11,
                "chain": "sol",
                "address": "A",
                "symbol": "TEST",
                "name": "Test",
                "timestamp": "2026-01-01T00:01:00+00:00",
                "market_cap": 110.0,
                "future_max_market_cap": 600.0,
            },
        ]
        result = audit_rows(rows)
        self.assertIn("market_cap", result["feature_quality"])
        self.assertNotIn("future_max_market_cap", result["feature_quality"])
        self.assertIn("future_max_market_cap", result["extra_dataset_fields"])
        self.assertEqual(result["timestamp_order_violations"], 0)

    def test_label_audit_reports_300_600_1800(self):
        labels = {
            "rows": [
                {
                    "future_300s_available": 1,
                    "future_300s_hit_20pct": 1,
                    "future_600s_available": 1,
                    "future_600s_hit_20pct": 0,
                    "future_1800s_available": 0,
                    "future_1800s_hit_20pct": 0,
                },
                {
                    "future_300s_available": 1,
                    "future_300s_hit_20pct": 0,
                    "future_600s_available": 0,
                    "future_600s_hit_20pct": 0,
                    "future_1800s_available": 1,
                    "future_1800s_hit_20pct": 1,
                },
            ]
        }
        result = audit_labels(labels)
        self.assertEqual(result["horizons"]["300"]["rows_with_future"], 2)
        self.assertEqual(result["horizons"]["300"]["positive_rows"], 1)
        self.assertEqual(result["horizons"]["600"]["rows_with_future"], 1)
        self.assertEqual(result["horizons"]["1800"]["positive_rows"], 1)


if __name__ == "__main__":
    unittest.main()
