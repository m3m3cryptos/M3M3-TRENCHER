import sqlite3
import unittest
from datetime import datetime

from m3m3.ingestion.gmgn.tracking import (
    classify_market_cap,
    market_cap_value,
    register_tracked_token,
)
from m3m3.storage.legacy_schema import ensure_legacy_schema


class GMGNTrackingTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.connection.row_factory = sqlite3.Row
        ensure_legacy_schema(self.connection)
        self.now = datetime(2026, 9, 13, 12, 0, 0)

    def tearDown(self):
        self.connection.close()

    def token(self, market_cap):
        return {
            "chain": "sol",
            "address": f"TOKEN{market_cap}",
            "symbol": "TEST",
            "market_cap": market_cap,
            "liquidity": 1000,
        }

    def test_market_cap_boundaries_are_inclusive(self):
        self.assertEqual(classify_market_cap(5999), "LOW")
        self.assertEqual(classify_market_cap(6000), "ELIGIBLE")
        self.assertEqual(classify_market_cap(2_000_000), "ELIGIBLE")
        self.assertEqual(classify_market_cap(2_000_001), "HIGH")

    def test_missing_or_invalid_market_cap_is_low(self):
        self.assertIsNone(market_cap_value({"market_cap": None}))
        self.assertIsNone(market_cap_value({"market_cap": "not-a-number"}))
        self.assertEqual(classify_market_cap(None), "LOW")

    def test_new_eligible_token_enters_tracking(self):
        result = register_tracked_token(self.connection, self.token(100_000), now=self.now)
        self.assertTrue(result.tracked)
        self.assertEqual(result.status, "TRACKING")
        row = self.connection.execute("SELECT * FROM tracked_tokens").fetchone()
        self.assertEqual(row["initial_market_cap"], 100_000)
        self.assertEqual(row["first_seen"], self.now.isoformat())

    def test_existing_tracking_moves_to_filtered_low_when_mc_unknown(self):
        token = self.token(100_000)
        first = register_tracked_token(self.connection, token, now=self.now)
        self.assertTrue(first.tracked)
        token["market_cap"] = None
        second = register_tracked_token(self.connection, token, now=self.now)
        self.assertFalse(second.tracked)
        self.assertEqual(second.status, "FILTERED_LOW_MC")

    def test_filtered_token_reactivates_when_it_returns_to_zone(self):
        token = self.token(50_000)
        first = register_tracked_token(self.connection, token, now=self.now)
        self.assertTrue(first.tracked)
        token["market_cap"] = 5_000
        filtered = register_tracked_token(self.connection, token, now=self.now)
        self.assertFalse(filtered.tracked)
        self.assertEqual(filtered.status, "FILTERED_LOW_MC")
        token["market_cap"] = 50_000
        second = register_tracked_token(self.connection, token, now=self.now)
        self.assertTrue(second.tracked)
        self.assertEqual(second.reason, "reactivated")
        self.assertEqual(second.status, "TRACKING")

    def test_existing_tracking_moves_to_filtered_high(self):
        token = self.token(50_000)
        register_tracked_token(self.connection, token, now=self.now)
        token["market_cap"] = 2_500_000
        result = register_tracked_token(self.connection, token, now=self.now)
        self.assertFalse(result.tracked)
        self.assertEqual(result.status, "FILTERED_HIGH_MC")


if __name__ == "__main__":
    unittest.main()
