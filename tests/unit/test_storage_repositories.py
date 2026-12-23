import sqlite3
import unittest

from m3m3.storage.legacy_schema import ensure_legacy_schema
from m3m3.storage.repositories import (
    save_ai_decision,
    save_paper_trade,
    save_score,
    save_snapshot,
    upsert_token,
)


TOKEN = {
    "chain": "sol",
    "address": "AbCd1234EfGh5678",
    "symbol": "TEST",
    "name": "Test Token",
    "creator": "creator-1",
    "market_cap": 1000.0,
    "liquidity": 500.0,
    "volume_1h": 100.0,
    "buys_1h": 4,
}


class StorageRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        ensure_legacy_schema(self.connection)

    def tearDown(self):
        self.connection.close()

    def test_upsert_token_preserves_identity_and_updates_metadata(self):
        token_id = upsert_token(self.connection, TOKEN, "2026-01-01T00:00:00")
        updated = {**TOKEN, "name": "Updated Test Token"}
        self.assertEqual(
            upsert_token(self.connection, updated, "2026-01-01T00:01:00"),
            token_id,
        )
        row = self.connection.execute(
            "SELECT id,name,first_seen FROM tokens WHERE id=?", (token_id,)
        ).fetchone()
        self.assertEqual(row[0], token_id)
        self.assertEqual(row[1], "Updated Test Token")
        self.assertEqual(row[2], "2026-01-01T00:00:00")

    def test_snapshot_persists_only_schema_columns_and_returns_none_on_duplicate(self):
        first = save_snapshot(self.connection, TOKEN, "2026-01-01T00:00:00")
        duplicate = save_snapshot(self.connection, {**TOKEN, "not_a_column": 123}, "2026-01-01T00:00:00")
        self.assertIsInstance(first, int)
        self.assertIsNone(duplicate)
        row = self.connection.execute(
            "SELECT market_cap,liquidity,volume_1h,buys_1h FROM snapshots WHERE id=?", (first,)
        ).fetchone()
        self.assertEqual(tuple(row), (1000.0, 500.0, 100.0, 4))

    def test_score_ai_and_paper_trade_share_token_repository(self):
        score_id = save_score(
            self.connection,
            TOKEN,
            {
                "score": 82,
                "risk": 18,
                "decision": "WATCH",
                "hard_kill": False,
                "component_scores": {"liquidity": 80, "activity": 75},
                "kill_reasons": [],
            },
        )
        ai_id = save_ai_decision(
            self.connection, TOKEN, "qwen3:8b", "WATCH", 78, 22, ["test"]
        )
        trade_id = save_paper_trade(
            self.connection, TOKEN, "2026-01-01T00:00:00", 1.0, 1000.0, 100.0
        )
        self.assertGreater(score_id, 0)
        self.assertGreater(ai_id, 0)
        self.assertGreater(trade_id, 0)
        self.assertEqual(
            self.connection.execute("SELECT COUNT(*) FROM tokens").fetchone()[0], 1
        )


if __name__ == "__main__":
    unittest.main()
