import sqlite3
import unittest

from m3m3.storage.legacy_schema import SNAPSHOT_COMPAT_COLUMNS, ensure_legacy_schema


class LegacySchemaTests(unittest.TestCase):
    def test_creates_expected_tables_and_indexes(self):
        connection = sqlite3.connect(":memory:")
        try:
            ensure_legacy_schema(connection)
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            }
            self.assertEqual(
                tables,
                {"tokens", "snapshots", "scores", "ai_decisions", "paper_trades", "tracked_tokens"},
            )
            indexes = {
                row[0]
                for row in connection.execute("SELECT name FROM sqlite_master WHERE type='index'")
            }
            self.assertTrue({
                "idx_tokens_chain_address", "idx_snapshots_token_time", "uq_snapshots_token_timestamp",
                "idx_scores_token_time", "idx_ai_token_time", "idx_tracked_status",
            } <= indexes)
        finally:
            connection.close()

    def test_snapshot_compatibility_columns_are_present(self):
        connection = sqlite3.connect(":memory:")
        try:
            ensure_legacy_schema(connection)
            columns = {row[1] for row in connection.execute("PRAGMA table_info(snapshots)")}
            self.assertTrue(set(SNAPSHOT_COMPAT_COLUMNS) <= columns)
            self.assertIn("buy_volume_1h", columns)
            self.assertIn("sell_volume_24h", columns)
            self.assertIn("buys_6h", columns)
            self.assertIn("sells_6h", columns)
        finally:
            connection.close()

    def test_is_idempotent(self):
        connection = sqlite3.connect(":memory:")
        try:
            ensure_legacy_schema(connection)
            ensure_legacy_schema(connection)
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchone()[0],
                6,
            )
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
