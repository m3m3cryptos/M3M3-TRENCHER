import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scanner import database


class DatabaseFacadeTests(unittest.TestCase):
    def test_init_database_uses_canonical_legacy_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "trenches.db"
            with patch.object(database, "DB_PATH", db_path):
                database.init_database()
                tables = {
                    name for name in database.database_status()
                    if not name.startswith("sqlite_")
                }

            self.assertEqual(
                tables,
                {"tokens", "snapshots", "scores", "ai_decisions", "paper_trades", "tracked_tokens"},
            )

    def test_token_and_snapshot_wrappers_persist(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "trenches.db"
            token = {"chain": "sol", "address": "A" * 32, "symbol": "TEST"}
            with patch.object(database, "DB_PATH", db_path):
                database.init_database()
                token_id = database.get_or_create_token(token)
                snapshot_id = database.save_snapshot(
                    token,
                    timestamp="2026-01-01T00:00:00",
                )
                connection = sqlite3.connect(db_path)
                try:
                    self.assertEqual(
                        connection.execute("SELECT id FROM tokens").fetchone()[0],
                        token_id,
                    )
                    self.assertEqual(
                        connection.execute("SELECT id FROM snapshots").fetchone()[0],
                        snapshot_id,
                    )
                finally:
                    connection.close()

    def test_legacy_migration_helpers_are_exposed(self):
        self.assertTrue(callable(database.ensure_snapshot_columns))
        self.assertTrue(callable(database.migrate_chain_aliases))


if __name__ == "__main__":
    unittest.main()
