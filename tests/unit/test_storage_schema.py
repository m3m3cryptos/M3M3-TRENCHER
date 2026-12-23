import sqlite3
import unittest

from m3m3.storage.schema import ensure_intelligence_schema


class StorageSchemaTests(unittest.TestCase):
    def test_creates_intelligence_tables_without_legacy_tables(self):
        connection = sqlite3.connect(":memory:")
        try:
            ensure_intelligence_schema(connection)
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            self.assertTrue(
                {
                    "wallet_events",
                    "wallet_relations",
                    "capital_migrations",
                    "snapshot_evidence",
                }.issubset(tables)
            )
            self.assertNotIn("tokens", tables)
            self.assertNotIn("snapshots", tables)
        finally:
            connection.close()

    def test_migrates_legacy_wallet_relations_without_discarding_evidence(self):
        connection = sqlite3.connect(":memory:")
        try:
            connection.executescript(
                """
                CREATE TABLE tokens (id INTEGER PRIMARY KEY, address TEXT NOT NULL);
                INSERT INTO tokens(id, address) VALUES (7, 'TOKEN');
                CREATE TABLE wallet_relations (
                    id INTEGER PRIMARY KEY, chain TEXT NOT NULL, source_address TEXT NOT NULL,
                    target_address TEXT NOT NULL, token_id INTEGER NOT NULL,
                    relation_type TEXT NOT NULL, observed_at TEXT NOT NULL, evidence_tags TEXT
                );
                INSERT INTO wallet_relations
                VALUES (1, 'sol', 'SOURCE', 'TARGET', 7, 'bundler', '2026-01-01T00:00:00', '["bundler"]');
                """
            )

            ensure_intelligence_schema(connection)

            row = connection.execute(
                """SELECT source_wallet, target_wallet, token, relation_type,
                          first_seen, last_seen, observation_count, source
                   FROM wallet_relations"""
            ).fetchone()
            self.assertEqual(
                row,
                ("SOURCE", "TARGET", "TOKEN", "bundler", "2026-01-01T00:00:00", "2026-01-01T00:00:00", 1, "legacy_wallet_relations"),
            )
            archives = connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='wallet_relations_legacy_v1'"
            ).fetchone()
            self.assertIsNotNone(archives)
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
