import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from m3m3.storage.legacy_schema import ensure_legacy_schema
from scanner import database


class LegacySchemaParityTests(unittest.TestCase):
    @staticmethod
    def _snapshot(path: Path):
        conn = sqlite3.connect(path)
        try:
            tables = {
                row[0]: [tuple(row) for row in conn.execute(f"PRAGMA table_info({row[0]})")]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
                )
            }
            indexes = {}
            for row in conn.execute(
                "SELECT name, tbl_name FROM sqlite_master WHERE type='index' ORDER BY name"
            ):
                name, table_name = row
                if not name or name.startswith("sqlite_"):
                    continue
                columns = tuple(
                    info[2]
                    for info in conn.execute(f"PRAGMA index_info({name})")
                )
                indexes[name] = (table_name, columns)
            return tables, indexes
        finally:
            conn.close()

    def test_canonical_legacy_schema_matches_database_initializer(self):
        with tempfile.TemporaryDirectory() as tmp:
            old_path = Path(tmp) / "old.db"
            canonical_path = Path(tmp) / "canonical.db"

            with patch.object(database, "DB_PATH", old_path):
                database.init_database()

            conn = sqlite3.connect(canonical_path)
            try:
                ensure_legacy_schema(conn)
            finally:
                conn.close()

            old_tables, old_indexes = self._snapshot(old_path)
            canonical_tables, canonical_indexes = self._snapshot(canonical_path)

            self.assertEqual(old_tables, canonical_tables)
            self.assertEqual(old_indexes, canonical_indexes)


if __name__ == "__main__":
    unittest.main()
