import sqlite3
import tempfile
import unittest
from pathlib import Path

from m3m3.storage.sqlite import connect


class TestStorageSqlite(unittest.TestCase):
    def test_connect_configures_connection_without_schema_side_effects(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "test.db"
            conn = connect(db)
            try:
                self.assertIsInstance(conn, sqlite3.Connection)
                self.assertEqual(conn.execute("PRAGMA foreign_keys").fetchone()[0], 1)
                self.assertEqual(conn.row_factory, sqlite3.Row)
                tables = conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
                self.assertEqual(tables, [])
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
