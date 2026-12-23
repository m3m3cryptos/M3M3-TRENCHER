import sqlite3
import unittest
from unittest import mock

from m3m3.ingestion.gmgn.acquisition import acquire_chain
from m3m3.storage.legacy_schema import ensure_legacy_schema


class GMGNAcquisitionTests(unittest.TestCase):
    def test_acquisition_persists_and_tracks_normalized_tokens(self):
        db = sqlite3.connect(":memory:")
        db.close()

        payload = {"new_creation": [{"address": "TOKEN1", "market_cap": 100_000}]}
        normalized = {
            "chain": "sol",
            "address": "TOKEN1",
            "symbol": "TEST",
            "market_cap": 100_000,
            "liquidity": 10_000,
        }

        class Client:
            def run(self, args):
                return mock.Mock(returncode=0, payload=payload, stderr="")

        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trenches.db"
            result = acquire_chain(
                "sol",
                normalizer=lambda token, chain: {**normalized, "chain": chain},
                db_path=path,
                client=Client(),
                raw_dir=Path(tmp) / "raw",
            )

            self.assertEqual(result.discovered, 1)
            self.assertEqual(result.normalized, 1)
            self.assertEqual(result.persisted, 1)
            self.assertEqual(result.duplicate, 0)
            self.assertEqual(result.invalid, 0)
            self.assertTrue(result.tracking[0].tracked)

            connection = sqlite3.connect(path)
            connection.row_factory = sqlite3.Row
            try:
                ensure_legacy_schema(connection)
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0], 1)
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM tracked_tokens").fetchone()[0], 1)
            finally:
                connection.close()

    def test_invalid_normalized_token_is_counted_and_not_persisted(self):
        payload = {"new_creation": [{"address": "TOKEN1"}]}

        class Client:
            def run(self, args):
                return mock.Mock(returncode=0, payload=payload, stderr="")

        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trenches.db"
            result = acquire_chain(
                "sol",
                normalizer=lambda token, chain: {"chain": chain},
                db_path=path,
                client=Client(),
                raw_dir=Path(tmp) / "raw",
            )
            self.assertEqual(result.discovered, 1)
            self.assertEqual(result.invalid, 1)
            self.assertEqual(result.persisted, 0)
            self.assertEqual(result.tracking, ())


if __name__ == "__main__":
    unittest.main()
