import unittest
from unittest import mock

from scanner import analyze_token


class AnalyzeTokenPersistenceBoundaryTests(unittest.TestCase):
    @mock.patch("scanner.storage.save_snapshot_evidence")
    @mock.patch("scanner.storage.save_snapshot")
    @mock.patch("scanner.storage.connection_with_schema")
    def test_save_snapshot_uses_canonical_storage_boundary(
        self, connection_with_schema, save_snapshot, save_snapshot_evidence
    ):
        connection = mock.Mock()
        connection_with_schema.return_value = connection
        save_snapshot.return_value = 123

        ok, timestamp = analyze_token.save_snapshot_to_db(
            {"chain": "sol", "address": "TOKEN"},
            timestamp="2026-09-13T18:00:00",
            evidence={"raw": {"price": {"price": 1}}},
        )

        self.assertTrue(ok)
        self.assertEqual(timestamp, "2026-09-13T18:00:00")
        connection_with_schema.assert_called_once_with()
        save_snapshot.assert_called_once_with(
            connection,
            {"chain": "sol", "address": "TOKEN"},
            "2026-09-13T18:00:00",
        )
        save_snapshot_evidence.assert_called_once_with(
            connection,
            123,
            "gmgn_manual_analyze_token",
            {"raw": {"price": {"price": 1}}},
        )
        connection.commit.assert_called_once_with()
        connection.close.assert_called_once_with()

    @mock.patch("scanner.storage.save_snapshot_evidence")
    @mock.patch("scanner.storage.save_snapshot")
    @mock.patch("scanner.storage.connection_with_schema")
    def test_duplicate_snapshot_rolls_back_and_skips_evidence(
        self, connection_with_schema, save_snapshot, save_snapshot_evidence
    ):
        connection = mock.Mock()
        connection_with_schema.return_value = connection
        save_snapshot.return_value = None

        ok, reason = analyze_token.save_snapshot_to_db(
            {"chain": "sol", "address": "TOKEN"},
            timestamp="2026-09-13T18:00:00",
            evidence={"raw": {"price": {"price": 1}}},
        )

        self.assertFalse(ok)
        self.assertEqual(reason, "duplicate snapshot at 2026-09-13T18:00:00")
        connection.rollback.assert_called_once_with()
        save_snapshot_evidence.assert_not_called()
        connection.commit.assert_not_called()
        connection.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
