import unittest
from unittest import mock

from scanner import analyze_token


class AnalyzeTokenHolderBoundaryTests(unittest.TestCase):
    @mock.patch("m3m3.wallet_intelligence.holder_metrics")
    def test_holder_metrics_delegates_to_canonical_layer(self, canonical):
        expected = {"top5_concentration": 42.0}
        canonical.return_value = expected
        raw = {"holders": [{"address": "A", "amount_percentage": 42}]}

        result = analyze_token.holder_metrics(raw, "DEV", 123.0)

        self.assertIs(result, expected)
        canonical.assert_called_once_with(raw, "DEV", 123.0)

    @mock.patch("scanner.storage.save_snapshot_evidence")
    @mock.patch("scanner.storage.save_snapshot", return_value=7)
    @mock.patch("scanner.storage.connection_with_schema")
    def test_snapshot_persistence_uses_canonical_storage_and_evidence(
        self, connection, save_snapshot, save_evidence
    ):
        conn = connection.return_value
        snapshot = {"chain": "sol", "address": "TOKEN", "symbol": "TEST", "market_cap": 1000}
        evidence = {"info": {"symbol": "TEST"}}

        saved, detail = analyze_token.save_snapshot_to_db(snapshot, "2026-01-01T00:00:00", evidence)

        self.assertTrue(saved)
        self.assertEqual(detail, "2026-01-01T00:00:00")
        save_snapshot.assert_called_once_with(conn, snapshot, "2026-01-01T00:00:00")
        save_evidence.assert_called_once_with(conn, 7, "gmgn_manual_analyze_token", evidence)
        conn.commit.assert_called_once_with()
        conn.close.assert_called_once_with()

    @mock.patch("scanner.storage.save_snapshot", return_value=None)
    @mock.patch("scanner.storage.connection_with_schema")
    def test_duplicate_snapshot_does_not_write_evidence(self, connection, save_snapshot):
        conn = connection.return_value
        saved, detail = analyze_token.save_snapshot_to_db(
            {"chain": "sol", "address": "TOKEN"}, "2026-01-01T00:00:00", {"info": {}}
        )

        self.assertFalse(saved)
        self.assertIn("duplicate snapshot", detail)
        conn.rollback.assert_called_once_with()
        conn.commit.assert_not_called()
        conn.close.assert_called_once_with()

    def test_build_snapshot_projects_observed_chip_metrics(self):
        snapshot = analyze_token.build_snapshot(
            {"symbol": "TST", "price": {}},
            {},
            {},
            {"observed_float_rate": 0.5, "bundler_rate": 0.3, "sniper_rate": 0.2},
            "sol",
            "TOKEN",
        )

        self.assertEqual(snapshot["chip_observed_float_rate"], 0.5)
        self.assertEqual(snapshot["chip_bundler_rate"], 0.3)
        self.assertEqual(snapshot["chip_sniper_rate"], 0.2)


if __name__ == "__main__":
    unittest.main()
