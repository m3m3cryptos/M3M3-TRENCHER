from unittest import TestCase

from scanner.capital_migration import detect_migrations


class CapitalMigrationTests(TestCase):
    def test_detects_shared_wallet_capital_migration(self):
        events = [
            {"chain": "sol", "timestamp": "2026-09-13T10:00:00", "wallet": "w1", "token": "A", "event_type": "SELL", "amount_usd": 100, "source": "test", "tx_hash": "s1"},
            {"chain": "sol", "timestamp": "2026-09-13T10:02:00", "wallet": "w1", "token": "B", "event_type": "BUY", "amount_usd": 90, "source": "test", "tx_hash": "b1"},
            {"chain": "sol", "timestamp": "2026-09-13T10:03:00", "wallet": "w2", "token": "A", "event_type": "SELL", "amount_usd": 120, "source": "test", "tx_hash": "s2"},
            {"chain": "sol", "timestamp": "2026-09-13T10:04:00", "wallet": "w2", "token": "B", "event_type": "BUY", "amount_usd": 110, "source": "test", "tx_hash": "b2"},
        ]
        result = detect_migrations(events, window_seconds=900, min_wallets=2)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["source_token"], "A")
        self.assertEqual(result[0]["destination_token"], "B")
        self.assertEqual(result[0]["wallet_count"], 2)
        self.assertEqual(result[0]["capital_usd"], 200)

    def test_does_not_infer_migration_from_unrelated_wallets(self):
        events = [
            {"chain": "sol", "timestamp": "2026-09-13T10:00:00", "wallet": "w1", "token": "A", "event_type": "SELL", "amount_usd": 100, "source": "test", "tx_hash": "s1"},
            {"chain": "sol", "timestamp": "2026-09-13T10:02:00", "wallet": "w2", "token": "B", "event_type": "BUY", "amount_usd": 100, "source": "test", "tx_hash": "b1"},
        ]
        self.assertEqual(detect_migrations(events, window_seconds=900, min_wallets=1), [])

    def test_separate_episodes_do_not_get_merged(self):
        events = [
            {"chain": "sol", "timestamp": "2026-09-13T10:00:00", "wallet": "w1", "token": "A", "event_type": "SELL", "amount_usd": 100, "source": "test", "tx_hash": "s1"},
            {"chain": "sol", "timestamp": "2026-09-13T10:01:00", "wallet": "w1", "token": "B", "event_type": "BUY", "amount_usd": 90, "source": "test", "tx_hash": "b1"},
            {"chain": "sol", "timestamp": "2026-09-13T11:00:00", "wallet": "w2", "token": "A", "event_type": "SELL", "amount_usd": 120, "source": "test", "tx_hash": "s2"},
            {"chain": "sol", "timestamp": "2026-09-13T11:01:00", "wallet": "w2", "token": "B", "event_type": "BUY", "amount_usd": 110, "source": "test", "tx_hash": "b2"},
        ]
        result = detect_migrations(events, window_seconds=900, min_wallets=1)
        self.assertEqual(len(result), 2)


if __name__ == "__main__":
    import unittest
    unittest.main()
