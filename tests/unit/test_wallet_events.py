from unittest import TestCase

from scanner.wallet_events import WalletEvent


class WalletEventTests(TestCase):
    def test_valid_event(self):
        event = WalletEvent(
            chain="sol", timestamp="2026-09-13T10:00:00", wallet="w1",
            token="A", event_type="buy", source="test", confidence=0.9,
        )
        event.validate()
        self.assertEqual(event.to_dict()["event_type"], "BUY")

    def test_rejects_unknown_event_type(self):
        event = WalletEvent(
            chain="sol", timestamp="2026-09-13T10:00:00", wallet="w1",
            token="A", event_type="GUESS", source="test",
        )
        with self.assertRaises(ValueError):
            event.validate()


if __name__ == "__main__":
    import unittest
    unittest.main()
