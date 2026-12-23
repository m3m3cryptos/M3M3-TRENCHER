import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.normalization import normalize_observation


class NormalizationContractTests(unittest.TestCase):
    def test_grouped_payload_is_canonicalized(self):
        snapshot = normalize_observation(
            {
                "info": {"address": "7xK3ExampleTokenABCDEF", "symbol": "TEST", "name": "Test"},
                "normalized": {
                    "market": {"market_cap": 12000, "liquidity": 900},
                    "flow": {"volume_5m": 2500, "buys_5m": 12, "sells_5m": 5},
                    "wallets": {"smart_wallets": 3},
                },
            },
            chain="sol",
            observed_at="2026-09-13T10:00:00+00:00",
            source="test",
        )
        self.assertEqual(snapshot.identity.address, "7xK3ExampleTokenABCDEF")
        self.assertEqual(snapshot.market["market_cap"], 12000)
        self.assertEqual(snapshot.flow["volume_5m"], 2500)
        self.assertEqual(snapshot.wallets["smart_wallets"], 3)

    def test_missing_values_are_not_invented(self):
        snapshot = normalize_observation(
            {"address": "0xA8Example91c2", "symbol": "RH"},
            chain="robinhood",
            observed_at="2026-09-13T10:00:00+00:00",
            source="test",
        )
        self.assertIsNone(snapshot.market.get("market_cap"))
        self.assertEqual(snapshot.identity.symbol, "RH")

    def test_zero_and_false_are_preserved(self):
        snapshot = normalize_observation(
            {
                "address": "7xK3ZeroFalseABCDEF",
                "market_cap": 0,
                "liquidity": 0,
                "is_honeypot": False,
                "security": {"blacklist": False},
            },
            chain="sol",
            observed_at="2026-09-13T10:00:00+00:00",
            source="test",
        )
        self.assertEqual(snapshot.market["market_cap"], 0)
        self.assertEqual(snapshot.market["liquidity"], 0)
        self.assertIs(snapshot.security["blacklist"], False)

    def test_token_label_uses_contract_abbreviation(self):
        snapshot = normalize_observation(
            {"address": "0xA8ExampleToken91c2", "symbol": "RH"},
            chain="robinhood",
            observed_at="2026-09-13T10:00:00+00:00",
            source="test",
        )
        self.assertEqual(snapshot.identity.label(), "RH 0xA8...91c2")


if __name__ == "__main__":
    unittest.main()
