import unittest

from scanner.run_ml_batch_v3 import _decision_for


class SignalRuntimeBridgeTests(unittest.TestCase):
    def test_preserves_existing_decision(self):
        decision = {"status": "LEGACY", "candidate_score": 12}
        self.assertEqual(_decision_for({"decision": decision}), decision)

    def test_uses_canonical_signal_when_decision_missing(self):
        result = _decision_for(
            {
                "normalized": {
                    "market": {"liquidity": 2000, "market_cap": 10000, "holder_count": 100},
                    "flow": {"volume_5m": 500, "volume_1h": 1000, "volume_24h": 5000, "swaps_5m": 15, "swaps_1h": 100},
                    "wallets": {"smart_wallets": 10, "fresh_wallets": 20, "bundler_wallets": 2, "sniper_wallets": 3, "whale_wallets": 1},
                    "creator": {"creator_created_count": 0, "creator_token_balance": 0},
                    "security": {"honeypot": False, "blacklist": False, "renounced_mint": True, "renounced_freeze_account": True},
                },
                "derived": {
                    "liquidity_to_market_cap": 0.2,
                    "buy_pressure_5m": 0.6,
                    "buy_pressure_1m": 0.6,
                    "volume_to_market_cap_5m": 0.05,
                },
                "risk_quality": {"risk_score": 20, "quality_score": 90, "hard_reject": False},
            }
        )
        self.assertIn(result["status"], {"WATCH", "CANDIDATE", "STRONG_CANDIDATE"})
        self.assertIn("opportunity_score", result)
        self.assertEqual(result["engine"], "v1.8.8")


if __name__ == "__main__":
    unittest.main()
