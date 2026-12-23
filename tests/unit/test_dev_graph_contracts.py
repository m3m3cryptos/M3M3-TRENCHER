import unittest

from m3m3.dev_reputation import DevTokenOutcome
from m3m3.wallet_graph import WalletRelation


class DevGraphContractTests(unittest.TestCase):
    def test_dev_outcome_is_explicit_and_normalized(self):
        outcome = DevTokenOutcome("rug", confidence=0.8).normalized()
        self.assertEqual(outcome.outcome, "RUG")

    def test_unknown_is_allowed_but_invalid_outcome_is_rejected(self):
        DevTokenOutcome().validate()
        with self.assertRaises(ValueError):
            DevTokenOutcome("GUESS").validate()

    def test_wallet_relation_requires_evidence_identity(self):
        relation = WalletRelation(
            chain="sol", source_wallet="w1", target_wallet="w2",
            relation_type="bundler", first_seen="2026-09-13T10:00:00",
            last_seen="2026-09-13T10:01:00", source="gmgn",
        )
        relation.validate()

        with self.assertRaises(ValueError):
            WalletRelation(
                chain="sol", source_wallet="w1", target_wallet="w1",
                relation_type="related", first_seen="t", last_seen="t", source="test",
            ).validate()


if __name__ == "__main__":
    unittest.main()
