import sqlite3
import unittest

from m3m3.dev_reputation import DevTokenOutcome
from m3m3.dev_reputation.repository import ensure_schema, link_token, record_outcome, reputation, upsert_dev


class DevReputationRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.connection.execute(
            "CREATE TABLE tokens (id INTEGER PRIMARY KEY, chain TEXT, address TEXT)"
        )
        self.connection.execute("INSERT INTO tokens(id,chain,address) VALUES(1,'sol','TOKEN1')")
        ensure_schema(self.connection)

    def tearDown(self):
        self.connection.close()

    def test_reputation_does_not_treat_unknown_as_labeled(self):
        dev_id = upsert_dev(self.connection, chain="sol", address="DEV1", observed_at="2026-01-01T00:00:00")
        first = link_token(self.connection, dev_id=dev_id, token_id=1, observed_at="2026-01-01T00:00:00")
        record_outcome(
            self.connection,
            dev_token_id=first,
            outcome=DevTokenOutcome(outcome="RUG", confidence=0.9, source="validator", labeled_at="2026-01-02T00:00:00"),
        )
        self.connection.commit()
        metrics = reputation(self.connection, chain="sol", address="DEV1")
        self.assertEqual(metrics["token_count"], 1)
        self.assertEqual(metrics["labeled_count"], 1)
        self.assertEqual(metrics["unknown_count"], 0)
        self.assertEqual(metrics["rug_rate"], 1.0)
        self.assertEqual(metrics["success_rate"], 0.0)

    def test_invalid_outcome_is_rejected(self):
        dev_id = upsert_dev(self.connection, chain="sol", address="DEV2", observed_at="2026-01-01T00:00:00")
        relation_id = link_token(self.connection, dev_id=dev_id, token_id=1, observed_at="2026-01-01T00:00:00")
        with self.assertRaises(ValueError):
            record_outcome(
                self.connection,
                dev_token_id=relation_id,
                outcome=DevTokenOutcome(outcome="MAYBE"),
            )

    def test_reputation_cutoff_hides_future_outcome_label(self):
        dev_id = upsert_dev(
            self.connection, chain="sol", address="DEV3",
            observed_at="2026-01-01T00:00:00",
        )
        relation_id = link_token(
            self.connection, dev_id=dev_id, token_id=1,
            observed_at="2026-01-01T00:00:00",
        )
        record_outcome(
            self.connection, dev_token_id=relation_id,
            outcome=DevTokenOutcome(
                outcome="SUCCESS", confidence=1.0, source="validator",
                labeled_at="2026-01-03T00:00:00",
            ),
        )
        at_t = reputation(
            self.connection, chain="sol", address="DEV3",
            evaluated_at="2026-01-02T00:00:00",
        )
        after = reputation(
            self.connection, chain="sol", address="DEV3",
            evaluated_at="2026-01-04T00:00:00",
        )
        self.assertEqual(at_t["token_count"], 1)
        self.assertEqual(at_t["labeled_count"], 0)
        self.assertIsNone(at_t["success_rate"])
        self.assertEqual(after["labeled_count"], 1)
        self.assertEqual(after["success_rate"], 1.0)


if __name__ == "__main__":
    unittest.main()
