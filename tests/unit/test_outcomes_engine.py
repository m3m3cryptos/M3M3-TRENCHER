import unittest
from datetime import datetime, timedelta

from m3m3.evaluation.outcomes import aggregate, build_token_groups, outcomes_for_group, pct_change


class OutcomeEngineTests(unittest.TestCase):
    def test_pct_change(self):
        self.assertAlmostEqual(pct_change(100, 125), 0.25)
        self.assertIsNone(pct_change(0, 10))

    def test_groups_keep_chain_and_address_separate(self):
        rows = [
            {"chain": "sol", "ca": "ABC", "timestamp": datetime.now()},
            {"chain": "robinhood", "ca": "ABC", "timestamp": datetime.now()},
        ]
        groups = build_token_groups(rows)
        self.assertEqual(set(groups), {"sol|ABC", "robinhood|ABC"})

    def test_next_observation_outcome(self):
        t0 = datetime(2026, 1, 1)
        items = [
            {"chain": "sol", "ca": "ABC", "timestamp": t0, "mc": 100, "liq": 20, "holders": 10},
            {"chain": "sol", "ca": "ABC", "timestamp": t0 + timedelta(minutes=5), "mc": 125, "liq": 25, "holders": 12},
        ]
        result = outcomes_for_group(items)
        self.assertEqual(len(result), 1)
        self.assertAlmostEqual(result[0]["mc_return"], 0.25)
        self.assertAlmostEqual(result[0]["liq_return"], 0.25)
        self.assertAlmostEqual(result[0]["holder_return"], 0.20)
        self.assertEqual(result[0]["elapsed_min"], 5)

    def test_aggregate(self):
        result = aggregate([{"mc_return": 0.25}, {"mc_return": -0.10}, {"mc_return": 0.50}])
        self.assertEqual(result["n"], 3)
        self.assertAlmostEqual(result["win20"], 2 / 3)
        self.assertAlmostEqual(result["loss20"], 0.0)


if __name__ == "__main__":
    unittest.main()
