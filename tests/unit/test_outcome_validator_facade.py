import contextlib
import io
import tempfile
import unittest
from pathlib import Path

from m3m3.evaluation import validator


class OutcomeValidatorTests(unittest.TestCase):
    def test_extract_preserves_nested_v19_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sol_AbCd_20260913_120000.json"
            path.write_text(
                '{"result": {"normalized": {"identity": {"chain": "sol", "address": "AbCd", "symbol": "TEST"}, "market": {"market_cap": 1000, "liquidity": 500, "holder_count": 12}}, "decision": {"candidate_score": 82, "status": "WATCH"}, "temporal": {"temporal_score": 31}, "risk_quality": {"risk_score": 12, "quality_score": 88}}}',
                encoding="utf-8",
            )
            row, error = validator.extract(path)

        self.assertIsNone(error)
        self.assertEqual(row["chain"], "sol")
        self.assertEqual(row["ca"], "AbCd")
        self.assertEqual(row["symbol"], "TEST")
        self.assertEqual(row["score"], 82.0)
        self.assertEqual(row["temporal"], 31.0)
        self.assertEqual(row["mc"], 1000.0)
        self.assertEqual(row["holders"], 12.0)

    def test_main_returns_one_when_snapshot_directory_is_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                result = validator.main(["--data-dir", tmp])

        self.assertEqual(result, 1)
        self.assertIn("No se encontraron snapshots", output.getvalue())

    def test_outcome_calculation_uses_canonical_engine(self):
        rows = [
            {"chain": "sol", "ca": "A", "timestamp": validator.datetime(2026, 9, 13, 12, 0), "mc": 100.0, "liq": 50.0, "holders": 10},
            {"chain": "sol", "ca": "A", "timestamp": validator.datetime(2026, 9, 13, 12, 5), "mc": 120.0, "liq": 60.0, "holders": 12},
        ]
        groups = validator.build_token_groups(rows)
        outcomes = validator.outcomes_for_group(groups["sol|A"])
        self.assertEqual(len(outcomes), 1)
        self.assertAlmostEqual(outcomes[0]["mc_return"], 0.20)
        self.assertAlmostEqual(outcomes[0]["liq_return"], 0.20)
        self.assertAlmostEqual(outcomes[0]["holder_return"], 0.20)
        self.assertEqual(outcomes[0]["elapsed_min"], 5.0)


if __name__ == "__main__":
    unittest.main()
