import tempfile
import unittest
from pathlib import Path

from m3m3.ingestion.gmgn.batch import clean_ca, load_cas, validate_one, write_outputs
from m3m3.ingestion.gmgn.client import GMGNResponse


class FakeClient:
    def __init__(self, payload):
        self.payload = payload

    def run(self, args):
        return GMGNResponse(payload=self.payload, stdout="", stderr="", returncode=0)


class FakeAdapter:
    def normalize(self, payload, *, chain, observed_at):
        identity = type("Identity", (), {"chain": chain, "address": payload["address"], "symbol": "TEST", "name": "Test"})()
        return type("Snapshot", (), {
            "identity": identity,
            "observed_at": observed_at,
            "market": {"market_cap": 100000, "liquidity": 10000, "holder_count": 100, "price": 1},
            "flow": {"volume_1h": 1000, "volume_5m": 100, "swaps_1h": 20, "swaps_5m": 5},
            "wallets": {"smart_wallets": 2},
            "creator": {}, "security": {"renounced_mint": True, "renounced_freeze_account": True},
            "derived": {"liquidity_to_market_cap": 0.1, "buy_pressure_1h": 0.6, "buy_pressure_5m": 0.6},
            "raw": payload,
        })()


class GMGNBatchTests(unittest.TestCase):
    def test_clean_ca_supports_both_chains(self):
        self.assertEqual(clean_ca("sol|11111111111111111111111111111111"), ("sol", "11111111111111111111111111111111"))
        self.assertEqual(clean_ca("robinhood|0x" + "a" * 40), ("robinhood", "0x" + "a" * 40))
        self.assertIsNone(clean_ca("ethereum|0x" + "a" * 40))

    def test_load_cas_deduplicates_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cas.txt"
            ca = "11111111111111111111111111111111"
            path.write_text(f"# comment\n{ca}\nsol|{ca}\n", encoding="utf-8")
            self.assertEqual(load_cas([str(path)]), [("sol", ca)])

    def test_validate_one_uses_canonical_layers(self):
        ca = "11111111111111111111111111111111"
        row, observation = validate_one("sol", ca, client=FakeClient({"address": ca}), adapter=FakeAdapter())
        self.assertEqual(row["symbol"], "TEST")
        self.assertEqual(row["ca"], ca)
        self.assertEqual(row["returncode"], 0)
        self.assertIn("decision", observation)
        self.assertIn("temporal", observation)
        self.assertFalse(row["temporal_available"])

    def test_write_outputs_emits_json_and_csv(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows = [{field: "" for field in ["chain", "ca", "returncode", "symbol", "name", "market_cap", "liquidity", "holders", "risk_score", "quality_score", "candidate_score", "opportunity", "status", "risk_level", "hard_reject", "confidence", "flow_score", "momentum_score", "wallet_score", "creator_score", "security_score", "distribution", "temporal_score", "temporal_state", "temporal_flags", "temporal_available", "temporal_source", "temporal_snapshot_count", "positive_factors", "negative_factors", "reject_reasons", "json_file", "error"]}]
            rows[0].update(chain="sol", ca="x", returncode=0)
            json_path, csv_path = write_outputs(rows, output_dir=Path(tmp))
            self.assertTrue(json_path.exists())
            self.assertTrue(csv_path.exists())


if __name__ == "__main__":
    unittest.main()
