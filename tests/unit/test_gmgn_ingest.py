import json
import tempfile
import unittest
from pathlib import Path

from m3m3.ingestion.gmgn.ingest import flatten, ingest_file
from m3m3.storage import connection_with_schema


class GMGNIngestTests(unittest.TestCase):
    def test_flatten_preserves_core_and_wallet_fields(self):
        obj = {
            "chain": "sol", "address": "TOKEN1",
            "normalized": {
                "identity": {"chain": "sol", "address": "TOKEN1", "symbol": "TEST"},
                "market": {"market_cap": 100000, "liquidity": 25000, "price": 1.5, "holder_count": 42},
                "flow": {"buy_volume_24h": 7000, "sell_volume_24h": 3000, "buys_1h": 12},
                "wallets": {"smart_wallets": 4, "fresh_wallets": 8, "sniper_wallets": 2},
                "creator": {"creator_address": "DEV1"},
            },
            "derived": {"buy_ratio": 0.7}, "raw_audit": {"gmgn_category": "new_creation"},
        }
        token = flatten(obj)
        self.assertEqual(token["address"], "TOKEN1")
        self.assertEqual(token["symbol"], "TEST")
        self.assertEqual(token["creator"], "DEV1")
        self.assertEqual(token["smart_wallets"], 4)
        self.assertEqual(token["fresh_wallets"], 8)
        self.assertEqual(token["buys_1h"], 12)
        self.assertEqual(token["net_buy_24h"], 4000)
        self.assertEqual(token["gmgn_category"], "new_creation")

    def test_ingest_file_persists_snapshot_and_full_raw_evidence(self):
        obj = {
            "timestamp": "2026-09-13T10:00:00Z", "chain": "sol", "address": "TOKEN1",
            "normalized": {
                "identity": {"chain": "sol", "address": "TOKEN1", "symbol": "TEST"},
                "market": {"market_cap": 100000, "liquidity": 25000},
                "flow": {}, "wallets": {}, "creator": {}, "launchpad": {}, "social": {}, "security": {},
            },
            "raw": {"info": {"symbol": "TEST"}, "security": {"renounced_mint": True}},
        }
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "trenches.db"
            raw_path = Path(tmp) / "sol_TOKEN1.json"
            raw_path.write_text(json.dumps(obj), encoding="utf-8")
            conn = connection_with_schema(db_path)
            try:
                self.assertEqual(ingest_file(conn, raw_path), "inserted")
                row = conn.execute("SELECT id, token_id FROM snapshots ORDER BY id DESC LIMIT 1").fetchone()
                self.assertIsNotNone(row)
                token = conn.execute("SELECT address FROM tokens WHERE id = ?", (row[1],)).fetchone()
                self.assertEqual(token[0], "TOKEN1")
                evidence = conn.execute("SELECT source, payload_json FROM snapshot_evidence WHERE snapshot_id = ?", (row[0],)).fetchone()
                self.assertIsNotNone(evidence)
                self.assertEqual(evidence[0], "gmgn_adapter")
                self.assertIn('"renounced_mint":true', evidence[1])
            finally:
                conn.close()

    def test_ingest_file_rejects_missing_timestamp(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "trenches.db"
            raw_path = Path(tmp) / "sol_TOKEN1.json"
            raw_path.write_text(json.dumps({"address": "TOKEN1", "normalized": {}}), encoding="utf-8")
            conn = connection_with_schema(db_path)
            try:
                self.assertEqual(ingest_file(conn, raw_path), "skip")
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
