from unittest import TestCase

from m3m3.ingestion.gmgn.adapter import GMGNAdapter, normalize_gmgn


class GMGNAdapterContractTests(TestCase):
    def test_envelope_is_unwrapped_and_normalized(self):
        snapshot = normalize_gmgn(
            {
                "data": {
                    "info": {
                        "address": "7xK3ExampleTokenABCDEF",
                        "symbol": "TEST",
                    },
                    "normalized": {
                        "market": {"market_cap": 10000, "liquidity": 500},
                        "flow": {"volume_5m": 1200},
                    },
                }
            },
            chain="solana",
            observed_at="2026-09-13T10:00:00+00:00",
            raw_ref="raw/test.json",
        )
        self.assertEqual(snapshot.identity.chain, "sol")
        self.assertEqual(snapshot.identity.label(), "TEST 7xK3...CDEF")
        self.assertEqual(snapshot.market["liquidity"], 500)
        self.assertEqual(snapshot.provenance.source, "gmgn")
        self.assertEqual(snapshot.provenance.raw_ref, "raw/test.json")

    def test_instance_allows_source_override(self):
        adapter = GMGNAdapter(source="gmgn_fixture")
        snapshot = adapter.normalize(
            {"address": "0xA8ExampleToken91c2", "symbol": "RH"},
            chain="robinhood",
            observed_at="2026-09-13T10:00:00+00:00",
        )
        self.assertEqual(snapshot.provenance.source, "gmgn_fixture")
        self.assertEqual(snapshot.identity.label(), "RH 0xA8...91c2")


if __name__ == "__main__":
    import unittest

    unittest.main()
