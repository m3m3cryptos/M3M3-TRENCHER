import unittest
from unittest import mock

from m3m3.ingestion.gmgn.discovery import discover_chain, extract_tokens


class GMGNDiscoveryTests(unittest.TestCase):
    def test_extract_tokens_preserves_categories(self):
        payload = {
            "new_creation": [{"address": "A"}],
            "near_completion": [{"address": "B"}],
            "completed": [{"address": "C"}],
        }
        rows = extract_tokens(payload)
        self.assertEqual([row["address"] for row in rows], ["A", "B", "C"])
        self.assertEqual([row["_gmgn_category"] for row in rows], [
            "new_creation", "near_completion", "completed"
        ])

    def test_discovery_isolated_from_persistence(self):
        client = mock.Mock()
        client.run.return_value = mock.Mock(
            returncode=0,
            stderr="",
            payload={"new_creation": [{"address": "TOKEN"}]},
        )
        payload, rows = discover_chain("sol", client=client, limit=5)
        self.assertEqual(payload["new_creation"][0]["address"], "TOKEN")
        self.assertEqual(rows[0]["_gmgn_category"], "new_creation")
        client.run.assert_called_once_with([
            "market", "trenches", "--chain", "sol",
            "--type", "new_creation", "--limit", 5, "--raw"
        ])


if __name__ == "__main__":
    unittest.main()
