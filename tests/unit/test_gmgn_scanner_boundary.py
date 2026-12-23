import unittest
from unittest import mock

from scanner import gmgn_scanner


class GMGNScannerBoundaryTests(unittest.TestCase):
    @mock.patch("scanner.gmgn_scanner.discover_chain")
    def test_get_trenches_delegates_acquisition(self, discover):
        discover.return_value = ({"new_creation": []}, [])
        self.assertEqual(gmgn_scanner.get_trenches("sol"), {"new_creation": []})
        discover.assert_called_once_with("sol")

    def test_extract_tokens_uses_canonical_discovery(self):
        payload = {
            "new_creation": [{"address": "A"}],
            "near_completion": [{"address": "B"}],
        }
        result = gmgn_scanner.extract_tokens(payload)
        self.assertEqual([item["address"] for item in result], ["A", "B"])
        self.assertEqual(result[0]["_gmgn_category"], "new_creation")

    @mock.patch("scanner.gmgn_scanner.GMGNClient")
    def test_legacy_command_helper_routes_through_client(self, client_cls):
        response = mock.Mock(returncode=0, payload={"ok": True}, stderr="")
        client_cls.return_value.run.return_value = response
        self.assertEqual(gmgn_scanner.run_gmgn_command(["gmgn-cli", "market", "trenches"]), {"ok": True})
        client_cls.assert_called_once_with(executable="gmgn-cli")
        client_cls.return_value.run.assert_called_once_with(["market", "trenches"])


if __name__ == "__main__":
    unittest.main()
