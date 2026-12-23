from unittest import TestCase

from m3m3.ingestion.gmgn.parser import extract_error, parse_json_payload, unwrap_data


class GMGNParserTests(TestCase):
    def test_parses_object_payload(self):
        payload = parse_json_payload('{"data":{"symbol":"TEST"}}')
        self.assertEqual(payload["data"]["symbol"], "TEST")

    def test_rejects_non_object_json(self):
        with self.assertRaises(ValueError):
            parse_json_payload('[1, 2, 3]')

    def test_unwraps_only_dictionary_data(self):
        self.assertEqual(unwrap_data({"data": {"x": 1}}), {"x": 1})
        self.assertEqual(unwrap_data({"data": [1]}), {"data": [1]})

    def test_extracts_explicit_error(self):
        self.assertEqual(extract_error({"error": "rate limited"}), "rate limited")
        self.assertIsNone(extract_error({"message": ""}))
