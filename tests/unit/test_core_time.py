from unittest import TestCase

from m3m3.core.time import canonical_timestamp, parse_timestamp


class CoreTimeTests(TestCase):
    def test_epoch_is_normalized_to_utc(self):
        self.assertEqual(canonical_timestamp(0), "1970-01-01T00:00:00")

    def test_zulu_timestamp_is_normalized_without_timezone(self):
        self.assertEqual(
            canonical_timestamp("2026-09-13T10:00:00Z"),
            "2026-09-13T10:00:00",
        )

    def test_offset_is_converted_to_utc(self):
        self.assertEqual(
            canonical_timestamp("2026-09-13T12:00:00+02:00"),
            "2026-09-13T10:00:00",
        )

    def test_invalid_timestamp_is_rejected(self):
        with self.assertRaises(ValueError):
            parse_timestamp("not-a-timestamp")
