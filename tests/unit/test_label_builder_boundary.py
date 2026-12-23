import unittest

from scanner import label_builder
from m3m3.ml.labels.builder import build_labels as canonical_build_labels


class LabelBuilderBoundaryTests(unittest.TestCase):
    def test_legacy_build_labels_delegates_to_canonical_engine(self):
        dataset = [
            {
                "token_id": 7,
                "snapshot_id": 1,
                "timestamp": "2026-09-13T10:00:00",
                "chain": "sol",
                "address": "TOKEN",
                "symbol": "TST",
                "name": "Test",
            }
        ]
        snapshot_rows = [
            {"id": 1, "token_id": 7, "timestamp": "2026-09-13T10:00:00", "market_cap": 100.0},
            {"id": 2, "token_id": 7, "timestamp": "2026-09-13T10:05:00", "market_cap": 125.0},
        ]

        legacy_conn = type(
            "Conn",
            (),
            {"execute": lambda self, *_args: type("Result", (), {"fetchall": lambda self: snapshot_rows})()},
        )()

        legacy_labels, legacy_stats = label_builder.build_labels(legacy_conn, dataset)
        canonical_labels, canonical_stats = canonical_build_labels(dataset, snapshot_rows)

        self.assertEqual(legacy_labels, canonical_labels)
        self.assertEqual(legacy_stats, canonical_stats)


if __name__ == "__main__":
    unittest.main()
