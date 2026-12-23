"""Controlled full-snapshot versus checkpoint/delta storage benchmark."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import time

if __package__ in (None, ""):
    repository_root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(repository_root))
    sys.path.insert(0, str(repository_root / "src"))

from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.storage.wallet_rpc_snapshot_delta_v1 import (
    WalletRpcSnapshotDeltaStoreV1,
)


def _utc(start, offset):
    return (start + timedelta(seconds=offset)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _payload(stable_rows, sequence):
    rows = stable_rows + [{
        "entity_id": "mutable-counter",
        "sequence": sequence,
        "status": "ACTIVE" if sequence % 2 else "IDLE",
    }]
    return {
        "wallet_rpc_synthetic_entity_v1": sorted(
            rows, key=lambda item: canonical_json(item)),
    }


def run_benchmark(*, opportunities, logical_megabytes, database_path):
    chunk_bytes = 4096
    stable_count = max(1, int(logical_megabytes * 1024 * 1024) // chunk_bytes)
    stable_rows = [{
        "entity_id": f"stable-{index:06d}",
        "payload": "x" * (chunk_bytes - 96),
    } for index in range(stable_count)]
    database = sqlite3.connect(database_path)
    database.row_factory = sqlite3.Row
    database.execute("PRAGMA foreign_keys=ON")
    database.execute("""
        CREATE TABLE shadow_evidence_work_snapshot_v1(
            snapshot_digest TEXT PRIMARY KEY,
            payload_json TEXT NOT NULL,
            captured_at_utc TEXT NOT NULL
        )
    """)
    database.commit()
    store = WalletRpcSnapshotDeltaStoreV1(database)
    primary_keys = {
        "wallet_rpc_synthetic_entity_v1": ("entity_id",),
    }
    started_at = datetime(2026, 10, 13, tzinfo=timezone.utc)
    legacy_physical_bytes = 0
    last_payload = None
    capture_started = time.perf_counter()
    for sequence in range(opportunities):
        last_payload = _payload(stable_rows, sequence)
        legacy_physical_bytes += len(canonical_json(last_payload))
        store.capture(
            last_payload, primary_keys=primary_keys,
            captured_at_utc=_utc(started_at, sequence))
    capture_seconds = time.perf_counter() - capture_started
    stats = store.stats()
    database.close()

    reopened = sqlite3.connect(database_path)
    reopened.row_factory = sqlite3.Row
    reopened.execute("PRAGMA foreign_keys=ON")
    verifier = WalletRpcSnapshotDeltaStoreV1(reopened)
    reconstruction_started = time.perf_counter()
    reconstructed = verifier.load_latest_snapshot()
    reconstruction_wall_ms = (
        time.perf_counter() - reconstruction_started) * 1000
    if reconstructed != last_payload:
        raise RuntimeError("benchmark reconstruction mismatch")
    verified = verifier.stats()
    reopened.close()
    latest_bytes = len(canonical_json(last_payload))
    delta_physical = verified["snapshot_physical_bytes"]
    return {
        "schema_version": "m3m3-wallet-rpc-snapshot-benchmark/v1",
        "opportunities": opportunities,
        "logical_payload_bytes_latest": latest_bytes,
        "legacy": {
            "logical_bytes": legacy_physical_bytes,
            "physical_payload_bytes": legacy_physical_bytes,
            "amplification_ratio": round(
                legacy_physical_bytes / max(1, latest_bytes), 3),
        },
        "checkpoint_delta": {
            **verified,
            "database_file_bytes": Path(database_path).stat().st_size,
            "capture_seconds": round(capture_seconds, 3),
            "reconstruction_wall_ms": round(reconstruction_wall_ms, 3),
            "reduction_percent": round(
                (1 - delta_physical / max(1, legacy_physical_bytes)) * 100,
                3),
            "state_digest": hashlib.sha256(
                canonical_json(reconstructed)).hexdigest(),
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--opportunities", type=int, default=400)
    parser.add_argument("--logical-megabytes", type=float, default=4.0)
    parser.add_argument("--database-path", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.opportunities < 2:
        parser.error("--opportunities must be >= 2")
    if args.logical_megabytes <= 0:
        parser.error("--logical-megabytes must be positive")
    if args.database_path is None:
        with tempfile.TemporaryDirectory(prefix="m3m3-snapshot-benchmark-") as root:
            report = run_benchmark(
                opportunities=args.opportunities,
                logical_megabytes=args.logical_megabytes,
                database_path=Path(root) / "snapshot.sqlite3")
    else:
        path = args.database_path.resolve()
        if path.exists():
            parser.error("--database-path must not already exist")
        path.parent.mkdir(parents=True, exist_ok=True)
        report = run_benchmark(
            opportunities=args.opportunities,
            logical_megabytes=args.logical_megabytes,
            database_path=path)
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
