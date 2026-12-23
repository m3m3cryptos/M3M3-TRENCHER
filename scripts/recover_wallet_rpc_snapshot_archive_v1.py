"""Read a legacy snapshot archive and rebuild its chain into a new local DB."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time

if __package__ in (None, ""):
    repository_root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(repository_root))
    sys.path.insert(0, str(repository_root / "src"))

from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.storage.wallet_rpc_snapshot_delta_v1 import (
    WORK_SNAPSHOT_PRIMARY_KEYS, WalletRpcSnapshotDeltaStoreV1,
)


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def recover(source, target):
    source = Path(source).resolve()
    target = Path(target).resolve()
    if not source.is_file():
        raise ValueError("source archive does not exist")
    if target.exists():
        raise ValueError("target database already exists")
    target.parent.mkdir(parents=True, exist_ok=True)
    source_connection = sqlite3.connect(
        f"file:{source.as_posix()}?mode=ro", uri=True)
    source_connection.row_factory = sqlite3.Row
    source_stats = source_connection.execute("""
        SELECT COUNT(*) AS amount,
               COALESCE(SUM(LENGTH(CAST(payload_json AS BLOB))),0) AS bytes
          FROM shadow_evidence_work_snapshot_v1
    """).fetchone()
    if not int(source_stats["amount"]):
        source_connection.close()
        raise ValueError("source archive has no legacy work snapshots")

    target_connection = sqlite3.connect(target)
    target_connection.row_factory = sqlite3.Row
    target_connection.execute("PRAGMA foreign_keys=ON")
    target_connection.execute("""
        CREATE TABLE shadow_evidence_work_snapshot_v1(
            snapshot_digest TEXT PRIMARY KEY,
            payload_json TEXT NOT NULL,
            captured_at_utc TEXT NOT NULL
        )
    """)
    target_connection.commit()
    snapshot_store = WalletRpcSnapshotDeltaStoreV1(target_connection)
    latest = None
    started = time.perf_counter()
    try:
        for row in source_connection.execute("""
            SELECT snapshot_digest,payload_json,captured_at_utc
              FROM shadow_evidence_work_snapshot_v1
          ORDER BY captured_at_utc,rowid
        """):
            payload = json.loads(row["payload_json"])
            if _digest(payload) != row["snapshot_digest"]:
                raise ValueError("source legacy snapshot digest mismatch")
            try:
                keys = {
                    table: WORK_SNAPSHOT_PRIMARY_KEYS[table]
                    for table in payload
                }
            except KeyError as error:
                raise ValueError(
                    f"unsupported legacy snapshot table: {error.args[0]}") \
                    from None
            snapshot_store.capture(
                payload, primary_keys=keys,
                captured_at_utc=row["captured_at_utc"])
            latest = payload
        conversion_seconds = time.perf_counter() - started
        target_stats = snapshot_store.stats()
    finally:
        source_connection.close()
        target_connection.close()

    verify_connection = sqlite3.connect(target)
    verify_connection.row_factory = sqlite3.Row
    verifier = WalletRpcSnapshotDeltaStoreV1(verify_connection)
    verification_started = time.perf_counter()
    reconstructed = verifier.load_latest_snapshot()
    verification_wall_ms = (
        time.perf_counter() - verification_started) * 1000
    verified_stats = verifier.stats()
    verify_connection.close()
    if reconstructed != latest:
        raise ValueError("converted snapshot reconstruction mismatch")
    source_bytes = int(source_stats["bytes"])
    target_bytes = verified_stats["snapshot_physical_bytes"]
    return {
        "schema_version": "m3m3-wallet-rpc-snapshot-recovery/v1",
        "source": str(source),
        "target": str(target),
        "source_legacy_snapshots": int(source_stats["amount"]),
        "source_payload_bytes": source_bytes,
        "target_payload_bytes": target_bytes,
        "target_database_bytes": target.stat().st_size,
        "reduction_percent": round(
            (1 - target_bytes / max(1, source_bytes)) * 100, 3),
        "logical_state_digest": _digest(reconstructed),
        "conversion_seconds": round(conversion_seconds, 3),
        "verification_wall_ms": round(verification_wall_ms, 3),
        "snapshot_metrics": verified_stats,
        "exact_reconstruction": True,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--target", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    try:
        report = recover(args.source, args.target)
    except ValueError as error:
        parser.error(str(error))
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
