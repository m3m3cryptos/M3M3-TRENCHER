"""Measure the bounded record proof with a synthetic warm prefix."""
from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from statistics import median
import tempfile
from time import perf_counter_ns

from m3m3.campaign.campaign_evidence_proof_v1 import GENESIS, _history, sealed_evidence_heads_v1, verify_prefix_v1
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


def measure(path, chain, old_rows, repetitions):
    with SignalSourceHistoryStoreV1(path) as store:
        def append(start, size):
            for position in range(start, start + size):
                store.append(
                    component="activity", chain=chain, network="mainnet", token_address="fixture",
                    observed_at_utc="2026-01-01T00:00:00Z", persisted_at_utc="2026-01-01T00:00:01Z",
                    source_name="fixture", source_version="v1", source_identity=f"source-{position}",
                    payload={"data": {"buy_count_24h": position}},
                )

        # Populate the old B-tree range once, outside the timed phases. The
        # warm cursor represents a verified prefix and anchors one real row.
        db = store._connection
        with db:
            db.execute("""
                WITH RECURSIVE old(position) AS (
                    SELECT 1 UNION ALL SELECT position+1 FROM old WHERE position<?)
                INSERT INTO signal_source_history_v1
                SELECT printf('%064x',position),'activity',?,'mainnet','fixture',NULL,'2026-01-01',
                       'fixture','v1',printf('old-%d',position),'','{}','fixture'
                FROM old
            """, (old_rows - 1, chain))
        append(old_rows, 1)
        anchor = db.execute(
            "SELECT rowid AS position,* FROM signal_source_history_v1 WHERE rowid=?", (old_rows,),
        ).fetchone()
        cursor = {"position": old_rows, "seen": old_rows, "digest": GENESIS,
                  "row_digest": canonical_digest(dict(anchor)), "id": anchor["record_id"], "failure": None}
        append(old_rows + 1, 8)
        times = {}

        def timed(label, function, status, rows):
            elapsed = []
            for _ in range(repetitions):
                started = perf_counter_ns()
                proof = function()
                elapsed.append((perf_counter_ns() - started) / 1e6)
                assert (proof["status"], proof["rows"]) == (status, rows), proof
            times[label] = {"median_ms": round(median(elapsed), 3), "rows": rows}
            return proof

        def scan(state, db=db):
            return verify_prefix_v1(db, "history", _history, state)

        steady = timed("steady", lambda: scan(cursor), "MATCH", 8)
        append(old_rows + 9, 40)
        partial = timed("drain", lambda: scan(steady["cursor"]), "PENDING", 32)
        state_path = path.with_suffix(".json")
        state_path.write_text(json.dumps(partial["cursor"]), encoding="utf-8")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as reopened:
            reopened.row_factory = sqlite3.Row
            resumed = json.loads(state_path.read_text(encoding="utf-8"))
            drained = timed("restart_partial", lambda: scan(resumed, reopened), "MATCH", 8)
            timed("restart_warm", lambda: scan(drained["cursor"], reopened), "MATCH", 0)
            wrong = {**drained["cursor"], "row_digest": "0" * 64}
            failed = timed("restart_wrong_head", lambda: scan(wrong, reopened), "MISMATCH", 0)
            assert failed["cursor"]["failure"]["code"] == "EVIDENCE_HEAD_MISMATCH"
        append(old_rows + 49, 5)

        def close_proof():
            proof = scan(drained["cursor"])
            sealed_evidence_heads_v1({"status": proof["status"], "streams": {"history": proof}, "graph_heads": {}})
            return proof

        timed("close", close_proof, "MATCH", 5)
        return {"chain": chain, "old_rows": old_rows, **times}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, nargs="+", default=[10_000, 100_000, 1_000_000])
    parser.add_argument("--repetitions", type=int, default=9)
    args = parser.parse_args()
    if min(args.rows) < 2 or args.repetitions < 1:
        parser.error("At least two old rows and one repetition are required")
    for rows in args.rows:
        for chain in ("solana", "robinhood"):
            with tempfile.TemporaryDirectory(prefix="evidence-prefix-") as directory:
                print(json.dumps(measure(Path(directory) / "history.sqlite3", chain, rows, args.repetitions)), flush=True)


if __name__ == "__main__":
    main()
