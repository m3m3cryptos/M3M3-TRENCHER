from contextlib import closing
import json
import sqlite3

import pytest

from m3m3.campaign.campaign_evidence_proof_v1 import (
    STRICT_MARKET_RECORD_ROWS, sealed_evidence_heads_v1, verify_prefix_v1,
)
from m3m3.storage.evidence_provenance_v1 import PAGE_ROWS


def test_prefix_resumes_a_partial_page_and_preserves_first_failure(tmp_path):
    path = tmp_path / "source.sqlite3"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE signal_source_history_v1(record_id TEXT PRIMARY KEY, eligible INTEGER)")
        db.executemany(
            "INSERT INTO signal_source_history_v1 VALUES(?,?)",
            [(f"row-{number}", number != 3) for number in range(PAGE_ROWS + 6)],
        )
        db.row_factory = sqlite3.Row
        pending = verify_prefix_v1(db, "history", lambda row: bool(row["eligible"]))
    assert (pending["status"], pending["rows"], pending["cursor"]["position"]) == ("PENDING", 4, 3)
    with pytest.raises(ValueError, match="EVIDENCE_PREFIX_UNCERTIFIED"):
        sealed_evidence_heads_v1({"status": "PENDING"})

    cursor = json.loads(json.dumps(pending["cursor"]))
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("UPDATE signal_source_history_v1 SET eligible=1 WHERE record_id='row-3'")
        next_page = verify_prefix_v1(db, "history", lambda row: bool(row["eligible"]), cursor)
        assert next_page["status"] == "PENDING" and next_page["rows"] == PAGE_ROWS
        final = verify_prefix_v1(db, "history", lambda row: bool(row["eligible"]), next_page["cursor"])
        full = verify_prefix_v1(db, "history", lambda row: bool(row["eligible"]), budget=None)
        assert final["status"] == "MATCH" and final["cursor"] == full["cursor"]
        db.execute("DELETE FROM signal_source_history_v1 WHERE rowid>?", (PAGE_ROWS,))
        failed = verify_prefix_v1(db, "history", lambda row: True, final["cursor"])
        assert failed["status"] == "MISMATCH" and failed["cursor"]["failure"]["code"] == "EVIDENCE_HEAD_ROLLBACK"


def test_prefix_keeps_the_failing_head_identity_after_a_retry(tmp_path):
    with closing(sqlite3.connect(tmp_path / "source.sqlite3")) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE signal_source_history_v1(record_id TEXT PRIMARY KEY, payload TEXT)")
        db.execute("INSERT INTO signal_source_history_v1 VALUES('row-1','original')")
        proof = verify_prefix_v1(db, "history", lambda row: True)
        db.execute("UPDATE signal_source_history_v1 SET payload='changed'")
        failed = verify_prefix_v1(db, "history", lambda row: True, proof["cursor"])
        db.execute("UPDATE signal_source_history_v1 SET payload='original'")
        retry = verify_prefix_v1(db, "history", lambda row: True, failed["cursor"])
    assert retry["status"] == "MISMATCH"
    assert retry["cursor"]["failure"] == {"id": "row-1", "code": "EVIDENCE_HEAD_MISMATCH"}


def test_market_prefix_counts_concurrent_publications_beyond_the_pinned_intake_cut(tmp_path):
    with closing(sqlite3.connect(tmp_path / "market.sqlite3")) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE fused_v1_snapshots(snapshot_id TEXT PRIMARY KEY, eligible INTEGER)")
        db.executemany("INSERT INTO fused_v1_snapshots VALUES(?,?)", (
            (str(i), i <= 1500) for i in range(1, 1521)
        ))
        admitted = lambda row: bool(row["eligible"])
        proof = verify_prefix_v1(db, "market", lambda row: True, through=1500, admitted=admitted,
                                 budget=STRICT_MARKET_RECORD_ROWS)
        assert (proof["status"], proof["rows"], proof["cut"], proof["published_head"]) == (
            "MATCH", 1500, 1500, 1520,
        )
        pending = verify_prefix_v1(db, "market", lambda row: True, proof["cursor"], admitted=admitted)
        assert (pending["status"], pending["remaining"]) == ("PENDING", 20)
        rolled_back = verify_prefix_v1(db, "market", lambda row: True, proof["cursor"], through=1499)
        assert rolled_back["status"] == "MISMATCH"


def test_market_prefix_rejects_an_internal_gap_in_the_pinned_intake_cut(tmp_path):
    with closing(sqlite3.connect(tmp_path / "market.sqlite3")) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE fused_v1_snapshots(snapshot_id TEXT PRIMARY KEY)")
        db.executemany("INSERT INTO fused_v1_snapshots(rowid,snapshot_id) VALUES(?,?)", (
            (1, "first"), (3, "after-gap"), (4, "concurrent-publication"),
        ))
        proof = verify_prefix_v1(db, "market", lambda row: True, through=3)

    assert (proof["status"], proof["cut"], proof["published_head"]) == ("MISMATCH", 3, 4)
    assert proof["cursor"]["position"] == 1
    assert proof["cursor"]["failure"] == {"id": "after-gap", "code": "EVIDENCE_PREFIX_GAP"}
