"""Content anchors for optional close-time reuse of validated rolling work."""
from __future__ import annotations

import hashlib
from itertools import islice
import json
from pathlib import Path

from m3m3.decision.signal_contract_v1 import canonical_digest


def seal_proof(anchor, value):
    body = {"anchor": anchor, "value": value}
    return {**body, "digest": canonical_digest(body)}


def open_proof(proof, anchor):
    if not isinstance(proof, dict) or proof.get("anchor") != anchor or not isinstance(proof.get("value"), dict):
        return None
    if proof != seal_proof(anchor, proof["value"]):
        return None
    return proof["value"]


def _rows_digest(db, sql, args, check_budget):
    digest = hashlib.sha256()
    count = 0
    for row in db.execute(sql, args):
        if count % 128 == 0:
            check_budget()
        encoded = json.dumps(tuple(row), separators=(",", ":"), allow_nan=False).encode("ascii")
        digest.update(encoded)
        digest.update(b"\n")
        count += 1
    return [count, digest.hexdigest()]


def _tables_digest(db, tables, check_budget):
    result = {}
    db.set_progress_handler(lambda: _sqlite_budget(check_budget), 8192)
    for name in tables:
        schema = db.execute(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?", (name,),
        ).fetchone()
        result[name] = None if schema is None else [
            schema[0], _rows_digest(db, f"SELECT rowid,* FROM {name} ORDER BY rowid", (), check_budget),
        ]
    return result


def _highwater(db, table):
    return db.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {table}").fetchone()[0]


def _market_rows(market, cuts, check_budget, pinned_gecko):
    raw = _rows_digest(market, """
        SELECT r.rowid,r.* FROM shadow_v1_raw_evidence r
        JOIN (SELECT DISTINCT raw_hash FROM shadow_v1_observations WHERE rowid<=?) o USING(raw_hash)
        ORDER BY r.rowid
    """, (cuts["observations"],), check_budget)
    values = _rows_digest(market, """
        SELECT f.rowid,f.* FROM shadow_v1_feature_values f
        JOIN shadow_v1_observations o USING(observation_id) WHERE o.rowid<=? ORDER BY f.rowid
    """, (cuts["observations"],), check_budget)
    gecko = "gecko_shadow_v1_observations"
    if pinned_gecko and market.execute(
        "SELECT 1 FROM sqlite_schema WHERE name=? AND type='table'", (gecko,),
    ).fetchone():
        gecko_rows = _rows_digest(market, f"""
            SELECT g.rowid,g.* FROM {gecko} g
            JOIN shadow_v1_observations o USING(observation_id) WHERE o.rowid<=? ORDER BY g.rowid
        """, (cuts["observations"],), check_budget)
    else:
        # Legacy price anchors can look up an unbounded Gecko observation ID.
        gecko_rows = _tables_digest(market, (gecko,), check_budget)
    return {
        "raw": raw, "values": values,
        "observations": _rows_digest(market, """
            SELECT rowid,* FROM shadow_v1_observations WHERE rowid<=? ORDER BY rowid
        """, (cuts["observations"],), check_budget),
        "fused": _rows_digest(market, """
            SELECT rowid,* FROM fused_v1_snapshots WHERE rowid<=? ORDER BY rowid
        """, (cuts["fused"],), check_budget),
        "gecko": gecko_rows,
    }


def _feature_bindings(feature, acquired, cut, check_budget):
    schema = feature.execute("""
        SELECT name,sql FROM sqlite_schema WHERE name IN (
            'feature_evidence_history_binding_v1','feature_evidence_snapshot_v1',
            'feature_evidence_acquisition_plan_v1','fehb_record_position'
        ) ORDER BY name
    """).fetchall()
    batches = []
    if any(row[0] == "feature_evidence_history_binding_v1" for row in schema):
        ids = acquired.execute("""
            SELECT record_id FROM signal_source_history_v1 WHERE rowid<=? ORDER BY rowid
        """, (cut,))
        record_ids = (row[0] for row in ids)
        while batch := tuple(islice(record_ids, 256)):
            check_budget()
            keys = ",".join("?" for _ in batch)
            batches.append(_rows_digest(feature, f"""
                SELECT b.rowid,b.*,s.rowid,s.*,p.* FROM feature_evidence_history_binding_v1 b
                LEFT JOIN feature_evidence_snapshot_v1 s ON s.rowid=b.snapshot_position AND s.snapshot_id=b.snapshot_id
                LEFT JOIN feature_evidence_acquisition_plan_v1 p ON p.acquisition_id=s.acquisition_id
                WHERE b.record_id IN ({keys}) ORDER BY b.record_id,b.snapshot_position,b.rowid
            """, batch, check_budget))
    return {"schema": [list(row) for row in schema], "batches_digest": canonical_digest({"batches": batches})}


def _sqlite_budget(check_budget):
    check_budget()
    return 0


def admission_content_v1(bridge, history, market, acquired, feature, supply, *,
                         sequence, history_cut, check_budget, source_cuts=None, pinned_gecko=False):
    """Fingerprint all selection dependencies of admissions 1..sequence.

    Raw/feature market values and bridge children are selected by parent
    identity so a newly inserted child can invalidate an old admission.
    """
    top = {
        "observations": _highwater(market, "shadow_v1_observations"),
        "fused": _highwater(market, "fused_v1_snapshots"),
        "acquired": _highwater(acquired, "signal_source_history_v1"),
        **({"supply": _highwater(supply, "mint_supply")} if supply is not None else {}),
    }
    cuts = top if source_cuts is None else source_cuts
    if set(cuts) != set(top) or any(type(cut) is not int or not 0 <= cut <= top[name] for name, cut in cuts.items()):
        raise ValueError("ADMISSION_SOURCE_PREFIX_REGRESSED")
    for db in (bridge, history, market, acquired, feature, supply):
        if db is not None:
            db.set_progress_handler(lambda: _sqlite_budget(check_budget), 8192)
    sources = {
        "market": _market_rows(market, cuts, check_budget, pinned_gecko),
        "acquired": _rows_digest(acquired, """
            SELECT rowid,* FROM signal_source_history_v1 WHERE rowid<=? ORDER BY rowid
        """, (cuts["acquired"],), check_budget),
    }
    if feature is not None:
        sources["feature"] = _feature_bindings(feature, acquired, cuts["acquired"], check_budget)
    if supply is not None:
        sources["supply"] = _rows_digest(supply, """
            SELECT rowid,* FROM mint_supply WHERE rowid<=? ORDER BY rowid
        """, (cuts["supply"],), check_budget)
    if history_cut > _highwater(history, "signal_source_history_v1"):
        raise ValueError("ADMISSION_HISTORY_PREFIX_REGRESSED")
    sources["history"] = _rows_digest(history, """
        SELECT rowid,* FROM signal_source_history_v1 WHERE rowid<=? ORDER BY rowid
    """, (history_cut,), check_budget)
    sources["bridge"] = {}
    for table in (
        "decision_intake_processed_source_v1", "decision_intake_source_read_v1",
        "decision_intake_source_trigger_v1",
    ):
        if table == "decision_intake_source_read_v1" and bridge.execute(
            "SELECT 1 FROM sqlite_schema WHERE name=? AND type='table'", (table,),
        ).fetchone() is None:
            sources["bridge"][table] = None
            continue
        sources["bridge"][table] = _rows_digest(bridge, f"""
            SELECT a.sequence,child.* FROM decision_intake_admission_v1 a
            JOIN {table} child USING(source_name,source_row_id)
            WHERE a.sequence<=? ORDER BY a.sequence
            {",child.trigger_id" if table == "decision_intake_source_trigger_v1" else ""}
        """, (sequence,), check_budget)
    for table in ("decision_intake_trigger_v1", "decision_intake_risk_context_v1"):
        sources["bridge"][table] = _rows_digest(bridge, f"""
            SELECT a.sequence,links.trigger_id,child.* FROM decision_intake_admission_v1 a
            JOIN decision_intake_source_trigger_v1 links USING(source_name,source_row_id)
            JOIN {table} child USING(trigger_id)
            WHERE a.sequence<=? ORDER BY a.sequence,links.trigger_id
        """, (sequence,), check_budget)
    journal = _rows_digest(bridge, """
        SELECT * FROM decision_intake_admission_v1 WHERE sequence<=? ORDER BY sequence
    """, (sequence,), check_budget)
    if journal[0] != sequence:
        raise ValueError("ADMISSION_JOURNAL_PREFIX_DISCONTINUOUS")
    sources["bridge"]["journal"] = journal
    return {"store_heads": sources, "sequence": sequence, "history_cut": history_cut, "source_cuts": cuts}


def replay_seed_v1(root: Path, check_budget):
    """Bind all derived workspace files used by incremental replay and seed copies."""
    if not root.is_dir() or root.is_symlink():
        raise ValueError("REPLAY_SEED_MISSING")
    required = {"ledger/shadow-decisions.sqlite3", "state/runtime.sqlite3", "signal-replay-prefix.json"}
    values = {}
    for path in sorted(root.rglob("*")):
        check_budget()
        if path.is_symlink() or path.name.endswith(("-wal", "-shm", "-journal")):
            raise ValueError("REPLAY_SEED_NOT_QUIESCENT")
        if path.is_dir():
            continue
        if not path.is_file():
            raise ValueError("REPLAY_SEED_FILE_INVALID")
        before = path.stat()
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                check_budget()
                digest.update(block)
        after = path.stat()
        if (before.st_size, before.st_mtime_ns, before.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ino):
            raise ValueError("REPLAY_SEED_CHANGED")
        values[path.relative_to(root).as_posix()] = digest.hexdigest()
    if not required <= values.keys():
        raise ValueError("REPLAY_SEED_MISSING")
    return canonical_digest(values)
