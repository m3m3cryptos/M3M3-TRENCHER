"""Admission journal, ordered in the same transaction as intake dispositions."""
from __future__ import annotations

import json

from m3m3.decision.signal_contract_v1 import canonical_digest


FUSED_SOURCE = "FUSED_SNAPSHOTS"
HISTORY_SOURCE = "SOURCE_HISTORY"
INITIAL_DIGEST = canonical_digest({"schema_version": "m3m3-decision-intake-admission/v1"})

SCHEMA = """
CREATE TABLE IF NOT EXISTS decision_intake_admission_meta_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    profile_digest TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    journal_digest TEXT NOT NULL,
    coverage_json TEXT,
    inflight_json TEXT
);
CREATE TABLE IF NOT EXISTS decision_intake_admission_v1 (
    sequence INTEGER PRIMARY KEY,
    source_name TEXT NOT NULL,
    source_row_id TEXT NOT NULL,
    source_rowid INTEGER NOT NULL,
    token_address TEXT NOT NULL,
    event_at_utc TEXT NOT NULL,
    available_at_utc TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    UNIQUE(source_name,source_row_id),
    UNIQUE(source_name,source_rowid),
    FOREIGN KEY(source_name,source_row_id)
        REFERENCES decision_intake_processed_source_v1(source_name,source_row_id)
);
CREATE INDEX IF NOT EXISTS dib_admission_token_at ON decision_intake_admission_v1 (
    source_name,token_address,event_at_utc DESC,source_row_id DESC,available_at_utc
);
CREATE INDEX IF NOT EXISTS dib_admission_market_baseline ON decision_intake_admission_v1 (token_address,sequence)
    WHERE json_type(payload_json,'$.snapshot_baselines.market')='object';
CREATE INDEX IF NOT EXISTS dib_admission_liquidity_baseline ON decision_intake_admission_v1 (token_address,sequence)
    WHERE json_type(payload_json,'$.snapshot_baselines.liquidity')='object';
CREATE INDEX IF NOT EXISTS dib_admission_first_admitted
    ON decision_intake_admission_v1 (token_address,available_at_utc,sequence)
    WHERE source_name='FUSED_SNAPSHOTS' AND json_extract(payload_json,'$.verdict.state')='ADMITTED';
"""

SOURCE_READ_SCHEMA = """
CREATE TABLE IF NOT EXISTS decision_intake_source_read_v1 (
    source_name TEXT NOT NULL,
    source_row_id TEXT NOT NULL,
    source_rowid INTEGER NOT NULL,
    source_highwater INTEGER NOT NULL CHECK(source_highwater>=source_rowid),
    read_at_utc TEXT NOT NULL,
    observation_highwater INTEGER,
    PRIMARY KEY(source_name,source_row_id)
) WITHOUT ROWID;
"""


def admission_meta_v1(connection):
    if connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_intake_admission_meta_v1'",
    ).fetchone() is None:
        return None
    row = connection.execute(
        "SELECT profile_digest,sequence,journal_digest,coverage_json FROM decision_intake_admission_meta_v1",
    ).fetchone()
    if row is None:
        return None
    profile, sequence, digest, coverage = row
    return {
        "profile_digest": profile, "sequence": sequence, "journal_digest": digest,
        "coverage": json.loads(coverage) if coverage is not None else None,
    }


def latest_snapshot_admission_v1(connection, token, event_at, row_id, available_at, *, before_sequence,
                                 source_highwater=None):
    row = connection.execute(
        """SELECT payload_json FROM decision_intake_admission_v1
           WHERE source_name=? AND token_address=? AND (event_at_utc,source_row_id)<=(?,?)
                 AND available_at_utc<=? AND sequence<? AND (? IS NULL OR source_rowid<=?)
           ORDER BY event_at_utc DESC,source_row_id DESC LIMIT 1""",
        (FUSED_SOURCE, token, event_at, row_id, available_at, before_sequence, source_highwater, source_highwater),
    ).fetchone()
    return None if row is None else json.loads(row[0])


def snapshot_admission_parent_v1(connection, row_id, *, before_sequence=None, source_highwater=None):
    row = connection.execute(
        """SELECT payload_json FROM decision_intake_admission_v1
           WHERE source_name=? AND source_row_id=? AND (? IS NULL OR sequence<?)
                 AND (? IS NULL OR source_rowid<=?)""",
        (FUSED_SOURCE, row_id, before_sequence, before_sequence, source_highwater, source_highwater),
    ).fetchone()
    return None if row is None else json.loads(row[0])


def snapshot_replay_baseline_v1(connection, token, component, before_sequence):
    path = {
        "market": "$.snapshot_baselines.market",
        "liquidity": "$.snapshot_baselines.liquidity",
    }[component]
    row = connection.execute(
        f"""SELECT json_extract(payload_json,'{path}') FROM decision_intake_admission_v1
            WHERE token_address=? AND sequence<? AND json_type(payload_json,'{path}')='object'
            ORDER BY sequence DESC LIMIT 1""",
        (token, before_sequence),
    ).fetchone()
    return None if row is None else {"metrics": json.loads(row[0])}


def admission_journal_digest_v1(prior, sequence, payload):
    return canonical_digest({"previous": prior, "sequence": sequence, "admission": payload})


def record_admission_v1(connection, payload):
    profile, prior_sequence, prior_digest, inflight = connection.execute(
        "SELECT profile_digest,sequence,journal_digest,inflight_json FROM decision_intake_admission_meta_v1",
    ).fetchone()
    if payload["profile_digest"] != profile:
        raise ValueError("ADMISSION_PROFILE_STATE_MISMATCH")
    if inflight is None or any(
        (payload["verdict"].get(key) if key == "mint_supply_highwater" else payload.get(key)) != value
        for key, value in json.loads(inflight).items() if key != "observation_highwater"
    ):
        raise ValueError("ADMISSION_INFLIGHT_SOURCE_MISMATCH")
    sequence = prior_sequence + 1
    connection.execute(
        """INSERT INTO decision_intake_admission_v1
           VALUES(?,?,?,?,?,?,?,?)""",
        (sequence, payload["source_name"], payload["source_row_id"], payload["source_rowid"],
         payload["token_address"], payload["event_at_utc"], payload["available_at_utc"],
         json.dumps(payload, sort_keys=True, allow_nan=False)),
    )
    connection.execute(
        "UPDATE decision_intake_admission_meta_v1 SET sequence=?,journal_digest=?,inflight_json=NULL WHERE singleton=1",
        (sequence, admission_journal_digest_v1(prior_digest, sequence, payload)),
    )
