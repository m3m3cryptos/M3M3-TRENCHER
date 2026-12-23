"""Append-only SQLite store for V6.8.3 calibration dataset rows."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any

from m3m3.decision.calibration_dataset_contract_v1 import (
    CALIBRATION_DATASET_ROW_SCHEMA_V1,
    CalibrationDatasetBuildPolicyV1,
    CalibrationDatasetContradictionCodeV1,
    CalibrationDatasetContradictionV1,
    CalibrationDatasetRowV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc


CALIBRATION_DATASET_STORE_SCHEMA_V1 = "m3m3-calibration-dataset-store/v1"


SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS calibration_dataset_row_v1 (
    dataset_row_id TEXT PRIMARY KEY,
    ledger_entry_id TEXT NOT NULL,
    outcome_observation_id TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    token_address TEXT NOT NULL,
    evaluated_at_utc TEXT NOT NULL,
    horizon_seconds INTEGER NOT NULL,
    analytical_decision TEXT NOT NULL,
    risk_decision TEXT NOT NULL,
    outcome_status TEXT NOT NULL,
    coverage_ratio REAL NOT NULL,
    row_hash TEXT NOT NULL UNIQUE,
    row_json TEXT NOT NULL,
    schema_version TEXT NOT NULL CHECK(schema_version='{CALIBRATION_DATASET_ROW_SCHEMA_V1}'),
    UNIQUE(ledger_entry_id,horizon_seconds)
);
CREATE INDEX IF NOT EXISTS calibration_by_token
    ON calibration_dataset_row_v1(chain,network,token_address,evaluated_at_utc,horizon_seconds);
CREATE INDEX IF NOT EXISTS calibration_by_decision
    ON calibration_dataset_row_v1(analytical_decision,evaluated_at_utc,dataset_row_id);
CREATE INDEX IF NOT EXISTS calibration_by_risk
    ON calibration_dataset_row_v1(risk_decision,evaluated_at_utc,dataset_row_id);
CREATE INDEX IF NOT EXISTS calibration_by_horizon
    ON calibration_dataset_row_v1(horizon_seconds,evaluated_at_utc,dataset_row_id);
CREATE INDEX IF NOT EXISTS calibration_by_status
    ON calibration_dataset_row_v1(outcome_status,evaluated_at_utc,dataset_row_id);
CREATE INDEX IF NOT EXISTS calibration_by_time
    ON calibration_dataset_row_v1(evaluated_at_utc,chain,network,token_address,dataset_row_id);
CREATE TRIGGER IF NOT EXISTS calibration_row_no_update
    BEFORE UPDATE ON calibration_dataset_row_v1 BEGIN
    SELECT RAISE(ABORT, 'calibration dataset rows are append-only'); END;
CREATE TRIGGER IF NOT EXISTS calibration_row_no_delete
    BEFORE DELETE ON calibration_dataset_row_v1 BEGIN
    SELECT RAISE(ABORT, 'calibration dataset rows are append-only'); END;

CREATE TABLE IF NOT EXISTS calibration_dataset_meta_v1 (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    store_schema_version TEXT NOT NULL,
    row_schema_version TEXT NOT NULL,
    build_id TEXT NOT NULL,
    build_policy_digest TEXT NOT NULL,
    ledger_source_digest TEXT NOT NULL,
    policy_metadata_digest TEXT NOT NULL,
    outcome_source_digest TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS calibration_meta_no_update
    BEFORE UPDATE ON calibration_dataset_meta_v1 BEGIN
    SELECT RAISE(ABORT, 'calibration dataset metadata is immutable'); END;
CREATE TRIGGER IF NOT EXISTS calibration_meta_no_delete
    BEFORE DELETE ON calibration_dataset_meta_v1 BEGIN
    SELECT RAISE(ABORT, 'calibration dataset metadata is immutable'); END;
"""


def _row_json(row: CalibrationDatasetRowV1) -> str:
    return row.to_json()


class _CalibrationDatasetQueriesV1:
    _connection: sqlite3.Connection

    @staticmethod
    def _row(value: sqlite3.Row) -> CalibrationDatasetRowV1:
        row = CalibrationDatasetRowV1.from_dict(json.loads(value["row_json"]))
        if (
            row.dataset_row_id != value["dataset_row_id"]
            or row.row_hash != value["row_hash"]
            or row.ledger_entry_id != value["ledger_entry_id"]
            or row.outcome_observation_id != value["outcome_observation_id"]
            or row.evaluation_id != value["evaluation_id"]
            or row.chain != value["chain"]
            or row.network != value["network"]
            or row.token_address != value["token_address"]
            or row.evaluated_at_utc != value["evaluated_at_utc"]
            or row.horizon_seconds != int(value["horizon_seconds"])
            or row.analytical_decision != value["analytical_decision"]
            or row.risk_decision != value["risk_decision"]
            or row.outcome_status != value["outcome_status"]
        ):
            raise ValueError("calibration dataset row/payload mismatch")
        return row

    def get(self, dataset_row_id: str) -> CalibrationDatasetRowV1 | None:
        value = self._connection.execute(
            "SELECT * FROM calibration_dataset_row_v1 WHERE dataset_row_id=?",
            (dataset_row_id,),
        ).fetchone()
        return None if value is None else self._row(value)

    def _list(self, where: str = "", parameters: tuple[Any, ...] = ()) -> tuple[CalibrationDatasetRowV1, ...]:
        sql = "SELECT * FROM calibration_dataset_row_v1"
        if where:
            sql += " WHERE " + where
        sql += (
            " ORDER BY evaluated_at_utc,chain,network,token_address,"
            "ledger_entry_id,horizon_seconds"
        )
        return tuple(self._row(value) for value in self._connection.execute(sql, parameters))

    def rows(self) -> tuple[CalibrationDatasetRowV1, ...]:
        return self._list()

    def list_by_token(
        self, *, chain: str, network: str, token_address: str,
    ) -> tuple[CalibrationDatasetRowV1, ...]:
        return self._list(
            "chain=? AND network=? AND token_address=?",
            (chain.lower(), network.lower(), token_address),
        )

    def list_by_decision(self, decision: str) -> tuple[CalibrationDatasetRowV1, ...]:
        return self._list("analytical_decision=?", (decision,))

    def list_by_risk_decision(self, decision: str) -> tuple[CalibrationDatasetRowV1, ...]:
        return self._list("risk_decision=?", (decision,))

    def list_by_horizon(self, horizon_seconds: int) -> tuple[CalibrationDatasetRowV1, ...]:
        return self._list("horizon_seconds=?", (horizon_seconds,))

    def list_by_outcome_status(self, status: str) -> tuple[CalibrationDatasetRowV1, ...]:
        return self._list("outcome_status=?", (status,))

    def list_by_evaluation_time_range(
        self, *, start_utc: str, end_utc: str,
    ) -> tuple[CalibrationDatasetRowV1, ...]:
        start, end = canonical_utc(start_utc), canonical_utc(end_utc)
        if start > end:
            raise ValueError("evaluation time range is inverted")
        return self._list(
            "evaluated_at_utc>=? AND evaluated_at_utc<=?", (start, end),
        )

    def list_missing_outcomes(self) -> tuple[CalibrationDatasetRowV1, ...]:
        return self.list_by_outcome_status("MISSING_INPUT")

    def list_complete_outcomes(self) -> tuple[CalibrationDatasetRowV1, ...]:
        return self.list_by_outcome_status("COMPLETE")

    @property
    def row_count(self) -> int:
        return int(self._connection.execute(
            "SELECT COUNT(*) FROM calibration_dataset_row_v1"
        ).fetchone()[0])

    @property
    def dataset_digest(self) -> str:
        values = [
            {"dataset_row_id": row.dataset_row_id, "row_hash": row.row_hash}
            for row in self.rows()
        ]
        meta = self.metadata()
        return canonical_digest({
            "row_schema_version": CALIBRATION_DATASET_ROW_SCHEMA_V1,
            "build_policy_digest": meta["build_policy_digest"],
            "rows": values,
        })

    def metadata(self) -> dict[str, str]:
        row = self._connection.execute(
            "SELECT * FROM calibration_dataset_meta_v1 WHERE singleton=1"
        ).fetchone()
        if row is None:
            raise ValueError("calibration dataset metadata is missing")
        return {key: str(row[key]) for key in row.keys() if key != "singleton"}


class CalibrationDatasetStoreV1(_CalibrationDatasetQueriesV1):
    def __init__(
        self, path: str | Path, *, build_id: str,
        policy: CalibrationDatasetBuildPolicyV1,
        ledger_source_digest: str, policy_metadata_digest: str,
        outcome_source_digest: str,
    ):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA busy_timeout=30000")
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript(SCHEMA_SQL)
        expected = (
            CALIBRATION_DATASET_STORE_SCHEMA_V1, CALIBRATION_DATASET_ROW_SCHEMA_V1,
            build_id, policy.policy_digest, ledger_source_digest,
            policy_metadata_digest, outcome_source_digest,
        )
        self._connection.execute(
            """INSERT OR IGNORE INTO calibration_dataset_meta_v1(
                   singleton,store_schema_version,row_schema_version,build_id,
                   build_policy_digest,ledger_source_digest,policy_metadata_digest,
                   outcome_source_digest
               ) VALUES(1,?,?,?,?,?,?,?)""",
            expected,
        )
        actual = self._connection.execute(
            """SELECT store_schema_version,row_schema_version,build_id,
                      build_policy_digest,ledger_source_digest,policy_metadata_digest,
                      outcome_source_digest
               FROM calibration_dataset_meta_v1 WHERE singleton=1"""
        ).fetchone()
        if actual is None or tuple(actual) != expected:
            self.close()
            raise CalibrationDatasetContradictionV1(
                CalibrationDatasetContradictionCodeV1.ROW_ID_PAYLOAD_MISMATCH,
                "dataset-meta",
            )

    def append(
        self, row: CalibrationDatasetRowV1, *, _failpoint: str | None = None,
    ) -> CalibrationDatasetRowV1:
        if not isinstance(row, CalibrationDatasetRowV1):
            raise TypeError("validated CalibrationDatasetRowV1 required")
        payload = _row_json(row)
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            existing = self._connection.execute(
                "SELECT * FROM calibration_dataset_row_v1 WHERE dataset_row_id=?",
                (row.dataset_row_id,),
            ).fetchone()
            if existing is not None:
                if existing["row_json"] != payload or existing["row_hash"] != row.row_hash:
                    raise CalibrationDatasetContradictionV1(
                        CalibrationDatasetContradictionCodeV1.ROW_ID_PAYLOAD_MISMATCH,
                        row.dataset_row_id,
                    )
                self._connection.execute("COMMIT")
                return self._row(existing)
            logical = self._connection.execute(
                """SELECT dataset_row_id FROM calibration_dataset_row_v1
                   WHERE ledger_entry_id=? AND horizon_seconds=?""",
                (row.ledger_entry_id, row.horizon_seconds),
            ).fetchone()
            if logical is not None:
                raise CalibrationDatasetContradictionV1(
                    CalibrationDatasetContradictionCodeV1.ROW_ID_PAYLOAD_MISMATCH,
                    f"{row.ledger_entry_id}:{row.horizon_seconds}",
                )
            if _failpoint == "BEFORE_INSERT":
                raise RuntimeError("BEFORE_INSERT")
            self._connection.execute(
                """INSERT INTO calibration_dataset_row_v1(
                       dataset_row_id,ledger_entry_id,outcome_observation_id,
                       evaluation_id,chain,network,token_address,evaluated_at_utc,
                       horizon_seconds,analytical_decision,risk_decision,
                       outcome_status,coverage_ratio,row_hash,row_json,schema_version
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    row.dataset_row_id, row.ledger_entry_id,
                    row.outcome_observation_id, row.evaluation_id, row.chain,
                    row.network, row.token_address, row.evaluated_at_utc,
                    row.horizon_seconds, row.analytical_decision, row.risk_decision,
                    row.outcome_status, row.coverage_ratio, row.row_hash, payload,
                    row.schema_version,
                ),
            )
            if _failpoint == "AFTER_INSERT_BEFORE_COMMIT":
                raise RuntimeError("AFTER_INSERT_BEFORE_COMMIT")
            self._connection.execute("COMMIT")
            return row
        except BaseException:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "CalibrationDatasetStoreV1":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


class CalibrationDatasetReaderV1(_CalibrationDatasetQueriesV1):
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._connection = sqlite3.connect(
            self.path.resolve().as_uri() + "?mode=ro", uri=True,
        )
        self._connection.row_factory = sqlite3.Row

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "CalibrationDatasetReaderV1":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


__all__ = [
    "CALIBRATION_DATASET_STORE_SCHEMA_V1", "CalibrationDatasetReaderV1",
    "CalibrationDatasetStoreV1",
]
