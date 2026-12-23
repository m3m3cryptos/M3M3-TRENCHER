"""Append-only storage and read-only source loading for fusion V1.

Fused tables intentionally use their own ``fused_v1_*`` namespace.  They may
live beside ``shadow_v1_*`` in the campaign database, but no source evidence
table is updated, deleted, or reinterpreted by this module.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime
import json
from numbers import Real
from pathlib import Path
import sqlite3
from typing import Any, Callable

from m3m3.data_contract.observation import Availability, ObservationValue
from m3m3.data_contract.quality import (
    DataQualityEvaluation,
    FreshnessEvaluation,
    FreshnessState,
    QualityState,
)
from m3m3.fusion.v1 import (
    GECKO_POOL_SOURCE_IDENTIFIER,
    CanonicalFusedSnapshotV1,
    FusedFeatureValue,
    FusedIdentity,
    FusedProvenance,
    FusedSnapshotCandidate,
    FusedTime,
    SourceObservation,
)
from m3m3.ingestion.gecko.client import SUPPORTED_VIEWS
from m3m3.ingestion.gecko.normalizer import pool_observation_id

from .sqlite import connect


FUSED_STORAGE_SCHEMA_VERSION = "m3m3-fused-storage/v1"

FUSED_AVAILABLE_SQL = """CASE WHEN json_valid(snapshot_json)
    THEN COALESCE(json_extract(snapshot_json,'$.time.available_at_utc'),fused_at_utc) ELSE fused_at_utc END"""
FUSED_PRICE_TIME_SQL = """CASE
    WHEN NOT json_valid(snapshot_json) THEN fused_at_utc
    WHEN json_extract(snapshot_json,'$.features.price_usd.source_digest') IS NOT NULL THEN
        CASE WHEN json_extract(snapshot_json,'$.features.price_usd.availability')='VALUE'
             THEN json_extract(snapshot_json,'$.features.price_usd.source_observed_at') END
    WHEN json_extract(snapshot_json,'$.time.available_at_utc') IS NULL THEN
        COALESCE(json_extract(snapshot_json,'$.features.price_usd.source_observed_at'),fused_at_utc) END"""

FUSED_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS fused_v1_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    chain TEXT NOT NULL,
    address TEXT NOT NULL,
    fused_at_utc TEXT NOT NULL,
    fusion_version TEXT NOT NULL,
    fusion_policy_version TEXT NOT NULL,
    fusion_policy_hash TEXT NOT NULL,
    max_source_age_seconds REAL NOT NULL,
    feature_contract_hash TEXT NOT NULL,
    quality_state TEXT NOT NULL,
    feature_coverage_ratio REAL NOT NULL,
    core_feature_coverage_ratio REAL NOT NULL,
    optional_feature_coverage_ratio REAL NOT NULL,
    quality_json TEXT NOT NULL,
    contributing_observation_ids_json TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    schema_version TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fused_v1_feature_values (
    snapshot_id TEXT NOT NULL REFERENCES fused_v1_snapshots(snapshot_id),
    canonical_name TEXT NOT NULL,
    value_json TEXT,
    availability TEXT NOT NULL,
    unit TEXT,
    source_identifier TEXT,
    source_observation_id TEXT,
    source_path TEXT,
    source_observed_at TEXT,
    age_seconds REAL,
    quality_status TEXT,
    derivation_version TEXT,
    PRIMARY KEY (snapshot_id, canonical_name)
);

CREATE TABLE IF NOT EXISTS fused_v1_contributors (
    snapshot_id TEXT NOT NULL REFERENCES fused_v1_snapshots(snapshot_id),
    source_observation_id TEXT NOT NULL,
    PRIMARY KEY (snapshot_id, source_observation_id)
);

CREATE INDEX IF NOT EXISTS idx_fused_v1_snapshots_identity_time
    ON fused_v1_snapshots(chain, address, fused_at_utc);
CREATE INDEX IF NOT EXISTS idx_fused_v1_snapshots_outcome_window
    ON fused_v1_snapshots(chain, address, julianday(fused_at_utc), snapshot_id);
CREATE INDEX IF NOT EXISTS idx_fused_v1_snapshots_policy
    ON fused_v1_snapshots(fusion_policy_version, max_source_age_seconds);
CREATE INDEX IF NOT EXISTS idx_fused_v1_snapshots_quality
    ON fused_v1_snapshots(quality_state);
CREATE INDEX IF NOT EXISTS idx_fused_v1_feature_source
    ON fused_v1_feature_values(canonical_name, source_identifier);
"""


def ensure_fused_v1_schema(connection: sqlite3.Connection) -> None:
    """Create only additive fusion tables; shadow source tables are untouched."""
    connection.executescript(FUSED_SCHEMA_SQL)
    connection.execute(f"""CREATE INDEX IF NOT EXISTS idx_fused_v1_price_window ON fused_v1_snapshots(
        chain,address,julianday({FUSED_PRICE_TIME_SQL}),snapshot_id)""")


def open_fused_v1(db_path: str | Path, *, timeout: float = 30.0) -> sqlite3.Connection:
    """Open an explicit campaign target and initialize only the fused namespace."""
    connection = connect(db_path, timeout=timeout)
    try:
        ensure_fused_v1_schema(connection)
    except BaseException:
        connection.close()
        raise
    return connection


def _snapshot_payload(snapshot: CanonicalFusedSnapshotV1) -> dict[str, Any]:
    return {"schema_version": "m3m3-canonical-fused-snapshot/v1", **snapshot.to_dict()}


def _quality_payload(quality: DataQualityEvaluation) -> dict[str, Any]:
    return {
        "state": quality.state.value,
        "feature_coverage_ratio": quality.feature_coverage_ratio,
        "core_feature_coverage_ratio": quality.core_feature_coverage_ratio,
        "optional_feature_coverage_ratio": quality.optional_feature_coverage_ratio,
        "missing_core_features": quality.missing_core_features,
        "invalid_feature_types": quality.invalid_feature_types,
        "source_provenance_complete": quality.source_provenance_complete,
        "freshness": {
            "state": quality.freshness.state.value,
            "age_seconds": quality.freshness.age_seconds,
            "configured_max_age_seconds": quality.freshness.configured_max_age_seconds,
        },
        "rejection_reasons": quality.rejection_reasons,
    }


def append_fused_snapshot(connection: sqlite3.Connection, candidate: FusedSnapshotCandidate) -> None:
    """Append a fused snapshot.  Duplicate snapshot IDs fail loudly."""
    snapshot = candidate.snapshot
    quality = candidate.quality
    snapshot_json = json.dumps(_snapshot_payload(snapshot), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    quality_json = json.dumps(_quality_payload(quality), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    connection.execute(
        """INSERT INTO fused_v1_snapshots(
            snapshot_id,chain,address,fused_at_utc,fusion_version,fusion_policy_version,fusion_policy_hash,
            max_source_age_seconds,feature_contract_hash,quality_state,feature_coverage_ratio,
            core_feature_coverage_ratio,optional_feature_coverage_ratio,quality_json,
            contributing_observation_ids_json,snapshot_json,schema_version
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            snapshot.identity.snapshot_id, snapshot.identity.chain, snapshot.identity.address,
            snapshot.time.fused_at_utc, snapshot.provenance.fusion_version,
            snapshot.provenance.fusion_policy_version, snapshot.provenance.fusion_policy_hash,
            snapshot.provenance.max_source_age_seconds, snapshot.provenance.feature_contract_hash,
            quality.state.value, quality.feature_coverage_ratio, quality.core_feature_coverage_ratio,
            quality.optional_feature_coverage_ratio, quality_json,
            json.dumps(snapshot.provenance.contributing_observation_ids, separators=(",", ":")),
            snapshot_json, FUSED_STORAGE_SCHEMA_VERSION,
        ),
    )
    connection.executemany(
        """INSERT INTO fused_v1_feature_values(
            snapshot_id,canonical_name,value_json,availability,unit,source_identifier,source_observation_id,
            source_path,source_observed_at,age_seconds,quality_status,derivation_version
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
        [
            (
                snapshot.identity.snapshot_id, name,
                json.dumps(value.value, ensure_ascii=True, separators=(",", ":")) if value.value is not None else None,
                value.availability.value, value.unit, value.source_identifier, value.source_observation_id,
                value.source_path, value.source_observed_at, value.age_seconds, value.quality_status,
                value.derivation_version,
            )
            for name, value in snapshot.features.items()
        ],
    )
    connection.executemany(
        "INSERT INTO fused_v1_contributors(snapshot_id,source_observation_id) VALUES(?,?)",
        [(snapshot.identity.snapshot_id, observation_id) for observation_id in snapshot.provenance.contributing_observation_ids],
    )


def fused_snapshot_from_payload(payload: dict[str, Any]) -> CanonicalFusedSnapshotV1:
    identity = payload["identity"]
    provenance = payload["provenance"]
    return CanonicalFusedSnapshotV1(
        identity=FusedIdentity(identity["snapshot_id"], identity["chain"], identity["address"]),
        time=FusedTime(**payload["time"]),
        features={
            name: FusedFeatureValue(
                value.get("value"), Availability(value["availability"]), value.get("unit"),
                value.get("source_identifier"), value.get("source_observation_id"), value.get("source_path"),
                value.get("source_observed_at"), value.get("age_seconds"), value.get("quality_status"),
                value.get("derivation_version"),
                value.get("source_digest"), value.get("source_available_at"), value.get("operands", ()),
                value.get("source_operands", ()),
            )
            for name, value in payload["features"].items()
        },
        provenance=FusedProvenance(
            provenance["fusion_version"], provenance["fusion_policy_version"], provenance["fusion_policy_hash"],
            float(provenance["max_source_age_seconds"]), provenance["feature_contract_hash"],
            tuple(provenance["contributing_observation_ids"]),
        ),
    )


def _quality_from_payload(payload: dict[str, Any]) -> DataQualityEvaluation:
    freshness = payload["freshness"]
    return DataQualityEvaluation(
        feature_coverage_ratio=float(payload["feature_coverage_ratio"]),
        core_feature_coverage_ratio=float(payload["core_feature_coverage_ratio"]),
        optional_feature_coverage_ratio=float(payload["optional_feature_coverage_ratio"]),
        missing_core_features=tuple(payload["missing_core_features"]),
        invalid_feature_types=tuple(payload["invalid_feature_types"]),
        source_provenance_complete=bool(payload["source_provenance_complete"]),
        freshness=FreshnessEvaluation(
            FreshnessState(freshness["state"]), freshness["age_seconds"], freshness["configured_max_age_seconds"],
        ),
        state=QualityState(payload["state"]),
        rejection_reasons=tuple(payload["rejection_reasons"]),
    )


def read_fused_snapshot(connection: sqlite3.Connection, snapshot_id: str) -> FusedSnapshotCandidate | None:
    """Reload one stored fused snapshot with its quality result."""
    row = connection.execute(
        "SELECT snapshot_json, quality_json FROM fused_v1_snapshots WHERE snapshot_id=?", (snapshot_id,),
    ).fetchone()
    if row is None:
        return None
    return FusedSnapshotCandidate(
        fused_snapshot_from_payload(json.loads(row["snapshot_json"])),
        _quality_from_payload(json.loads(row["quality_json"])),
        False,
    )


def fused_snapshot_candidate_from_payloads(
        snapshot_json: str, quality_json: str) -> FusedSnapshotCandidate:
    """Reconstruct one candidate from already-selected immutable payloads."""
    return FusedSnapshotCandidate(
        fused_snapshot_from_payload(json.loads(snapshot_json)),
        _quality_from_payload(json.loads(quality_json)),
        False,
    )


def iter_fused_snapshot_candidates(
        connection: sqlite3.Connection, *, chain=None, asset_identifier=None,
        order_by=True):
    """Yield fused candidates with one read-only cursor and no per-row query."""
    if not isinstance(connection, sqlite3.Connection):
        raise ValueError("SQLite connection required")
    clauses, parameters = [], []
    if chain is not None:
        clauses.append("upper(chain)=?")
        parameters.append(chain)
    if asset_identifier is not None:
        clauses.append("address=?")
        parameters.append(asset_identifier)
    sql = "SELECT snapshot_json, quality_json FROM fused_v1_snapshots"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    if order_by:
        sql += " ORDER BY fused_at_utc,snapshot_id"
    for row in connection.execute(sql, parameters):
        yield fused_snapshot_candidate_from_payloads(row[0], row[1])


def _table_exists(connection: sqlite3.Connection, name: str) -> bool:
    return connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,),
    ).fetchone() is not None


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _fused_liquidity_recovery_count(connection: sqlite3.Connection) -> int:
    """Count persisted recoveries using immutable source raw evidence only."""
    required = {
        "fused_v1_contributors", "fused_v1_feature_values", "shadow_v1_observations", "shadow_v1_raw_evidence",
    }
    if not all(_table_exists(connection, table) for table in required):
        return 0
    recovered: set[str] = set()
    rows = connection.execute(
        """SELECT DISTINCT f.snapshot_id, r.canonical_raw_json
           FROM fused_v1_feature_values f
           JOIN fused_v1_contributors c ON c.snapshot_id=f.snapshot_id
           JOIN shadow_v1_observations o ON o.observation_id=c.source_observation_id
           JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
           WHERE f.canonical_name='liquidity_usd'
             AND f.availability='VALUE'
             AND f.source_identifier='GMGN:token/info'
             AND o.source_identifier='GMGN:market/trenches'"""
    )
    for row in rows:
        try:
            raw = json.loads(row["canonical_raw_json"])
        except (TypeError, ValueError):
            continue
        if isinstance(raw, dict) and _is_explicit_numeric_zero(raw.get("liquidity")):
            recovered.add(str(row["snapshot_id"]))
    return len(recovered)


def summarize_fused_campaign(connection: sqlite3.Connection) -> dict[str, Any]:
    """Return materialized-fusion depth, coverage and provenance diagnostics.

    The function is read-only and intentionally returns an empty shape before
    the first materialization, so the Windows status command remains useful.
    """
    empty_quality = {state: 0 for state in ("ACCEPT", "DEGRADED", "REJECT")}
    if not _table_exists(connection, "fused_v1_snapshots"):
        return {
            "total_snapshots": 0,
            "quality_state_counts": empty_quality,
            "unique_tokens": 0,
            "snapshots_per_token": {"min": 0, "max": 0, "mean": 0.0},
            "tokens_with_at_least_snapshots": {"2": 0, "3": 0, "5": 0, "10": 0},
            "temporal_depth": {"tokens_with_multiple_snapshots": 0, "min_seconds": 0.0, "mean_seconds": 0.0, "max_seconds": 0.0, "mean_minutes": 0.0, "max_hours": 0.0},
            "coverage_by_feature": {},
            "source_distribution_by_feature": {},
            "age_by_feature": {},
            "liquidity_recoveries": 0,
        }
    total = int(connection.execute("SELECT COUNT(*) FROM fused_v1_snapshots").fetchone()[0])
    quality = Counter({
        str(row["quality_state"]): int(row["count"])
        for row in connection.execute("SELECT quality_state, COUNT(*) AS count FROM fused_v1_snapshots GROUP BY quality_state")
    })
    depth_rows = list(connection.execute(
        """SELECT chain, address, COUNT(*) AS snapshots, MIN(fused_at_utc) AS first_at, MAX(fused_at_utc) AS last_at
           FROM fused_v1_snapshots GROUP BY chain, address"""
    ))
    depths = [int(row["snapshots"]) for row in depth_rows]
    spans = [
        max(0.0, (_parse_utc(str(row["last_at"])) - _parse_utc(str(row["first_at"]))).total_seconds())
        for row in depth_rows
        if int(row["snapshots"]) > 1
    ]
    availability: dict[str, Counter[str]] = defaultdict(Counter)
    sources: dict[str, Counter[str]] = defaultdict(Counter)
    ages: dict[str, list[float]] = defaultdict(list)
    for row in connection.execute(
        """SELECT canonical_name, availability, source_identifier, source_observation_id, age_seconds
           FROM fused_v1_feature_values"""
    ):
        name = str(row["canonical_name"])
        state = str(row["availability"])
        availability[name][state] += 1
        if state == Availability.VALUE.value:
            sources[name][str(row["source_identifier"] or "VALUE_WITHOUT_SOURCE")] += 1
            if row["source_observation_id"] is not None and row["age_seconds"] is not None:
                ages[name].append(float(row["age_seconds"]))
        else:
            source = str(row["source_identifier"] or "NO_SOURCE")
            sources[name][f"NO_VALID_VALUE:{source}"] += 1
    coverage = {
        name: {
            "value_count": states[Availability.VALUE.value],
            "coverage_ratio": states[Availability.VALUE.value] / total if total else 0.0,
            "unknown_count": states[Availability.UNKNOWN.value],
            "invalid_count": states[Availability.INVALID.value],
            "not_applicable_count": states[Availability.NOT_APPLICABLE.value],
        }
        for name, states in sorted(availability.items())
    }
    age_summary = {
        name: {
            "selected_features": len(values),
            "mean_age_seconds": sum(values) / len(values) if values else None,
            "max_age_seconds": max(values) if values else None,
        }
        for name, values in sorted(ages.items())
    }
    return {
        "total_snapshots": total,
        "quality_state_counts": {state: int(quality[state]) for state in empty_quality},
        "unique_tokens": len(depth_rows),
        "snapshots_per_token": {
            "min": min(depths) if depths else 0,
            "max": max(depths) if depths else 0,
            "mean": sum(depths) / len(depths) if depths else 0.0,
        },
        "tokens_with_at_least_snapshots": {
            str(threshold): sum(depth >= threshold for depth in depths)
            for threshold in (2, 3, 5, 10)
        },
        "temporal_depth": {
            "tokens_with_multiple_snapshots": len(spans),
            "min_seconds": min(spans) if spans else 0.0,
            "mean_seconds": sum(spans) / len(spans) if spans else 0.0,
            "max_seconds": max(spans) if spans else 0.0,
            "mean_minutes": (sum(spans) / len(spans) / 60.0) if spans else 0.0,
            "max_hours": (max(spans) / 3600.0) if spans else 0.0,
        },
        "coverage_by_feature": coverage,
        "source_distribution_by_feature": {name: dict(sorted(values.items())) for name, values in sorted(sources.items())},
        "age_by_feature": age_summary,
        "liquidity_recoveries": _fused_liquidity_recovery_count(connection),
    }


def shadow_observation_pool_join_v1(connection: sqlite3.Connection) -> tuple[str, str]:
    """Join pool identity when the legacy store has Gecko-specific rows."""
    has_gecko = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='gecko_shadow_v1_observations'",
    ).fetchone() is not None
    pool_column = "g.pool_address" if has_gecko else "NULL"
    pool_join = (
        "LEFT JOIN gecko_shadow_v1_observations g ON g.observation_id=o.observation_id AND g.raw_hash=o.raw_hash"
        if has_gecko else ""
    )
    return pool_column, pool_join


def shadow_observation_stream_id_v1(row, payload) -> str | None:
    """Resolve the same producer stream for fusion and comparison."""
    stream_id = payload.get("provenance", {}).get("source_stream_id") or row["pool_address"]
    if stream_id is None and row["source_identifier"] == GECKO_POOL_SOURCE_IDENTIFIER:
        stream_id = _gecko_pool_address(row, payload)
    return stream_id


def load_shadow_source_observations(
    connection: sqlite3.Connection, *,
    identity: tuple[str, str] | None = None,
    identities: set[tuple[str, str]] | None = None,
    through: int | None = None,
    check_budget: Callable[[], None] | None = None,
) -> list[SourceObservation]:
    """Read normalized source observations without creating or updating tables."""
    pool_column, pool_join = shadow_observation_pool_join_v1(connection)
    predicates, parameters = [], []
    source_table = "shadow_v1_observations o"
    order = "ORDER BY o.rowid"
    if identities is not None:
        source_table = """json_each(?) token CROSS JOIN shadow_v1_observations o
                          ON o.chain=json_extract(token.value,'$[0]')
                          AND o.address=json_extract(token.value,'$[1]')"""
        parameters.append(json.dumps(sorted(identities)))
        order = ""  # A bulk identity lookup avoids sorting wide evidence rows.
    if identity is not None:
        predicates.append("o.chain=? AND o.address=?")
        parameters.extend(identity)
    if through is not None:
        predicates.append("o.rowid<=?")
        parameters.append(through)
    where = "WHERE " + " AND ".join(predicates) if predicates else ""
    rows = connection.execute(
        f"""SELECT o.rowid AS ingest_sequence, o.observation_id, o.chain, o.address, o.captured_at_utc,
                  o.ingested_at_utc, o.source_identifier,
                  o.normalized_json, r.canonical_raw_json, o.raw_hash, {pool_column} AS pool_address
           FROM {source_table}
           {pool_join}
           LEFT JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
               AND (o.source_identifier='GMGN:market/trenches'
                    OR (o.source_identifier='GECKO:pool' AND {pool_column} IS NULL))
           {where} {order}""",
        parameters,
    )
    sources: list[SourceObservation] = []
    for index, row in enumerate(rows):
        if check_budget is not None and index % 64 == 0:
            check_budget()
        payload = json.loads(row["normalized_json"])
        features = {
            name: ObservationValue(
                value.get("value"), Availability(value["availability"]), value.get("unit"),
                value.get("source_path"), value.get("observed_at"), value.get("derivation_version"),
                value.get("quality_status"),
            )
            for name, value in payload.get("features", {}).items()
        }
        raw_zero_features: frozenset[str] = frozenset()
        if row["source_identifier"] == "GMGN:market/trenches":
            try:
                raw = json.loads(row["canonical_raw_json"])
            except (TypeError, ValueError):
                raw = None
            if isinstance(raw, dict) and _is_explicit_numeric_zero(raw.get("liquidity")):
                raw_zero_features = frozenset({"liquidity_usd"})
        stream_id = shadow_observation_stream_id_v1(row, payload)
        sources.append(SourceObservation(
            str(row["observation_id"]), str(row["chain"]), str(row["address"]),
            str(row["captured_at_utc"]), str(row["source_identifier"]), features, raw_zero_features,
            max((row["captured_at_utc"], row["ingested_at_utc"]), key=_parse_utc),
            row["ingest_sequence"], stream_id,
        ))
    return sources


def _gecko_pool_address(row, payload) -> str | None:
    """Recover the selected pool from canonical-only rows that share raw pages."""
    raw = json.loads(row["canonical_raw_json"] or "null")
    resources = raw.get("data") if isinstance(raw, dict) else None
    if not isinstance(resources, list):
        return None
    captured_at = _parse_utc(row["captured_at_utc"])
    times = {row["captured_at_utc"]}
    for precision in ("auto", "seconds", "milliseconds", "microseconds"):
        stamp = captured_at.isoformat(timespec=precision)
        times.update((stamp, stamp.replace("+00:00", "Z")))
    for resource in resources:
        if not isinstance(resource, dict) or resource.get("type") != "pool":
            continue
        attributes = resource.get("attributes")
        address = attributes.get("address") if isinstance(attributes, dict) else None
        if address and any(pool_observation_id(
            payload["provenance"]["raw_schema_version"], row["chain"], view, str(address),
            stamp, row["raw_hash"],
        ) == row["observation_id"] for view in SUPPORTED_VIEWS for stamp in times):
            return str(address)
    return None


def _is_explicit_numeric_zero(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, Real):
        return float(value) == 0.0
    if isinstance(value, str) and value.strip():
        try:
            return float(value) == 0.0
        except ValueError:
            return False
    return False


__all__ = [
    "FUSED_STORAGE_SCHEMA_VERSION", "append_fused_snapshot", "ensure_fused_v1_schema",
    "load_shadow_source_observations", "open_fused_v1", "read_fused_snapshot", "summarize_fused_campaign",
]
