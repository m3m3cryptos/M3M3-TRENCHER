"""Append-only SQLite persistence for normalized-observation V1 shadow mode."""
from __future__ import annotations

from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from typing import Any

from m3m3.data_contract.features import CORE_FEATURE_NAMES, FEATURE_CONTRACT_HASH
from m3m3.ingestion.market_provider_v1 import (
    CanonicalMarketObservationCandidateV1,
    MarketProviderWarningCodeV1,
)

from .sqlite import connect


SHADOW_STORAGE_SCHEMA_VERSION = "m3m3-shadow-storage/v1"


SHADOW_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS shadow_v1_raw_evidence (
    raw_hash TEXT PRIMARY KEY,
    canonical_raw_json TEXT NOT NULL,
    raw_reference TEXT,
    schema_version TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shadow_v1_observations (
    observation_id TEXT PRIMARY KEY,
    raw_hash TEXT NOT NULL REFERENCES shadow_v1_raw_evidence(raw_hash),
    raw_reference TEXT,
    chain TEXT NOT NULL,
    address TEXT NOT NULL,
    captured_at_utc TEXT NOT NULL,
    provider_observed_at TEXT,
    ingested_at_utc TEXT NOT NULL,
    source_provider TEXT NOT NULL,
    source_identifier TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    raw_schema_version TEXT NOT NULL,
    normalization_schema_version TEXT NOT NULL,
    feature_contract_version TEXT NOT NULL,
    feature_contract_hash TEXT NOT NULL,
    quality_state TEXT NOT NULL,
    feature_coverage_ratio REAL NOT NULL,
    core_feature_coverage_ratio REAL NOT NULL,
    optional_feature_coverage_ratio REAL NOT NULL,
    source_provenance_complete INTEGER NOT NULL,
    quality_json TEXT NOT NULL,
    normalized_json TEXT NOT NULL,
    schema_version TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shadow_v1_feature_values (
    observation_id TEXT NOT NULL REFERENCES shadow_v1_observations(observation_id),
    canonical_name TEXT NOT NULL,
    value_json TEXT,
    availability TEXT NOT NULL,
    unit TEXT,
    source_path TEXT,
    observed_at TEXT,
    derivation_version TEXT,
    quality_status TEXT,
    PRIMARY KEY (observation_id, canonical_name)
);

CREATE INDEX IF NOT EXISTS idx_shadow_v1_observations_identity_time
    ON shadow_v1_observations(chain, address, captured_at_utc);
CREATE INDEX IF NOT EXISTS idx_shadow_v1_observations_quality
    ON shadow_v1_observations(quality_state);
CREATE INDEX IF NOT EXISTS idx_shadow_v1_observations_contract_hash
    ON shadow_v1_observations(feature_contract_hash);
CREATE INDEX IF NOT EXISTS idx_shadow_v1_feature_name_availability
    ON shadow_v1_feature_values(canonical_name, availability);

CREATE TABLE IF NOT EXISTS market_provider_health_v1 (
    provider_name TEXT PRIMARY KEY,
    provider_version TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN (
        'AVAILABLE','DEGRADED','UNAVAILABLE','DISABLED','INVALID'
    )),
    attempts INTEGER NOT NULL,
    successes INTEGER NOT NULL,
    failures INTEGER NOT NULL,
    auth_failures INTEGER NOT NULL,
    rate_limits INTEGER NOT NULL,
    observations INTEGER NOT NULL,
    consecutive_failures INTEGER NOT NULL,
    last_success_at_utc TEXT,
    last_failure_at_utc TEXT,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_provider_warning_v1 (
    warning_id TEXT PRIMARY KEY,
    provider_name TEXT NOT NULL,
    code TEXT NOT NULL,
    cycle INTEGER NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    context_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_market_provider_warning_code_cycle
    ON market_provider_warning_v1(provider_name,code,cycle);
"""


def ensure_shadow_v1_schema(connection: sqlite3.Connection) -> None:
    """Create only versioned shadow tables; legacy tables are never touched."""
    connection.executescript(SHADOW_SCHEMA_SQL)


def open_shadow_v1(db_path: str | Path) -> sqlite3.Connection:
    """Open an explicit SQLite target and initialize the isolated shadow schema."""
    connection = connect(db_path)
    ensure_shadow_v1_schema(connection)
    return connection


def _normalized_payload(candidate: CanonicalMarketObservationCandidateV1) -> dict[str, Any]:
    observation = candidate.observation
    return {
        "schema_version": observation.provenance.normalization_schema_version,
        "identity": {
            "observation_id": observation.identity.observation_id,
            "chain": observation.identity.chain,
            "address": observation.identity.address,
            "symbol": observation.identity.symbol,
            "name": observation.identity.name,
            "provider_token_id": observation.identity.provider_token_id,
        },
        "time": {
            "captured_at_utc": observation.time.captured_at_utc,
            "provider_observed_at": observation.time.provider_observed_at,
            "ingested_at_utc": observation.time.ingested_at_utc,
        },
        "provenance": {
            "source_provider": observation.provenance.source_provider,
            "source_identifier": observation.provenance.source_identifier,
            "parser_version": observation.provenance.parser_version,
            "raw_schema_version": observation.provenance.raw_schema_version,
            "normalization_schema_version": observation.provenance.normalization_schema_version,
            "feature_contract_version": observation.provenance.feature_contract_version,
            "feature_contract_hash": FEATURE_CONTRACT_HASH,
            **({"source_stream_id": candidate.source_stream_id} if candidate.source_stream_id is not None else {}),
        },
        "features": {
            name: {
                "value": value.value,
                "availability": value.availability.value,
                "unit": value.unit,
                "source_path": value.source_path,
                "observed_at": value.observed_at,
                "derivation_version": value.derivation_version,
                "quality_status": value.quality_status,
            }
            for name, value in observation.features.items()
        },
    }


def _quality_payload(candidate: CanonicalMarketObservationCandidateV1) -> dict[str, Any]:
    quality = candidate.quality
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


def append_shadow_observation(
    connection: sqlite3.Connection,
    candidate: CanonicalMarketObservationCandidateV1,
    *, transfer=None, mirror=False,
) -> None:
    """Append one observation and its raw evidence; duplicate IDs fail loudly."""
    observation = candidate.observation
    quality = candidate.quality
    normalized_json = json.dumps(_normalized_payload(candidate), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    quality_json = json.dumps(_quality_payload(candidate), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    inserted = connection.execute(
        "INSERT OR IGNORE INTO shadow_v1_raw_evidence(raw_hash,canonical_raw_json,raw_reference,schema_version) VALUES(?,?,?,?)",
        (candidate.raw_hash, candidate.canonical_raw_json, candidate.raw_reference, SHADOW_STORAGE_SCHEMA_VERSION),
    )
    if transfer is not None and inserted.rowcount:
        size = len(candidate.canonical_raw_json.encode())
        if mirror:
            transfer.mirrored += size
        else:
            transfer.kept += size
    connection.execute(
        """INSERT INTO shadow_v1_observations(
            observation_id,raw_hash,raw_reference,chain,address,captured_at_utc,provider_observed_at,ingested_at_utc,
            source_provider,source_identifier,parser_version,raw_schema_version,normalization_schema_version,
            feature_contract_version,feature_contract_hash,quality_state,feature_coverage_ratio,
            core_feature_coverage_ratio,optional_feature_coverage_ratio,source_provenance_complete,
            quality_json,normalized_json,schema_version
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            observation.identity.observation_id, candidate.raw_hash, candidate.raw_reference,
            observation.identity.chain, observation.identity.address, observation.time.captured_at_utc,
            observation.time.provider_observed_at, observation.time.ingested_at_utc,
            observation.provenance.source_provider, observation.provenance.source_identifier,
            observation.provenance.parser_version, observation.provenance.raw_schema_version,
            observation.provenance.normalization_schema_version, observation.provenance.feature_contract_version,
            FEATURE_CONTRACT_HASH, quality.state.value, quality.feature_coverage_ratio,
            quality.core_feature_coverage_ratio, quality.optional_feature_coverage_ratio,
            int(quality.source_provenance_complete), quality_json, normalized_json, SHADOW_STORAGE_SCHEMA_VERSION,
        ),
    )
    connection.executemany(
        """INSERT INTO shadow_v1_feature_values(
            observation_id,canonical_name,value_json,availability,unit,source_path,observed_at,derivation_version,quality_status
        ) VALUES(?,?,?,?,?,?,?,?,?)""",
        [
            (
                observation.identity.observation_id, name,
                json.dumps(value.value, ensure_ascii=True, separators=(",", ":")) if value.value is not None else None,
                value.availability.value, value.unit, value.source_path, value.observed_at,
                value.derivation_version, value.quality_status,
            )
            for name, value in observation.features.items()
        ],
    )


def append_shadow_observation_idempotent(
    connection: sqlite3.Connection,
    candidate: CanonicalMarketObservationCandidateV1,
    *, transfer=None,
) -> bool:
    """Append once, accepting only a byte-equivalent durable replay."""
    observation = candidate.observation
    observation_id = observation.identity.observation_id
    quality_json = json.dumps(
        _quality_payload(candidate), sort_keys=True, separators=(",", ":"),
        ensure_ascii=True,
    )
    existing = connection.execute(
        """SELECT raw_hash,raw_reference,normalized_json,quality_json,schema_version
           FROM shadow_v1_observations WHERE observation_id=?""",
        (observation_id,),
    ).fetchone()
    if existing is None:
        append_shadow_observation(connection, candidate, **({"transfer": transfer, "mirror": True} if transfer else {}))
        return True
    normalized = _normalized_payload(candidate)
    if candidate.source_stream_id is not None and "source_stream_id" not in json.loads(existing[2])["provenance"]:
        # Older observations already identify the pool in their observation ID.
        # Compare their original encoding when a provider retries the same row.
        del normalized["provenance"]["source_stream_id"]
    normalized_json = json.dumps(normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    if tuple(existing) != (
        candidate.raw_hash, candidate.raw_reference, normalized_json, quality_json,
        SHADOW_STORAGE_SCHEMA_VERSION,
    ):
        raise sqlite3.IntegrityError("contradictory canonical market observation")
    expected_features = sorted(
        (
            name,
            json.dumps(value.value, ensure_ascii=True, separators=(",", ":"))
            if value.value is not None else None,
            value.availability.value, value.unit, value.source_path,
            value.observed_at, value.derivation_version, value.quality_status,
        )
        for name, value in observation.features.items()
    )
    actual_features = [
        tuple(row)
        for row in connection.execute(
            """SELECT canonical_name,value_json,availability,unit,source_path,
                      observed_at,derivation_version,quality_status
               FROM shadow_v1_feature_values WHERE observation_id=?
               ORDER BY canonical_name""",
            (observation_id,),
        )
    ]
    if actual_features != expected_features:
        raise sqlite3.IntegrityError("contradictory canonical market features")
    raw = connection.execute(
        """SELECT canonical_raw_json,schema_version
           FROM shadow_v1_raw_evidence WHERE raw_hash=?""",
        (candidate.raw_hash,),
    ).fetchone()
    if raw is None or tuple(raw) != (
        candidate.canonical_raw_json, SHADOW_STORAGE_SCHEMA_VERSION,
    ):
        raise sqlite3.IntegrityError("contradictory canonical raw evidence")
    return False


def read_shadow_observation(connection: sqlite3.Connection, observation_id: str) -> dict[str, Any] | None:
    """Read one persisted shadow observation without rebuilding legacy models."""
    row = connection.execute(
        "SELECT normalized_json,quality_json,raw_hash,raw_reference FROM shadow_v1_observations WHERE observation_id=?",
        (observation_id,),
    ).fetchone()
    if row is None:
        return None
    return {
        "normalized": json.loads(row["normalized_json"]),
        "quality": json.loads(row["quality_json"]),
        "raw_hash": row["raw_hash"],
        "raw_reference": row["raw_reference"],
    }


def summarize_shadow_campaign(connection: sqlite3.Connection) -> dict[str, Any]:
    """Return a read-only summary suitable for local campaign diagnostics."""
    total = int(connection.execute("SELECT COUNT(*) FROM shadow_v1_observations").fetchone()[0])
    quality = dict(connection.execute(
        "SELECT quality_state,COUNT(*) FROM shadow_v1_observations GROUP BY quality_state"
    ).fetchall())
    by_chain: dict[str, dict[str, int]] = defaultdict(dict)
    for row in connection.execute(
        "SELECT chain,quality_state,COUNT(*) AS count FROM shadow_v1_observations GROUP BY chain,quality_state"
    ):
        by_chain[row["chain"]][row["quality_state"]] = int(row["count"])
    coverage: dict[str, dict[str, float | int]] = {}
    for feature in (*CORE_FEATURE_NAMES, "price_usd", "market_cap_usd"):
        states = Counter({row["availability"]: int(row["count"]) for row in connection.execute(
            "SELECT availability,COUNT(*) AS count FROM shadow_v1_feature_values WHERE canonical_name=? GROUP BY availability",
            (feature,),
        )})
        coverage[feature] = {
            "value_count": states["VALUE"],
            "coverage_ratio": states["VALUE"] / total if total else 0.0,
            "unknown_count": states["UNKNOWN"],
            "invalid_count": states["INVALID"],
            "not_applicable_count": states["NOT_APPLICABLE"],
        }
    span = connection.execute(
        "SELECT MIN(captured_at_utc),MAX(captured_at_utc),COUNT(DISTINCT chain || '|' || address) FROM shadow_v1_observations"
    ).fetchone()
    depths = [int(row[0]) for row in connection.execute(
        "SELECT COUNT(*) FROM shadow_v1_observations GROUP BY chain,address"
    )]
    return {
        "total_observations": total,
        "quality_state_counts": {state: int(quality.get(state, 0)) for state in ("ACCEPT", "DEGRADED", "REJECT")},
        "by_chain": {chain: dict(counts) for chain, counts in sorted(by_chain.items())},
        "feature_coverage": coverage,
        "price_coverage": coverage["price_usd"],
        "market_cap_coverage": coverage["market_cap_usd"],
        "captured_at_range": {"min": span[0], "max": span[1]},
        "unique_tokens": int(span[2]),
        "observations_per_token": {
            "min": min(depths) if depths else 0,
            "max": max(depths) if depths else 0,
            "mean": sum(depths) / len(depths) if depths else 0.0,
        },
    }


_PROVIDER_STATUSES = frozenset({
    "AVAILABLE", "DEGRADED", "UNAVAILABLE", "DISABLED", "INVALID",
})
_PROVIDER_WARNING_CODES = frozenset(item.value for item in MarketProviderWarningCodeV1)


def record_market_provider_cycle_v1(
    connection: sqlite3.Connection,
    *,
    provider_name: str,
    provider_version: str,
    status: str,
    attempts: int,
    successes: int,
    failures: int,
    auth_failures: int,
    rate_limits: int,
    observations: int,
    recorded_at_utc: str,
) -> None:
    """Accumulate non-sensitive provider health in the shared shadow store."""
    selected = str(status).upper()
    counters = (
        attempts, successes, failures, auth_failures, rate_limits, observations,
    )
    if selected not in _PROVIDER_STATUSES:
        raise ValueError("invalid market provider status")
    if any(type(value) is not int or value < 0 for value in counters):
        raise ValueError("market provider counters must be nonnegative integers")
    current = connection.execute(
        "SELECT * FROM market_provider_health_v1 WHERE provider_name=?",
        (provider_name,),
    ).fetchone()
    previous = {} if current is None else dict(current)
    consecutive = (
        int(previous.get("consecutive_failures", 0)) + 1
        if failures else 0
    )
    values = {
        "attempts": int(previous.get("attempts", 0)) + attempts,
        "successes": int(previous.get("successes", 0)) + successes,
        "failures": int(previous.get("failures", 0)) + failures,
        "auth_failures": int(previous.get("auth_failures", 0)) + auth_failures,
        "rate_limits": int(previous.get("rate_limits", 0)) + rate_limits,
        "observations": int(previous.get("observations", 0)) + observations,
        "last_success": (
            recorded_at_utc if successes else previous.get("last_success_at_utc")
        ),
        "last_failure": (
            recorded_at_utc if failures else previous.get("last_failure_at_utc")
        ),
    }
    connection.execute(
        """INSERT INTO market_provider_health_v1(
               provider_name,provider_version,status,attempts,successes,failures,
               auth_failures,rate_limits,observations,consecutive_failures,
               last_success_at_utc,last_failure_at_utc,updated_at_utc
           ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(provider_name) DO UPDATE SET
               provider_version=excluded.provider_version,
               status=excluded.status,
               attempts=excluded.attempts,
               successes=excluded.successes,
               failures=excluded.failures,
               auth_failures=excluded.auth_failures,
               rate_limits=excluded.rate_limits,
               observations=excluded.observations,
               consecutive_failures=excluded.consecutive_failures,
               last_success_at_utc=excluded.last_success_at_utc,
               last_failure_at_utc=excluded.last_failure_at_utc,
               updated_at_utc=excluded.updated_at_utc""",
        (
            provider_name, provider_version, selected,
            values["attempts"], values["successes"], values["failures"],
            values["auth_failures"], values["rate_limits"],
            values["observations"], consecutive, values["last_success"],
            values["last_failure"], recorded_at_utc,
        ),
    )


def emit_market_provider_warning_v1(
    connection: sqlite3.Connection,
    *,
    provider_name: str,
    code: str,
    cycle: int,
    recorded_at_utc: str,
    context: dict[str, Any] | None = None,
    cooldown_cycles: int = 5,
) -> bool:
    """Append a typed warning unless its durable cooldown is still active."""
    if type(cycle) is not int or cycle < 0 or cooldown_cycles < 1:
        raise ValueError("warning cycle and cooldown must be valid")
    if code not in _PROVIDER_WARNING_CODES:
        raise ValueError("unknown market provider warning code")
    latest = connection.execute(
        """SELECT MAX(cycle) FROM market_provider_warning_v1
           WHERE provider_name=? AND code=?""",
        (provider_name, code),
    ).fetchone()[0]
    if latest is not None and cycle - int(latest) < cooldown_cycles:
        return False
    payload = dict(context or {})
    serialized = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    )
    warning_id = sha256(
        f"{provider_name}|{code}|{cycle}|{serialized}".encode("utf-8")
    ).hexdigest()
    connection.execute(
        """INSERT INTO market_provider_warning_v1(
               warning_id,provider_name,code,cycle,recorded_at_utc,context_json
           ) VALUES(?,?,?,?,?,?)""",
        (warning_id, provider_name, code, cycle, recorded_at_utc, serialized),
    )
    return True


def summarize_market_providers_v1(connection: sqlite3.Connection) -> dict[str, Any]:
    """Return structured provider health and cross-source token coverage."""
    if connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='market_provider_health_v1'"
    ).fetchone() is None:
        return {"providers": {}, "warnings": [], "source_overlap": 0,
                "source_unique_tokens": {}}
    providers = {
        str(row["provider_name"]): dict(row)
        for row in connection.execute(
            "SELECT * FROM market_provider_health_v1 ORDER BY provider_name"
        )
    }
    warnings = [
        dict(row) | {"context": json.loads(row["context_json"])}
        for row in connection.execute(
            """SELECT * FROM market_provider_warning_v1
               ORDER BY cycle,warning_id"""
        )
    ]
    by_source: dict[str, set[tuple[str, str]]] = defaultdict(set)
    if connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='shadow_v1_observations'"
    ).fetchone() is not None:
        for row in connection.execute(
            "SELECT source_provider,chain,address FROM shadow_v1_observations"
        ):
            by_source[str(row["source_provider"])].add(
                (str(row["chain"]), str(row["address"])),
            )
    source_sets = list(by_source.values())
    overlap = len(set.intersection(*source_sets)) if len(source_sets) > 1 else 0
    return {
        "providers": providers,
        "warnings": warnings,
        "source_overlap": overlap,
        "source_unique_tokens": {
            source: len(tokens) for source, tokens in sorted(by_source.items())
        },
    }


def emit_all_discovery_providers_unavailable_v1(
    connection: sqlite3.Connection,
    *,
    cycle: int,
    recorded_at_utc: str,
) -> bool:
    """Emit the aggregate warning only when every known discovery path is down."""
    rows = {
        str(row["provider_name"]): str(row["status"])
        for row in connection.execute(
            """SELECT provider_name,status FROM market_provider_health_v1
               WHERE provider_name IN ('gecko_dex','gmgn','gmgn_discovery')"""
        )
    }
    native = rows.get("gecko_dex")
    gmgn = rows.get("gmgn_discovery", rows.get("gmgn"))
    no_progress_states = {"UNAVAILABLE", "DISABLED", "INVALID"}
    if native not in no_progress_states or gmgn not in no_progress_states:
        return False
    return emit_market_provider_warning_v1(
        connection,
        provider_name="discovery",
        code=MarketProviderWarningCodeV1.ALL_DISCOVERY_PROVIDERS_UNAVAILABLE.value,
        cycle=cycle,
        recorded_at_utc=recorded_at_utc,
        context={"gecko_dex": native, "gmgn": gmgn},
    )


__all__ = [
    "SHADOW_STORAGE_SCHEMA_VERSION", "append_shadow_observation",
    "append_shadow_observation_idempotent", "ensure_shadow_v1_schema",
    "emit_all_discovery_providers_unavailable_v1",
    "emit_market_provider_warning_v1", "open_shadow_v1",
    "read_shadow_observation", "record_market_provider_cycle_v1",
    "summarize_market_providers_v1", "summarize_shadow_campaign",
]
