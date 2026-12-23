"""Opt-in adapters for comparing persisted provenance with legacy observations."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import shutil
import sqlite3

from m3m3.decision.evidence_provenance_contract_v1 import (
    EvidenceContentSchemaV1, EvidenceKindV1, EvidenceTimeV1, SourceKeyV1, source_read_id_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc
from m3m3.events.feature_evidence_v1 import RPC_HISTORY_REFERENCE, acquired_decision_values_v1, canonical_json
from m3m3.data_contract.observation import Availability, DERIVATION_VERSION, ObservationValue
from m3m3.data_contract.features import GECKO_SWAP_COUNT_REDUCER
from m3m3.fusion.v1 import DERIVED_OPERANDS, FEATURE_REGISTRY, field_digest
from m3m3.ingestion.solana.token_evidence_v1 import solana_rpc_metrics_v1
from m3m3.storage.evidence_provenance_v1 import (
    ACQUIRED_FIELD_REDUCER, FEATURE_STREAM, MARKET_STREAM, MAX_INPUTS, PAGE_ROWS,
    RPC_OPERAND_BINDING, RPC_OPERAND_REDUCER,
    EvidenceEdgeV1, EvidenceFinalV1, EvidenceIntegrityErrorV1, EvidenceJournalV1, EvidenceWriteV1, _require,
)
from m3m3.storage.fused_v1 import shadow_observation_pool_join_v1, shadow_observation_stream_id_v1


COMPARISON_ENV = "M3M3_EVIDENCE_PROVENANCE_COMPARISON"
COMPARISON_MINIMUM_FREE_DISK_ENV = "M3M3_EVIDENCE_PROVENANCE_MINIMUM_FREE_DISK_BYTES"
DEFAULT_MINIMUM_FREE_DISK_BYTES = 2 * 1024 * 1024 * 1024
_LOG = logging.getLogger(__name__)
_reserve_pauses: set[str] = set()
COMPARISON_DIRECTORY_SUFFIX = ".provenance-v1"
_MIB = 1024 * 1024
COMPARISON_JOURNAL_MAX_BYTES = 8 * _MIB
COMPARISON_REPORT_MAX_BYTES = _MIB
# Each rollback can hold the original pages plus record and sector overhead.
# Budget the market, feature and two bridge journals, one additional in-flight
# commit, the published and staged report, and filesystem allocation overhead.
COMPARISON_COMMIT_MAX_BYTES = COMPARISON_JOURNAL_MAX_BYTES + 16 * _MIB
COMPARISON_DISK_RESERVE_BYTES = (
    4 * COMPARISON_COMMIT_MAX_BYTES + COMPARISON_COMMIT_MAX_BYTES + 2 * COMPARISON_REPORT_MAX_BYTES + 6 * _MIB
)
COMPARISON_DISK_RESERVE = "COMPARISON_DISK_RESERVE"
COMPARISON_STORAGE_LIMIT = "COMPARISON_STORAGE_LIMIT"
_MARKET_SOURCES = {
    "GMGN:market/trenches": ("gmgn", "trench_market"),
    "GMGN:token/info": ("gmgn", "token_info"),
    "GECKO:pool": ("gecko", "pool"),
}


@dataclass(frozen=True)
class AcquiredProvenanceV1:
    reducer: str
    inputs: tuple[tuple[str, EvidenceWriteV1], ...]
    read_context: dict | None = None


def comparison_enabled_v1() -> bool:
    return os.environ.get(COMPARISON_ENV) == "1"


def attempt_comparison_v1(operation, action):
    try:
        result = action()
    except Exception as error:
        sqlite_code = (getattr(error, "sqlite_errorcode", None) or 0) & 0xFF
        if isinstance(error, EvidenceIntegrityErrorV1):
            code = str(error)
        elif sqlite_code == sqlite3.SQLITE_FULL:
            code = COMPARISON_STORAGE_LIMIT
        elif sqlite_code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            code = "COMPARISON_JOURNAL_BUSY"
        else:
            code = type(error).__name__
        if code != COMPARISON_DISK_RESERVE or operation not in _reserve_pauses:
            if code == COMPARISON_DISK_RESERVE:
                _reserve_pauses.add(operation)
            _LOG.warning("evidence_provenance_comparison operation=%s code=%s", operation, code)
        return {"status": "ERROR", "code": code}
    _reserve_pauses.discard(operation)
    return result


def evidence_journal_path_v1(path: Path, *, strict=False) -> Path:
    suffix = ".evidence-provenance" if strict else COMPARISON_DIRECTORY_SUFFIX
    return path.with_name(path.name + suffix) / "journal.sqlite3"


def comparison_storage_limited_v1(path: Path) -> bool:
    return evidence_journal_path_v1(path).with_name("storage-limit").is_file()


def require_comparison_disk_reserve_v1(volume: Path, minimum_free_disk_bytes: int) -> None:
    _require(shutil.disk_usage(volume).free >= minimum_free_disk_bytes + COMPARISON_DISK_RESERVE_BYTES,
             COMPARISON_DISK_RESERVE)


@contextmanager
def open_comparison_journal_v1(
    path: Path, stream, *, readonly=False, strict=False,
    minimum_free_disk_bytes=DEFAULT_MINIMUM_FREE_DISK_BYTES,
):
    path = evidence_journal_path_v1(path, strict=strict)
    limit = path.with_name("storage-limit")

    def check_reserve():
        directory = path.parent if path.parent.is_dir() else path.parent.parent
        require_comparison_disk_reserve_v1(directory, minimum_free_disk_bytes)

    if not readonly:
        check_reserve()
        _require(strict or not limit.is_file(), COMPARISON_STORAGE_LIMIT)
        path.parent.mkdir(exist_ok=True)
    new_strict_journal = strict and not readonly and not path.exists()
    mode = "ro" if readonly else "rwc"
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=" + mode, uri=True, timeout=0.025)
    try:
        if readonly:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
        else:
            if new_strict_journal:
                # Pack variable-size entries into larger pages without rewriting existing journals.
                db.execute("PRAGMA page_size=16384")
            # Rollback journaling bounds temporary storage by the database size.
            # A WAL can grow indefinitely while a reader pins an old snapshot.
            mode = db.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
            _require(mode == "delete", "COMPARISON_JOURNAL_MODE")
            if not strict:
                page_size = db.execute("PRAGMA page_size").fetchone()[0]
                max_pages = COMPARISON_JOURNAL_MAX_BYTES // page_size
                _require(db.execute("PRAGMA page_count").fetchone()[0] < max_pages, COMPARISON_STORAGE_LIMIT)
                db.execute(f"PRAGMA max_page_count={max_pages}")
            db.execute("PRAGMA cache_spill=OFF")
            db.execute("PRAGMA temp_store=MEMORY")
            db.execute("PRAGMA synchronous=FULL")
        yield EvidenceJournalV1(db, stream, before_write=None if readonly else check_reserve, compact=strict)
    except (EvidenceIntegrityErrorV1, sqlite3.Error) as error:
        if not readonly and not strict and (str(error) == COMPARISON_STORAGE_LIMIT
                             or getattr(error, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL):
            try:
                check_reserve()
                limit.touch(exist_ok=True)
            except (OSError, EvidenceIntegrityErrorV1):
                _LOG.warning("evidence_provenance_comparison code=%s", COMPARISON_STORAGE_LIMIT)
        raise
    finally:
        db.close()


@contextmanager
def _legacy_reader(path: Path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.025)
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        yield db
    finally:
        db.close()


def legacy_market_pending_v1(journal: EvidenceJournalV1, path: Path) -> bool:
    with _legacy_reader(path) as db:
        high = db.execute("SELECT max(rowid) FROM fused_v1_snapshots").fetchone()[0] or 0
    return journal.state("legacy_rowid", 0) < high


def _compare_page(journal, legacy, table, payload_column, compare, when, *, cursor_key="legacy_rowid",
                  through=None, check_budget=None, limit=PAGE_ROWS, should_yield=None, excluded=()):
    with journal.transaction():
        cursor = journal.state(cursor_key, 0)
        high = legacy.execute(f"SELECT max(rowid) FROM {table}").fetchone()[0] or 0
        if through is not None:
            _require(cursor <= through <= high, "EVIDENCE_GRAPH_SOURCE_CUT")
            high = through
        rows = list(legacy.execute(
            f"SELECT rowid,snapshot_id,{payload_column} FROM {table} "
            "WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?", (cursor, high, limit),
        ))
        scanned = 0
        for row in rows:
            if should_yield is not None and should_yield():
                break
            if check_budget is not None:
                check_budget()
            scanned += 1
            cursor = row[0]
            if cursor in excluded:
                continue
            journal.db.execute("SAVEPOINT ep_v1_compare_row")
            try:
                compare(journal, row[1], row[2], when)
            except (ValueError, KeyError, TypeError, OverflowError) as error:
                journal.db.execute("ROLLBACK TO ep_v1_compare_row")
                code = str(error) if isinstance(error, EvidenceIntegrityErrorV1) else type(error).__name__
                journal.issue(row[1], code)
            finally:
                if journal.db.in_transaction:
                    journal.db.execute("RELEASE ep_v1_compare_row")
        journal.save(cursor_key, cursor)
    return {"rows": scanned, "cursor": cursor, "cut": high, "pending": cursor < high}


def _feature_scope(payload):
    return SourceKeyV1(payload["chain"], payload["network"], "token", payload["token_address"],
                       "m3m3", "acquired", payload["component_name"], 1)


def _feature_is_usable(payload):
    return payload["availability"] in {"AVAILABLE", "PARTIAL"} and not set(payload["reason_codes"]) & {
        "POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T",
    }


def publish_feature_final_v1(owner, snapshot, write: EvidenceWriteV1, journals=None):
    """Bind an explicitly supplied, verifiable acquisition graph to a shadow final."""
    payload = snapshot.to_dict()
    _require(_feature_is_usable(payload) and write.source == _feature_scope(payload)
             and write.schema.kind == EvidenceKindV1.PROJECTION, "FEATURE_FINAL_SCOPE")
    final = EvidenceFinalV1(
        snapshot.acquisition_id, snapshot.component_name, write.source,
        EvidenceTimeV1(snapshot.observed_at_utc, write.observed.basis),
        write.schema.digest(snapshot.normalized_feature_values),
        EvidenceTimeV1(snapshot.evaluated_at_utc, "acquisition"),
    )
    return owner.publish(write, final=final, journals=journals)


def publish_acquired_comparison_v1(
    path, snapshot, provenance: AcquiredProvenanceV1, encoded: bytes, *,
    rpc_inputs=(), strict=False,
    minimum_free_disk_bytes=DEFAULT_MINIMUM_FREE_DISK_BYTES,
):
    _require(0 < len(provenance.inputs) + len(rpc_inputs) <= MAX_INPUTS, "ACQUIRED_INPUT_COUNT")
    published = EvidenceTimeV1(snapshot.evaluated_at_utc, "acquisition_publication")
    with open_comparison_journal_v1(
        path, FEATURE_STREAM, strict=strict, minimum_free_disk_bytes=minimum_free_disk_bytes,
    ) as owner, owner.transaction():
        inputs = []
        source = _feature_scope(snapshot.to_dict())
        rpc_leaves = [(sample.operation, _rpc_write(source, sample, published), sample.deferred)
                      for sample in rpc_inputs]
        operands = [(role, leaf, False) for role, leaf in provenance.inputs] + rpc_leaves
        times = []
        for role, leaf, deferred in operands:
            write = replace(leaf, published=published)
            history = owner.resolve_read(write) if deferred else owner.publish(write)
            _require(history is not None, "FEATURE_OLDER_SOURCE")
            inputs.append(EvidenceEdgeV1(history.reference(role), leaf.source))
            times.append(history.observation.observed_at.at_utc)
        values = snapshot.normalized_feature_values
        selected_fields = provenance.reducer == ACQUIRED_FIELD_REDUCER
        if selected_fields:
            if min(times) != snapshot.observed_at_utc:
                owner.issue(snapshot.snapshot_id, "FEATURE_COMPARISON_MISMATCH")
                return None
            values = acquired_decision_values_v1(snapshot.source, values)
            if source.fact == "migration":
                values["episodes"] = json.loads(encoded)["data"]
        schema = EvidenceContentSchemaV1(
            EvidenceKindV1.PROJECTION, source.fact, source.fact_version, frozenset(values),
        )
        write = EvidenceWriteV1(
            source, snapshot.snapshot_id, schema, values,
            EvidenceTimeV1(min(times) if selected_fields else snapshot.observed_at_utc, "acquired_reducer"),
            published, encoded_payload=encoded, evaluated=owner.boundary(published),
            inputs=tuple(inputs), reducer=provenance.reducer, read_context=provenance.read_context,
        )
        if selected_fields:
            history = owner.publish(write)
            _require(history is not None, "ACQUIRED_HISTORY_UNAVAILABLE")
            final_id = canonical_digest([snapshot.acquisition_id, snapshot.component_name])
            prior = owner.entry("final", final_id)
            if prior is not None and prior.payload()["history"]["record_id"] != history.history_id:
                owner.issue(snapshot.snapshot_id, "ACQUIRED_READ_BINDING")
                return None
            owner.bind_final(EvidenceFinalV1(
                snapshot.acquisition_id, snapshot.component_name, source, history.observation.observed_at,
                schema.digest(values), published,
            ), history.history_id)
            return history
        return publish_feature_final_v1(owner, snapshot, write)


def _rpc_write(scope, sample, published):
    source = replace(scope, authority="solana_rpc", dataset="token_evidence", fact=sample.operation)
    return EvidenceWriteV1(
        source, sample.identity,
        EvidenceContentSchemaV1(EvidenceKindV1.STATE, source.fact, 1, frozenset(sample.content)),
        sample.content, EvidenceTimeV1(sample.observed_at_utc, "response_capture"), published,
        position=sample.slot, commitment=sample.commitment, encoded_payload=sample.encoded,
    )


def publish_solana_rpc_history_v1(
    path, scope: SourceKeyV1, values, samples, evaluated_at, *, plan_id, snapshot_id,
    minimum_free_disk_bytes=DEFAULT_MINIMUM_FREE_DISK_BYTES, strict=False,
):
    published = EvidenceTimeV1(evaluated_at, "acquisition_publication")
    _require(all(sample.observed_at_utc <= published.at_utc for sample in samples), "RPC_RESPONSE_AFTER_CUT")
    deferred = any(sample.deferred for sample in samples)
    with open_comparison_journal_v1(
        path, FEATURE_STREAM, strict=strict, minimum_free_disk_bytes=minimum_free_disk_bytes,
    ) as owner, owner.transaction():
        inputs = []
        for sample in samples:
            write = _rpc_write(scope, sample, published)
            history = owner.resolve_read(write) if deferred else owner.publish(write)
            if history is None and deferred and not sample.deferred:
                history = owner.resolve_equal_head(write)
            _require(history is not None, "RPC_UNAVAILABLE_SOURCE_VERSION")
            _require(history.available_at.time.at_utc <= published.at_utc, "RPC_SOURCE_AFTER_CUT")
            inputs.append(history)
        observed_at = min(row.observation.observed_at.at_utc for row in inputs)
        # Optional-provider fields and longitudinal reputation need their own input authorities.
        if values is None or (
            scope.fact == "developer" and values != solana_rpc_metrics_v1(
                scope.fact, {sample.operation: sample.content for sample in samples},
            )
        ):
            _require(not strict, "RPC_COMPONENT_REDUCER_UNAVAILABLE")
            return
        edges = tuple(EvidenceEdgeV1(row.reference(row.observation.source_key.fact), row.observation.source_key)
                      for row in inputs)
        content = {"values": values, "operand_digests": {
            edge.reference.role: edge.reference.expected_digest for edge in edges
        }}
        write = EvidenceWriteV1(
            scope, canonical_digest([RPC_OPERAND_REDUCER, [row.history_id for row in inputs]]),
            EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, scope.fact, 1, frozenset(content)), content,
            EvidenceTimeV1(observed_at, "rpc_reducer"), published,
            encoded_payload=canonical_json(content).encode("ascii"),
            evaluated=owner.boundary(published), inputs=edges, reducer=RPC_OPERAND_REDUCER,
        )
        history = owner.resolve_read(write) if deferred else owner.publish(write)
        _require(history is not None, "RPC_UNAVAILABLE_COMPONENT_VERSION")
        _require(history.available_at.time.at_utc <= published.at_utc, "RPC_COMPONENT_AFTER_CUT")
        final_id = canonical_digest([plan_id, scope.fact])
        if owner.entry("final", final_id) is None:
            owner.bind_final(EvidenceFinalV1(
                plan_id, scope.fact, scope, history.observation.observed_at,
                history.observation.content_digest, published,
            ), history.history_id)
        owner.bind_rpc_snapshot(snapshot_id, final_id, history, tuple(edge.reference for edge in edges), published)


def _bind_rpc_final(owner, payload, history_id, journals=None):
    source = _feature_scope(payload)
    history = owner.entry("history", history_id)
    _require(history is not None and history.payload()["sample"]["reducer"] == "solana_rpc/v1",
             "RPC_FINAL_HISTORY")
    values = acquired_decision_values_v1(payload["source"], payload["normalized_feature_values"])
    schema = EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, source.fact, 1, frozenset(values))
    owner.bind_final(EvidenceFinalV1(
        payload["acquisition_id"], source.fact, source, EvidenceTimeV1(payload["observed_at_utc"], "rpc_reducer"),
        schema.digest(values), EvidenceTimeV1(payload["evaluated_at_utc"], "acquisition"),
    ), history_id, journals)


def compare_feature_page_v1(
    path: Path, when: EvidenceTimeV1, journals, *, minimum_free_disk_bytes=DEFAULT_MINIMUM_FREE_DISK_BYTES, strict=False,
    through=None, check_budget=None, limit=PAGE_ROWS, should_yield=None,
) -> dict:
    def compare(owner, snapshot_id, raw, _when):
        if owner.entry("issue", snapshot_id) is not None:
            return
        payload = json.loads(raw)
        comparison_only = (
            payload["provider"] == "solana_rpc" and payload["availability"] in {"AVAILABLE", "PARTIAL"}
            and {"CACHE_HISTORY_UNAVAILABLE", "NOT_SAFE_FOR_DECISION_AT_T"} <= set(payload["reason_codes"])
        )
        if not _feature_is_usable(payload) and (strict or not comparison_only):
            return
        final_id = canonical_digest([payload["acquisition_id"], payload["component_name"]])
        final = owner.entry("final", final_id)
        references = [ref.removeprefix(RPC_HISTORY_REFERENCE) for ref in payload["raw_evidence_references"]
                      if ref.startswith(RPC_HISTORY_REFERENCE)]
        if final is None and len(references) == 1:
            _bind_rpc_final(owner, payload, references[0], journals)
            final = owner.entry("final", final_id)
        _require(final is not None, "FEATURE_LINEAGE_UNAVAILABLE")
        body = final.payload()
        source = SourceKeyV1(**body["source"])
        values = payload["normalized_feature_values"]
        history = owner.entry("history", body["history"]["record_id"])
        sample = None if history is None else history.payload()["sample"]
        if sample is not None and sample["reducer"] == RPC_OPERAND_REDUCER:
            binding = owner.entry("rpc_binding", snapshot_id)
            _require(binding is not None, RPC_OPERAND_BINDING)
            binding_body = owner.verify(binding, journals)
            _require(binding_body["final_id"] == final_id
                     and binding_body["evaluated_at_utc"] == canonical_utc(payload["evaluated_at_utc"]),
                     RPC_OPERAND_BINDING)
            content = owner._content(sample)
            values = acquired_decision_values_v1(payload["source"], values)
            schema = EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, source.fact, source.fact_version,
                                             frozenset(content))
            _require(source == _feature_scope(payload)
                     and schema.digest({**content, "values": values}) == body["content_digest"],
                     "FEATURE_COMPARISON_MISMATCH")
            return
        owner.verify(final, journals)
        if sample is not None and sample["reducer"] == ACQUIRED_FIELD_REDUCER:
            read_id = source_read_id_v1(source, snapshot_id)
            read = owner.entry("read", read_id) or history
            read_body = owner.verify(read, journals)
            _require(read_body["sample"]["identity"] == snapshot_id
                     and read_body["accepted"] == body["history"]["record_id"]
                     and read_body["sample"]["inputs"] == sample["inputs"], "ACQUIRED_READ_BINDING")
            values = acquired_decision_values_v1(payload["source"], values)
            if source.fact == "migration":
                values["episodes"] = owner._content(sample)["episodes"]
        if references:
            _require(references == [body["history"]["record_id"]], "RPC_FINAL_HISTORY")
            values = acquired_decision_values_v1(payload["source"], values)
        schema = EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, source.fact, source.fact_version, frozenset(values))
        _require((body["content_digest"], body["observed"]["at_utc"], source) == (
            schema.digest(values), canonical_utc(payload["observed_at_utc"]), _feature_scope(payload),
        ), "FEATURE_COMPARISON_MISMATCH")

    with open_comparison_journal_v1(
        path, FEATURE_STREAM, strict=strict, minimum_free_disk_bytes=minimum_free_disk_bytes,
    ) as journal, _legacy_reader(path) as legacy:
        # Revisit rows checked by the earlier value-only scan, in bounded pages.
        return _compare_page(journal, legacy, "feature_evidence_snapshot_v1", "payload_json", compare, when,
                             cursor_key="feature_binding_rowid", through=through, check_budget=check_budget,
                             limit=limit, should_yield=should_yield)


def _publish_market_selection(owner, write, *, exact_clock=False):
    history = owner.publish(write)
    if history is not None and (not exact_clock or history.observation.observed_at == write.observed):
        return history
    # A snapshot can pin an older version when the producer enumerates
    # anchors newest-first. Preserve that exact version without rewinding
    # the mutable field stream.
    identity = canonical_digest({"source": write.source.source_key, "read": write.identity})
    return owner.publish(replace(write, source=replace(write.source, dataset=f"historical_{identity}")))


def validated_market_field_v1(legacy, snapshot, fact, field, when, pool_column, pool_join, *, strict=False):
    identity = snapshot["identity"]
    identifier = field["source_identifier"]
    _require(identifier in _MARKET_SOURCES and field["source_observation_id"], "MARKET_LINEAGE_UNAVAILABLE")
    authority, dataset = _MARKET_SOURCES[identifier]
    cursor = legacy.cursor()
    cursor.row_factory = sqlite3.Row
    row = cursor.execute(f"""
        SELECT o.rowid,o.chain,o.address,o.source_identifier,o.captured_at_utc,o.ingested_at_utc,
               f.value_json,f.unit,f.source_path,f.observed_at,f.availability,f.derivation_version,
               o.observation_id,o.raw_hash,o.normalized_json,r.canonical_raw_json,{pool_column} AS pool_address
        FROM shadow_v1_observations o JOIN shadow_v1_feature_values f ON f.observation_id=o.observation_id
        LEFT JOIN shadow_v1_raw_evidence r ON r.raw_hash=o.raw_hash
        {pool_join}
        WHERE o.observation_id=? AND f.canonical_name=?
    """, (field["source_observation_id"], fact)).fetchone()
    _require(row is not None, "MARKET_SOURCE_MISSING")
    rowid, chain, address, source_id, captured, ingested, value, unit, path, observed, status, reducer = row[:12]
    _require((chain, address, source_id, path, status) == (
        identity["chain"], identity["address"], identifier, field["source_path"], "VALUE",
    ), "MARKET_SOURCE_SCOPE")
    source_time = EvidenceTimeV1(observed or captured, "normalized_source" if observed else "response_capture")
    _require(source_time.at_utc == canonical_utc(field["source_observed_at"])
             and source_time.at_utc <= canonical_utc(captured) <= canonical_utc(snapshot["time"]["fused_at_utc"])
             and canonical_utc(captured) <= canonical_utc(ingested) <= when.at_utc, "MARKET_SOURCE_TIME")
    time = snapshot["time"]
    if field.get("source_available_at") is not None:
        _require(canonical_utc(field["source_available_at"]) == canonical_utc(ingested), "MARKET_SOURCE_AVAILABILITY")
    if time.get("source_cutoff_utc") is not None:
        _require(canonical_utc(ingested) <= canonical_utc(time["source_cutoff_utc"]), "MARKET_SOURCE_CUTOFF")
    if time.get("source_highwater") is not None:
        _require(rowid <= time["source_highwater"], "MARKET_SOURCE_PREFIX")
    content = {"value": json.loads(value, parse_float=Decimal), "unit": unit or field["unit"]}
    if strict:
        raw = row["canonical_raw_json"]
        _require(raw is not None and sha256(raw.encode("utf-8")).hexdigest() == row["raw_hash"],
                 "MARKET_SOURCE_RAW_DIGEST")
        normalized = json.loads(row["normalized_json"], parse_float=Decimal)
        original = normalized["features"][fact]
        _require((original["value"], original["availability"], original["unit"], original["source_path"],
                  original["observed_at"], original["derivation_version"]) ==
                 (content["value"], status, unit, path, observed, reducer), "MARKET_SOURCE_NORMALIZED_FIELD")
    schema = EvidenceContentSchemaV1(EvidenceKindV1.STATE, fact, 1, frozenset(content))
    _require(schema.digest(content) == schema.digest({
        "value": field["value"], "unit": field["unit"],
    }), "MARKET_SOURCE_VALUE")
    scope = {}
    if authority == "gecko":
        stream = shadow_observation_stream_id_v1(row, json.loads(row["normalized_json"]))
        scope = {"pool": stream} if stream is not None else {"observation_id": row["observation_id"]}
        # Keep the token as the dependency scope and partition its field history by pool.
        dataset = f"{dataset}_{canonical_digest(scope)}"
    expected_digest = field.get("source_digest")
    if expected_digest is not None or scope:
        original = ObservationValue(json.loads(value), Availability.VALUE, unit, path, observed, reducer)
        digest = field_digest(original)
        _require(expected_digest is None or expected_digest == digest, "MARKET_SOURCE_FIELD_DIGEST")
    if expected_digest is not None:
        if reducer == GECKO_SWAP_COUNT_REDUCER:
            roles = ("buy_count_24h", "sell_count_24h")
            operands = field.get("source_operands", ())
            _require(tuple(item["field"] for item in operands) == roles, "MARKET_DERIVATION_ROLES")
            counts = []
            for item in operands:
                original = legacy.execute("""SELECT value_json,availability,unit,source_path,observed_at,derivation_version
                    FROM shadow_v1_feature_values WHERE observation_id=? AND canonical_name=?""",
                    (field["source_observation_id"], item["field"])).fetchone()
                _require(original is not None and original[1] == "VALUE", "MARKET_DERIVATION_INPUT")
                leaf_value = ObservationValue(json.loads(original[0]), *original[1:])
                _require(leaf_value.source_path == item["source_path"]
                         and canonical_utc(leaf_value.observed_at or captured) == canonical_utc(item["observed_at_utc"])
                         and field_digest(leaf_value) == item["digest"], "MARKET_DERIVATION_INPUT")
                counts.append(leaf_value.value)
            _require(sum(counts) == field["value"], "MARKET_DERIVATION_VALUE")
    if scope:
        content["field_version"] = {
            "digest": digest,
            "operands": [item["digest"] for item in field.get("source_operands", ())],
        }
        schema = EvidenceContentSchemaV1(EvidenceKindV1.STATE, fact, 1, frozenset(content))
    leaf = SourceKeyV1(chain, "mainnet", "token", address, authority, dataset, fact, 1)
    return EvidenceWriteV1(
        leaf, field["source_observation_id"], schema, content, source_time, when,
        encoded_payload=json.dumps({"value_json": value, "unit": unit, "path": path, **scope},
                                   separators=(",", ":"), sort_keys=True).encode("ascii"),
    ), bool(scope)


def _market_field(owner, legacy, snapshot_id, snapshot, fact, field, when, pool_column, pool_join):
    write, scoped = validated_market_field_v1(legacy, snapshot, fact, field, when, pool_column, pool_join)
    leaf, content = write.source, write.content
    source = _publish_market_selection(owner, write, exact_clock=scoped)
    _require(not scoped or source.observation.observed_at == write.observed, "MARKET_SOURCE_VERSION")
    selected = source.observation.source_key
    projection = replace(leaf, authority="m3m3", dataset=(
        f"fused_{selected.dataset}" if scoped or selected != leaf else "fused"
    ))
    return _publish_market_selection(owner, EvidenceWriteV1(
        projection, snapshot_id, EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, fact, 1, frozenset(content)),
        content, source.observation.observed_at, when, evaluated=owner.boundary(when),
        inputs=(EvidenceEdgeV1(source.reference("input"), selected),), reducer="copy/v1", deliver=True,
    ))


def _market_derived(owner, snapshot_id, fact, field, inputs, when):
    roles = DERIVED_OPERANDS[fact]
    _require(tuple(field.get("operands", ())) == roles and field.get("derivation_version") == DERIVATION_VERSION,
             "MARKET_DERIVATION_ROLES")
    _require(all(inputs.get(role) is not None for role in roles), "MARKET_DERIVATION_INPUT")
    operands = tuple(inputs[role].observation.source_key for role in roles)
    datasets = [operand.dataset for operand in operands]
    dataset = "fused" if all(item == "fused" for item in datasets) else f"fused_{canonical_digest(datasets)}"
    key = replace(operands[0], dataset=dataset, fact=fact)
    content = {"value": field["value"], "unit": field["unit"]}
    return _publish_market_selection(owner, EvidenceWriteV1(
        key, snapshot_id, EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, fact, 1, frozenset(content)), content,
        EvidenceTimeV1(field["source_observed_at"], "normalized_source"), when, evaluated=owner.boundary(when),
        inputs=tuple(EvidenceEdgeV1(inputs[role].reference(role), operand) for role, operand in zip(roles, operands)),
        reducer="core-feature-derivation/v1", deliver=True,
    ))


def compare_market_page_v1(
    connection, when: EvidenceTimeV1, *, minimum_free_disk_bytes=DEFAULT_MINIMUM_FREE_DISK_BYTES, strict=False,
    through=None, check_budget=None, limit=PAGE_ROWS, should_yield=None, excluded=(),
) -> dict:
    pool_column, pool_join = shadow_observation_pool_join_v1(connection)

    def compare(owner, snapshot_id, raw, at):
        snapshot = json.loads(raw, parse_float=Decimal)
        _require(snapshot["features"].keys() <= FEATURE_REGISTRY.keys(), "MARKET_FEATURE_SCHEMA")
        inputs = {}
        for fact, field in sorted(snapshot["features"].items(), key=lambda item: item[0] in DERIVED_OPERANDS):
            if field["availability"] != "VALUE":
                continue
            owner.db.execute("SAVEPOINT ep_v1_market_field")
            try:
                if fact in DERIVED_OPERANDS and field.get("operands"):
                    _market_derived(owner, snapshot_id, fact, field, inputs, at)
                elif fact not in DERIVED_OPERANDS:
                    inputs[fact] = _market_field(
                        owner, connection, snapshot_id, snapshot, fact, field, at, pool_column, pool_join,
                    )
            except (ValueError, KeyError, TypeError, OverflowError) as error:
                owner.db.execute("ROLLBACK TO ep_v1_market_field")
                code = str(error) if isinstance(error, EvidenceIntegrityErrorV1) else type(error).__name__
                owner.issue(f"{snapshot_id}:{fact}", code)
            finally:
                if owner.db.in_transaction:
                    owner.db.execute("RELEASE ep_v1_market_field")

    path = connection.execute("PRAGMA database_list").fetchone()[2]
    _require(bool(path), "MARKET_COMPARISON_REQUIRES_FILE")
    with open_comparison_journal_v1(
        Path(path), MARKET_STREAM, strict=strict, minimum_free_disk_bytes=minimum_free_disk_bytes,
    ) as owner:
        return _compare_page(owner, connection, "fused_v1_snapshots", "snapshot_json", compare, when,
                             through=through, check_budget=check_budget, limit=limit, should_yield=should_yield,
                             excluded=excluded)
