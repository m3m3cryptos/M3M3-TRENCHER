"""Transactional provenance journals with bounded producer and bridge proofs."""
from __future__ import annotations

from base64 import b64decode, b64encode
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from decimal import Decimal
from functools import cached_property, lru_cache
from hashlib import sha256
import json
import sqlite3
import zlib
from typing import Callable, Mapping

from m3m3.decision.evidence_provenance_contract_v1 import (
    EvidenceBoundaryV1, EvidenceContentSchemaV1, EvidenceHistoryV1, EvidenceInputReferenceV1,
    EvidenceKindV1, EvidenceObservationV1, EvidenceQuantityV1, EvidenceStreamPositionV1,
    EvidenceStreamV1, EvidenceTimeV1, SourceKeyV1, source_read_id_v1, state_read_is_older,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.ingestion.solana.token_evidence_v1 import solana_rpc_leaf_values_v1, solana_rpc_metrics_v1
from m3m3.capital_migration.engine import detect_migrations
from m3m3.dev_reputation.repository import summarize_reputation
from m3m3.storage.local_evidence_v1 import (
    lineage_metrics, migration_metrics, source_time_utc, stored_migration_payload, wallet_event_metrics,
    wallet_window_start,
)


FEATURE_STREAM = EvidenceStreamV1("feature", "history")
MARKET_STREAM = EvidenceStreamV1("market", "history")
GENESIS = "0" * 64
MAX_INPUTS = 16
PAGE_ROWS = 32
PAGE_LIMIT = 2
RPC_OPERAND_REDUCER = "solana_rpc_operands/v1"
RPC_OPERAND_BINDING = "RPC_OPERAND_BINDING"
ACQUIRED_FIELD_REDUCER = "acquired_fields/v1"

_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS ep_v1_entry(
        sequence INTEGER PRIMARY KEY, kind TEXT NOT NULL, record_id TEXT NOT NULL,
        source_key TEXT, read_id TEXT UNIQUE, body TEXT NOT NULL, previous TEXT NOT NULL,
        digest TEXT NOT NULL, UNIQUE(kind, record_id))""",
    "CREATE INDEX IF NOT EXISTS ep_v1_source ON ep_v1_entry(source_key, sequence)",
    """CREATE INDEX IF NOT EXISTS ep_v1_outbox ON ep_v1_entry(sequence)
        WHERE kind='receipt' AND json_extract(body, '$.trigger') IS NOT NULL""",
    """CREATE UNIQUE INDEX IF NOT EXISTS ep_v1_copy ON ep_v1_entry(json_extract(body, '$.copy.id'))
        WHERE kind='receipt' AND json_extract(body, '$.copy.id') IS NOT NULL""",
    """CREATE TABLE IF NOT EXISTS ep_v1_state(
        key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID""",
)


class EvidenceIntegrityErrorV1(ValueError):
    pass


def _require(condition, code: str) -> None:
    if not condition:
        raise EvidenceIntegrityErrorV1(code)


def _json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _body_index(kind: str, payload: dict) -> str:
    # Keep the existing SQLite expressions for the receipt outbox and copy lookup.
    indexed = {}
    if kind == "receipt":
        if payload["copy"] is not None:
            indexed["copy"] = {"id": payload["copy"]["id"]}
        if payload["trigger"] is not None:
            indexed["trigger"] = True
    return _json(indexed)


def _hash_bytes(value: bytes) -> str:
    return sha256(value).hexdigest()


def _cut(value: dict) -> EvidenceBoundaryV1:
    return EvidenceBoundaryV1(EvidenceTimeV1(**value["time"]), tuple(
        EvidenceStreamPositionV1(EvidenceStreamV1(**position["stream"]), position["sequence"])
        for position in value["prefix"]
    ))


def _ref(value: dict) -> EvidenceInputReferenceV1:
    return EvidenceInputReferenceV1(
        EvidenceStreamV1(**value["stream"]), value["record_id"], value["expected_digest"], value["role"],
    )


def _object(pairs):
    result = dict(pairs)
    if "$quantity" in result:
        _require(len(pairs) == 1, "MALFORMED_QUANTITY")
        return EvidenceQuantityV1(*result["$quantity"])
    _require(len(result) == len(pairs), "DUPLICATE_CONTENT_KEY")
    return result


def _local_operand_fields(fact, members, fields, token):
    if fact == "wallet_window":
        wallet, _ = wallet_event_metrics(members)
        if "migration_participation_count" in fields:
            wallet["migration_participation_count"] = 0
        return wallet, max(row["timestamp"] for row in members)
    if fact == "activity_window":
        return wallet_event_metrics(members)[1], max(row["timestamp"] for row in members)
    if fact == "lineage_links":
        return lineage_metrics(members), max(row["first_seen"] for row in members)
    if fact == "migration_participation":
        return {"migration_participation_count": sum(row["wallet_count"] for row in members)}, max(
            row["window_end"] for row in members
        )
    if fact == "migration_episodes":
        return migration_metrics(members), max(row["window_end"] for row in members)
    if fact == "migration_window":
        episodes = [row for row in detect_migrations(members, 900, 2, 0.01) if row["destination_token"] == token]
        return migration_metrics(episodes), source_time_utc(max(row["window_end"] for row in episodes) + "Z")
    chain, address = members[0]["chain"], members[0]["address"]
    if fact == "creator_link":
        _require(len(members) == 1 and members[0]["token"] == token and members[0]["role"] == "creator",
                 "CREATOR_LINK_SCOPE")
        metrics = (summarize_reputation(chain, address, []) if "token_count" in fields
                   else {"chain": chain, "address": address})
        return metrics, source_time_utc(members[0]["first_seen"])
    _require(fact == "developer_cohort" and all(
        row["chain"] == chain and row["address"] == address and row["token"] != token for row in members
    ), "DEVELOPER_COHORT_SCOPE")
    labels = [row["label"] for row in members if row["label"] is not None]
    metrics = summarize_reputation(chain, address, [
        row["label"]["outcome"] if row["label"] else "UNKNOWN" for row in members
    ])
    if "reputation_coverage" in fields:
        metrics["reputation_coverage"] = metrics["labeled_count"] / metrics["token_count"]
    clock = max(source_time_utc(when) for when in (
        [row["first_seen"] for row in members] + [label["labeled_at"] for label in labels]
    ))
    return metrics, clock


_LOCAL_MEMBER_TABLE = {
    "wallet_window": ("wallet_events", "timestamp", "wallet_after"),
    "activity_window": ("wallet_events", "timestamp", "wallet_after"),
    "migration_window": ("wallet_events", "timestamp", "migration_after"),
    "migration_participation": ("capital_migrations", "window_end", None),
    "migration_episodes": ("capital_migrations", "window_end", None),
    "lineage_links": ("wallet_relations", "first_seen", None),
    "creator_link": ("dev_tokens", "first_seen", None),
    "developer_cohort": ("dev_tokens", "first_seen", None),
}


def _verify_local_prefix(fact, members, context, evaluated):
    _require(context is not None and context["cutoff"] <= evaluated, "LOCAL_READ_BOUNDARY")
    table, clock, window = _LOCAL_MEMBER_TABLE[fact]
    prefix = context["prefix"]
    cutoff = context["cutoff"]
    high = prefix.get(table, 0)
    lower = context["windows"].get(window)
    _require(window is None or lower is not None, "MISSING_LOCAL_WINDOW")
    if window == "wallet_after":
        boundary = context.get("wallet_evaluated_at", cutoff) if fact == "wallet_window" else cutoff
        _require(cutoff <= boundary <= evaluated and lower == wallet_window_start(boundary), "LOCAL_WALLET_WINDOW")
    ids = set()
    for row in members:
        row_id = int(row["id"])
        _require(0 < row_id <= high and row_id not in ids and (lower is None or lower < row[clock])
                 and row[clock] <= cutoff, "LOCAL_MEMBER_AFTER_CUT")
        ids.add(row_id)
        if row.get("available_at") is not None:
            _require(row[clock] <= row["available_at"] <= cutoff, "LOCAL_MEMBER_AFTER_CUT")
        label = row.get("label")
        if label is not None:
            _require(0 < label["id"] <= prefix.get("dev_outcome_versions", 0)
                     and source_time_utc(label["labeled_at"]) <= label["available_at"] <= cutoff,
                     "LOCAL_LABEL_AFTER_CUT")
    if fact == "migration_window":
        _require(len(members) <= context["windows"].get("migration_limit", 0) == 5000, "LOCAL_WINDOW_LIMIT")


@dataclass(frozen=True)
class EvidenceEdgeV1:
    reference: EvidenceInputReferenceV1
    source: SourceKeyV1


@dataclass(frozen=True)
class EvidenceWriteV1:
    source: SourceKeyV1
    identity: str
    schema: EvidenceContentSchemaV1
    content: Mapping[str, object]
    observed: EvidenceTimeV1
    published: EvidenceTimeV1
    position: int | None = None
    commitment: str | None = None
    encoded_payload: bytes | None = None
    evaluated: EvidenceBoundaryV1 | None = None
    inputs: tuple[EvidenceEdgeV1, ...] = ()
    reducer: str | None = None
    deliver: bool = False
    read_context: Mapping[str, object] | None = None

    def sample(self) -> dict:
        _require((self.source.fact, self.source.fact_version) == (
            self.schema.fact, self.schema.fact_version,
        ), "CONTENT_SCHEMA_SCOPE")
        _require(len(self.inputs) <= MAX_INPUTS, "TOO_MANY_INPUTS")
        event = self.identity if self.schema.kind == EvidenceKindV1.EVENT else None
        return {
            "source": asdict(self.source), "identity": self.identity,
            "canonical": self.schema.encode(self.content, event_id=event).decode("ascii"),
            "kind": self.schema.kind, "observed": asdict(self.observed),
            "position": self.position, "commitment": self.commitment,
            "encoded": None if self.encoded_payload is None else b64encode(self.encoded_payload).decode("ascii"),
            "inputs": [asdict(edge) for edge in self.inputs], "reducer": self.reducer, "deliver": self.deliver,
            **({"read_context": dict(self.read_context)} if self.read_context is not None else {}),
        }


@dataclass(frozen=True)
class EvidenceFinalV1:
    plan_id: str
    component: str
    source: SourceKeyV1
    observed: EvidenceTimeV1
    content_digest: str
    evaluated: EvidenceBoundaryV1 | EvidenceTimeV1


@dataclass(frozen=True)
class EvidenceEntryV1:
    sequence: int
    kind: str
    record_id: str
    source_key: str | None
    read_id: str | None
    body: str
    previous: str
    digest: str
    packed_body: bytes | None = None

    @cached_property
    def canonical_body(self) -> str:
        if self.packed_body is None:
            return self.body
        try:
            inflater = zlib.decompressobj()
            body = inflater.decompress(self.packed_body).decode("ascii")
        except (TypeError, ValueError, zlib.error) as error:
            raise EvidenceIntegrityErrorV1("JOURNAL_PACKED_BODY") from error
        _require(inflater.eof and not inflater.unused_data, "JOURNAL_PACKED_BODY")
        return body

    def payload(self) -> dict:
        body = self.canonical_body
        _require(self.digest == canonical_digest({
            "sequence": self.sequence, "kind": self.kind, "record_id": self.record_id,
            "source_key": self.source_key, "read_id": self.read_id, "body": body,
            "previous": self.previous,
        }), "JOURNAL_ENTRY_DIGEST")
        payload = json.loads(body)
        if self.packed_body is not None:
            _require(self.body == _body_index(self.kind, payload), "JOURNAL_BODY_INDEX")
        return payload


@dataclass(frozen=True)
class EvidenceHeadV1:
    sequence: int = 0
    digest: str = GENESIS


class EvidenceJournalV1:
    """The transaction belongs to the caller's existing writer connection."""

    def __init__(
        self, connection: sqlite3.Connection, stream: EvidenceStreamV1, *,
        before_write: Callable[[], None] | None = None, compact: bool = False,
    ):
        self.db = connection
        self.stream = stream
        self._before_write = before_write
        self._compact = compact
        self._verify_cached = None

    @contextmanager
    def transaction(self):
        _require(not self.db.in_transaction, "COMPARISON_REQUIRES_OWN_TRANSACTION")
        if self._before_write is not None:
            self._before_write()
        timeout = self.db.execute("PRAGMA busy_timeout").fetchone()[0]
        self.db.execute("PRAGMA busy_timeout=25")
        try:
            self.db.execute("BEGIN IMMEDIATE")
            for sql in _SCHEMA:
                self.db.execute(sql)
            if self._compact:
                if not self.db.execute(
                    "SELECT 1 FROM pragma_table_info('ep_v1_entry') WHERE name='packed_body'",
                ).fetchone():
                    self.db.execute("ALTER TABLE ep_v1_entry ADD COLUMN packed_body BLOB")
                self.db.execute(
                    "INSERT OR IGNORE INTO ep_v1_state VALUES('journal_format', ?)", (_json("packed-zlib/v1"),),
                )
            name = asdict(self.stream)
            existing = self.state("owner", name)
            _require(existing == name, "WRONG_JOURNAL_OWNER")
            self.db.execute("INSERT OR IGNORE INTO ep_v1_state VALUES('owner', ?)", (_json(name),))
            yield
            if self._before_write is not None:
                self._before_write()
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        finally:
            self.db.execute(f"PRAGMA busy_timeout={timeout}")

    def state(self, key: str, default=None):
        row = self.db.execute("SELECT value FROM ep_v1_state WHERE key=?", (key,)).fetchone()
        return default if row is None else json.loads(row[0])

    def save(self, key: str, value) -> None:
        _require(self.db.in_transaction, "WRITER_TRANSACTION_REQUIRED")
        self.db.execute("INSERT OR REPLACE INTO ep_v1_state VALUES(?,?)", (key, _json(value)))

    def _get(self, sql: str, args: tuple) -> EvidenceEntryV1 | None:
        row = self.db.execute("SELECT * FROM ep_v1_entry WHERE " + sql, args).fetchone()
        return None if row is None else EvidenceEntryV1(*row)

    def at(self, sequence: int) -> EvidenceEntryV1 | None:
        return self._get("sequence=?", (sequence,))

    def entry(self, kind: str, record_id: str) -> EvidenceEntryV1 | None:
        return self._get("kind=? AND record_id=?", (kind, record_id))

    def page(self, after: int, through: int, *, limit=PAGE_ROWS) -> list[EvidenceEntryV1]:
        return [EvidenceEntryV1(*row) for row in self.db.execute(
            "SELECT * FROM ep_v1_entry WHERE sequence>? AND sequence<=? ORDER BY sequence LIMIT ?",
            (after, through, limit),
        )]

    def head(self) -> EvidenceHeadV1:
        _require(self.state("owner") == asdict(self.stream), "WRONG_JOURNAL_OWNER")
        head = EvidenceHeadV1(**self.state("head", {}))
        tail = self.db.execute("SELECT sequence, digest FROM ep_v1_entry ORDER BY sequence DESC LIMIT 1").fetchone()
        _require((head.sequence, head.digest) == (
            (0, GENESIS) if tail is None else tuple(tail)
        ), "JOURNAL_HEAD")
        return head

    def anchor(self, head: EvidenceHeadV1) -> None:
        if head.sequence:
            row = self.at(head.sequence)
            _require(row is not None and row.digest == head.digest, "JOURNAL_ANCHOR")
            row.payload()
        else:
            _require(head.digest == GENESIS, "JOURNAL_GENESIS")

    def _append(self, kind: str, record_id: str, body: dict, *, source_key=None, read_id=None) -> EvidenceEntryV1:
        head = self.head()
        self.anchor(head)
        row = self._insert_after(head, kind, record_id, body, source_key=source_key, read_id=read_id)
        self.save("head", asdict(EvidenceHeadV1(row.sequence, row.digest)))
        return row

    def _insert_after(self, head, kind, record_id, body, *, source_key=None, read_id=None):
        _require(self.db.in_transaction, "WRITER_TRANSACTION_REQUIRED")
        value = dict(sequence=head.sequence + 1, kind=kind, record_id=record_id, source_key=source_key,
                     read_id=read_id, body=_json(body), previous=head.digest)
        digest = canonical_digest(value)
        packed = None
        if self._compact and len(value["body"]) >= 768:
            blob = zlib.compress(value["body"].encode("ascii"), level=1)
            indexed = _body_index(kind, body)
            if len(blob) + len(indexed) < len(value["body"]):
                packed = blob
                value["body"] = indexed
        args = (*value.values(), digest)
        columns = "sequence,kind,record_id,source_key,read_id,body,previous,digest"
        if packed is None:
            self.db.execute(f"INSERT INTO ep_v1_entry({columns}) VALUES(?,?,?,?,?,?,?,?)", args)
        else:
            self.db.execute(f"INSERT INTO ep_v1_entry({columns},packed_body) VALUES(?,?,?,?,?,?,?,?,?)", (*args, packed))
        return EvidenceEntryV1(**value, digest=digest, packed_body=packed)

    def boundary(self, time: EvidenceTimeV1) -> EvidenceBoundaryV1:
        return EvidenceBoundaryV1(time, (EvidenceStreamPositionV1(self.stream, self.head().sequence),))

    def _resolve(self, ref: EvidenceInputReferenceV1, scope: SourceKeyV1, cut: EvidenceBoundaryV1,
                 before: int, journals: Mapping[EvidenceStreamV1, EvidenceJournalV1]) -> tuple[dict, dict]:
        _require(len(ref.record_id) == 64 and all(c in "0123456789abcdef" for c in ref.record_id),
                 "DEPENDENCY_ID_FORMAT")
        owner = self if ref.stream == self.stream else journals.get(ref.stream)
        _require(owner is not None, "DEPENDENCY_STORE_MISSING")
        _require(owner.stream == ref.stream, "DEPENDENCY_STREAM")
        if owner is not self:
            _require(not owner.db.in_transaction or owner.db.execute("PRAGMA query_only").fetchone()[0],
                     "DEPENDENCY_UNCOMMITTED_STORE")
        entry = owner.entry("history", ref.record_id)
        _require(entry is not None, "DEPENDENCY_MISSING")
        highs = {p.stream: p.sequence for p in cut.prefix}
        high = highs.get(ref.stream, 0)
        _require(high <= (before - 1 if owner is self else owner.head().sequence), "DEPENDENCY_UNFROZEN_PREFIX")
        _require(entry.sequence <= high and (
            owner is not self or entry.sequence < before
        ), "DEPENDENCY_AFTER_PREFIX")
        body = entry.payload()
        sample = body["sample"]
        history, content = owner._history_and_content(entry, body)
        _require(history.observation.source_key == scope, "DEPENDENCY_SCOPE")
        _require(history.observation.content_digest == ref.expected_digest, "DEPENDENCY_DIGEST")
        _require(history.available_at.time.at_utc <= cut.time.at_utc, "DEPENDENCY_AFTER_TIME")
        return sample, content

    @staticmethod
    def _content(sample: dict) -> dict:
        envelope = json.loads(sample["canonical"], parse_int=Decimal, parse_float=Decimal, object_pairs_hook=_object)
        content = envelope["content"]
        source = sample["source"]
        kind = EvidenceKindV1(sample["kind"])
        schema = EvidenceContentSchemaV1(kind, source["fact"], source["fact_version"], frozenset(content))
        event = sample["identity"] if kind == EvidenceKindV1.EVENT else None
        _require(schema.encode(content, event_id=event).decode("ascii") == sample["canonical"], "CANONICAL_CONTENT")
        if (source["authority"], source["dataset"]) == ("solana_rpc", "token_evidence"):
            _require(sample["encoded"] is not None and sample["commitment"] == "confirmed", "RPC_LEAF_METADATA")
            excerpt = json.loads(b64decode(sample["encoded"], validate=True), object_pairs_hook=_object)
            _require(
                schema.encode(solana_rpc_leaf_values_v1(source["fact"], excerpt)).decode("ascii") == sample["canonical"],
                "RPC_LEAF_CONTENT",
            )
        if source["authority"] == "local" and source["dataset"] in {"intelligence", "developer_memory"}:
            members, fields = content["members"], content["fields"]
            aliases = {"sol": "solana", "eth": "ethereum", "evm": "ethereum"}
            _require(bool(members) and all(
                aliases.get(row["chain"].lower(), row["chain"].lower()) == source["chain"] for row in members
            ), "LOCAL_MEMBER_SCOPE")
            fact = source["fact"]
            if fact in {"wallet_window", "activity_window", "lineage_links"}:
                _require(all(row["token"] == source["entity_id"] for row in members), "LOCAL_MEMBER_SCOPE")
            if fact in {"migration_participation", "migration_episodes"}:
                _require(all(row["destination_token"] == source["entity_id"] for row in members), "LOCAL_MEMBER_SCOPE")
            verified, observed = _local_operand_fields(source["fact"], members, fields, source["entity_id"])
            _require(verified.keys() == fields.keys() and schema.encode(
                {"members": members, "fields": verified}, event_id=event,
            ).decode("ascii") == sample["canonical"] and observed == sample["observed"]["at_utc"],
                "LOCAL_REDUCER_CONTENT")
        if source["authority"] == "gmgn" and source["dataset"] == "token_info" and "value" in content \
                and sample["kind"] == EvidenceKindV1.EVENT:
            raw = json.loads(b64decode(sample["encoded"], validate=True), parse_float=Decimal, object_pairs_hook=_object)
            observed = sample["observed"]["at_utc"]
            captured = raw.pop("captured_at")
            _require(raw == content and observed <= captured and (
                observed == content["relation"]["observed_at"] if "relation" in content else observed == captured
            ), "GMGN_FIELD_CONTENT")
        if sample["reducer"] in {"solana_rpc/v1", RPC_OPERAND_REDUCER}:
            _require(sample["encoded"] is not None, "RPC_PROJECTION_BYTES")
            encoded = json.loads(b64decode(sample["encoded"], validate=True), parse_float=Decimal,
                                 object_pairs_hook=_object)
            _require(schema.encode(encoded).decode("ascii") == sample["canonical"], "RPC_PROJECTION_BYTES")
        return content

    def _inputs(self, sample: dict, source: SourceKeyV1, cut: EvidenceBoundaryV1 | None, sequence: int,
                journals: Mapping[EvidenceStreamV1, EvidenceJournalV1]) -> tuple[EvidenceInputReferenceV1, ...]:
        bindings = sample["inputs"]
        _require(len(bindings) <= MAX_INPUTS, "TOO_MANY_INPUTS")
        if sample["reducer"] is None:
            _require(not bindings and sample["kind"] != EvidenceKindV1.PROJECTION, "PROJECTION_INPUTS_REQUIRED")
            return ()
        _require(bool(bindings) and cut is not None, "PROJECTION_INPUTS_REQUIRED")
        values = {}
        refs = []
        observed_times = []
        acquired = sample["reducer"] == ACQUIRED_FIELD_REDUCER
        rpc = {}
        local = {}
        optional = {}
        episodes = None
        for edge in bindings:
            ref = _ref(edge["reference"])
            expected = SourceKeyV1(**edge["source"])
            _require(ref.role not in values, "DUPLICATE_DEPENDENCY_ROLE")
            _require(sample["reducer"] != "fields/v1" or expected.fact == ref.role, "DEPENDENCY_ROLE")
            _require((source.chain, source.network, source.entity_scope, source.entity_id) == (
                expected.chain, expected.network, expected.entity_scope, expected.entity_id,
            ), "DEPENDENCY_SCOPE")
            parent, values[ref.role] = self._resolve(ref, expected, cut, sequence, journals)
            if acquired:
                _require(expected.fact == ref.role, "DEPENDENCY_ROLE")
                value = values[ref.role]
                if expected.authority == "solana_rpc":
                    _require(expected.dataset == "token_evidence", "DEPENDENCY_ROLE")
                    rpc[ref.role] = value
                elif expected.authority == "local":
                    context = sample.get("read_context")
                    _require(context is not None and expected.dataset == context["store"], "DEPENDENCY_ROLE")
                    _verify_local_prefix(expected.fact, value["members"], context, cut.time.at_utc)
                    _require(all(key not in local or local[key] == field for key, field in value["fields"].items()),
                             "LOCAL_FIELD_DISAGREEMENT")
                    local.update(value["fields"])
                    if expected.fact == "migration_episodes":
                        episodes = stored_migration_payload(value["members"])
                    elif expected.fact == "migration_window":
                        episodes = [row for row in detect_migrations(value["members"], 900, 2, 0.01)
                                    if row["destination_token"] == source.entity_id]
                else:
                    _require(expected.authority == "gmgn" and expected.dataset == "token_info"
                             and value["value"] is not None, "DEPENDENCY_ROLE")
                    optional[ref.role] = value["value"]
            observed_times.append(EvidenceTimeV1(**parent["observed"]).at_utc)
            refs.append(ref)
        _require(EvidenceTimeV1(**sample["observed"]).at_utc == min(observed_times), "REDUCER_OBSERVATION")
        if sample["reducer"] == "copy/v1":
            _require(set(values) == {"input"}, "DEPENDENCY_ROLE")
            reduced = values["input"]
        elif sample["reducer"] == "fields/v1":
            _require(all("value" in value for value in values.values()), "DEPENDENCY_ROLE")
            reduced = {role: value["value"] for role, value in values.items()}
        elif sample["reducer"] == "core-feature-derivation/v1":
            from m3m3.data_contract.observation import ObservationValue, derive_core_features
            from m3m3.fusion.v1 import DERIVED_OPERANDS

            _require(set(values) == set(DERIVED_OPERANDS.get(source.fact, ())), "DEPENDENCY_ROLE")
            _require(all(edge["source"]["fact"] == ref.role for edge, ref in zip(bindings, refs)), "DEPENDENCY_ROLE")
            operands = {role: ObservationValue.observed(float(value["value"]), unit=value["unit"],
                                                        source_path=role, observed_at=None)
                        for role, value in values.items()}
            result = derive_core_features(operands)[source.fact]
            reduced = {"value": result.value, "unit": result.unit}
        elif sample["reducer"] in {"solana_rpc/v1", RPC_OPERAND_REDUCER}:
            _require(all(edge["source"]["fact"] == ref.role and edge["source"]["authority"] == "solana_rpc"
                         and edge["source"]["dataset"] == "token_evidence" for edge, ref in zip(bindings, refs)),
                     "DEPENDENCY_ROLE")
            reduced = solana_rpc_metrics_v1(source.fact, values)
            if sample["reducer"] == RPC_OPERAND_REDUCER:
                reduced = {"values": reduced, "operand_digests": {ref.role: ref.expected_digest for ref in refs}}
        elif acquired:
            reduced = solana_rpc_metrics_v1(source.fact, rpc) if rpc else {}
            _require(not rpc or source.fact == "developer" or not local, "LOCAL_RPC_UNSUPPORTED_JOIN")
            if rpc and local:
                _require(reduced["address"] == local["address"], "DEVELOPER_COHORT_SCOPE")
            context = sample.get("read_context") or {}
            if "empty_cohort_chain" in context:
                _require(rpc and source.fact == "developer" and not local
                         and context["cutoff"] <= cut.time.at_utc, "EMPTY_COHORT_SCOPE")
                reduced.update(summarize_reputation(context["empty_cohort_chain"], reduced["address"], []))
            reduced.update(local)
            _require(all(reduced.get(key) is None for key in optional), "OPTIONAL_OVERWRITES_PRIMARY")
            reduced.update(optional)
            if episodes is not None:
                reduced["episodes"] = sorted(episodes, key=_json)
        else:
            raise EvidenceIntegrityErrorV1("UNKNOWN_REDUCER")
        schema = EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, source.fact, source.fact_version, frozenset(reduced))
        _require(schema.encode(reduced).decode("ascii") == sample["canonical"], "REDUCER_CONTENT")
        return tuple(refs)

    def _history(self, entry: EvidenceEntryV1, body: dict) -> EvidenceHistoryV1:
        return self._history_and_content(entry, body)[0]

    def _history_and_content(self, entry: EvidenceEntryV1, body: dict) -> tuple[EvidenceHistoryV1, dict]:
        sample = body["sample"]
        source = SourceKeyV1(**sample["source"])
        _require(asdict(source) == sample["source"], "SOURCE_SCOPE_ENCODING")
        content = self._content(sample)
        observation = EvidenceObservationV1(
            source, sample["identity"], _hash_bytes(sample["canonical"].encode("ascii")),
            EvidenceTimeV1(**sample["observed"]), body["predecessor_observation"],
            sample["position"], sample["commitment"],
        )
        history = EvidenceHistoryV1(
            self.stream, observation,
            EvidenceBoundaryV1(EvidenceTimeV1(**body["published"]), (
                EvidenceStreamPositionV1(self.stream, entry.sequence),
            )),
            evaluated_at=None if body["evaluated"] is None else _cut(body["evaluated"]),
            predecessor_id=body["predecessor"],
            inputs=tuple(_ref(edge["reference"]) for edge in sample["inputs"]),
            encoded_payload_digest=None if sample["encoded"] is None else _hash_bytes(b64decode(
                sample["encoded"], validate=True,
            )),
        )
        if entry.kind == "history":
            _require(entry.record_id == history.history_id, "HISTORY_ID_DIGEST")
        return history, content

    def _prepare(self, body: dict, sequence: int, journals) -> tuple[str, str, dict, EvidenceHistoryV1]:
        sample = body["sample"]
        source = SourceKeyV1(**sample["source"])
        inputs = self._inputs(sample, source, None if body["evaluated"] is None else _cut(body["evaluated"]),
                              sequence, journals)
        prior = self._get("source_key=? AND sequence<? ORDER BY sequence DESC LIMIT 1", (source.source_key, sequence))
        state = {} if prior is None else prior.payload()
        previous_id = state.get("accepted")
        previous = None if previous_id is None else self.entry("history", previous_id)
        _require(previous_id is None or previous is not None and previous.sequence < sequence, "PREDECESSOR_MISSING")
        predecessor = None if previous is None else self._history(previous, previous.payload())
        _require(predecessor is None or predecessor.observation.source_key == source, "PREDECESSOR_SCOPE")
        observed = EvidenceTimeV1(**sample["observed"]).at_utc
        old_order = state.get("order")
        order = [sample["position"], observed, observed, sample["position"] is not None]
        result = "accepted"
        if prior is not None:
            _require(state["sample"]["kind"] == sample["kind"], "SOURCE_KIND_CHANGED")
        if predecessor is not None and sample["kind"] != EvidenceKindV1.EVENT:
            # Heads advance in (effective slot, observation time, journal
            # sequence) order. An absent slot inherits the watermark. The
            # observation clock excludes delayed reads, even at a higher slot.
            slot = sample["position"]
            slot_watermark = old_order[0]
            older = state_read_is_older(
                observed, slot, observed if sample["reducer"] == ACQUIRED_FIELD_REDUCER else old_order[2], slot_watermark,
            )
            if older:
                result = "older"
                order = old_order
            else:
                if order[0] is None:
                    order[:2] = old_order[:2]
                order[2] = max(observed, old_order[2])
                if (predecessor.observation.content_digest == _hash_bytes(sample["canonical"].encode("ascii"))
                        and predecessor.inputs == inputs):
                    result = "equal"
        body = {**body, "predecessor": previous_id, "predecessor_observation": (
            None if predecessor is None else predecessor.observation.observation_id
        ), "order": order, "result": result}
        read_id = source_read_id_v1(source, sample["identity"])
        draft = EvidenceEntryV1(sequence, "read", read_id, source.source_key, read_id, "", "", "")
        history = self._history(draft, body)
        accepted = history.history_id if result == "accepted" else previous_id
        return result, read_id, {**body, "accepted": accepted}, history

    def publish(self, write: EvidenceWriteV1, *, final: EvidenceFinalV1 | None = None,
                journals: Mapping[EvidenceStreamV1, EvidenceJournalV1] | None = None) -> EvidenceHistoryV1 | None:
        """Append inside an owner transaction. Any failed validation aborts it."""
        journals = journals or {}
        _require(self.db.in_transaction, "WRITER_TRANSACTION_REQUIRED")
        sample = write.sample()
        read_id = source_read_id_v1(write.source, write.identity)
        prior = self._get("read_id=?", (read_id,))
        if prior is not None:
            body = prior.payload()
            _require(body["sample"] == sample, "READ_IDENTITY_CONFLICT")
            result = body["result"]
            accepted = body["accepted"]
        else:
            body = {"sample": sample, "published": asdict(write.published),
                    "evaluated": None if write.evaluated is None else asdict(write.evaluated)}
            result, _, body, _ = self._prepare(body, self.head().sequence + 1, journals)
            accepted = body["accepted"]
            kind = "history" if result == "accepted" else "read"
            self._append(kind, accepted if kind == "history" else read_id, body,
                         source_key=write.source.source_key, read_id=read_id)
        if result == "older":
            _require(final is None, "FINAL_FROM_OLDER_SAMPLE")
            return None
        row = self.entry("history", accepted)
        _require(row is not None, "ACCEPTED_HISTORY_MISSING")
        history = self._history(row, row.payload())
        if final is not None:
            self.bind_final(final, history.history_id, journals)
        return history

    def resolve_read(self, write: EvidenceWriteV1) -> EvidenceHistoryV1 | None:
        prior = self._get("read_id=?", (source_read_id_v1(write.source, write.identity),))
        if prior is None:
            return None
        body = prior.payload()
        _require(body["sample"] == write.sample(), "READ_IDENTITY_CONFLICT")
        if body["result"] == "older":
            return None
        row = self.entry("history", body["accepted"])
        _require(row is not None, "ACCEPTED_HISTORY_MISSING")
        return self._history(row, row.payload())

    def resolve_equal_head(self, write: EvidenceWriteV1) -> EvidenceHistoryV1 | None:
        """Resolve a validated read without advancing history during a deferral."""
        sample = write.sample()
        result, _, body, _ = self._prepare({
            "sample": sample, "published": asdict(write.published),
            "evaluated": None if write.evaluated is None else asdict(write.evaluated),
        }, self.head().sequence + 1, {})
        if result != "equal":
            return None
        row = self.entry("history", body["accepted"])
        _require(row is not None, "ACCEPTED_HISTORY_MISSING")
        return self._history(row, row.payload())

    def bind_final(self, final: EvidenceFinalV1, history_id: str, journals=None):
        journals = journals or {}
        ref = EvidenceInputReferenceV1(self.stream, history_id, final.content_digest, "final")
        evaluated = self.boundary(final.evaluated) if isinstance(final.evaluated, EvidenceTimeV1) else final.evaluated
        body = {**asdict(final), "evaluated": asdict(evaluated), "history": asdict(ref)}
        final_id = canonical_digest([final.plan_id, final.component])
        previous = self.entry("final", final_id)
        if previous is None:
            self._verify_final(body, self.head().sequence + 1, journals)
            self._append("final", final_id, body)
        else:
            stored = previous.payload()
            _require(_json({**body, "evaluated": stored["evaluated"]}) == previous.canonical_body,
                     "FINAL_IDENTITY_CONFLICT")
            self._verify_final(stored, previous.sequence, journals)

    def _verify_final(self, body, sequence, journals):
        source = SourceKeyV1(**body["source"])
        ref = _ref(body["history"])
        _require(bool(body["plan_id"]) and body["component"] == source.fact and ref.role == "final"
                 and ref.expected_digest == body["content_digest"], "FINAL_BINDING")
        sample, _ = self._resolve(ref, source, _cut(body["evaluated"]), sequence, journals)
        _require(sample["kind"] == EvidenceKindV1.PROJECTION and sample["observed"] == body["observed"],
                 "FINAL_OBSERVATION")

    def bind_rpc_snapshot(self, snapshot_id: str, final_id: str, history: EvidenceHistoryV1,
                          inputs: tuple[EvidenceInputReferenceV1, ...], published: EvidenceTimeV1) -> None:
        """Keep the RPC graph checked for this exact legacy snapshot."""
        body = {"final_id": final_id, "history": asdict(history.reference("final")),
                "inputs": [asdict(ref) for ref in inputs], "evaluated_at_utc": published.at_utc}
        prior = self.entry("rpc_binding", snapshot_id)
        try:
            _require(prior is None or prior.payload() == body, RPC_OPERAND_BINDING)
            self._verify_rpc_binding(body, self.head().sequence + 1, {})
        except EvidenceIntegrityErrorV1:
            # A retry may consume a different graph after the immutable final
            # was committed. Preserve the gap along with the retry's reads.
            self.issue(snapshot_id, RPC_OPERAND_BINDING)
            return
        if prior is None:
            self._append("rpc_binding", snapshot_id, body)

    def _verify_rpc_binding(self, body, sequence, journals):
        final = self.entry("final", body["final_id"])
        _require(self.stream == FEATURE_STREAM and final is not None and final.sequence < sequence,
                 RPC_OPERAND_BINDING)
        final_body = self.verify(final, journals)
        _require(final_body["history"] == body["history"]
                 and final_body["evaluated"]["time"]["at_utc"] <= body["evaluated_at_utc"], RPC_OPERAND_BINDING)
        projection = self.entry("history", body["history"]["record_id"])
        sample = projection.payload()["sample"]
        _require(sample["reducer"] == RPC_OPERAND_REDUCER
                 and [edge["reference"] for edge in sample["inputs"]] == body["inputs"], RPC_OPERAND_BINDING)

    def issue(self, record_id: str, code: str) -> None:
        existing = self.entry("issue", record_id)
        if existing is None:
            self._append("issue", record_id, {"code": code})
        else:
            _require(existing.payload() == {"code": code}, "COMPARISON_ISSUE_CONFLICT")

    @contextmanager
    def cached_verification(self, journals, *, limit):
        """Share successful validation across readers of one pinned producer view."""
        self._verify_cached = lru_cache(maxsize=limit)(lambda row: self._verify(row, journals))
        try:
            yield
        finally:
            self._verify_cached = None

    def verify(self, row: EvidenceEntryV1, journals, *, audited_sources=None) -> dict:
        if self._verify_cached is not None and audited_sources is None:
            return self._verify_cached(row)
        return self._verify(row, journals, audited_sources=audited_sources)

    def _verify(self, row: EvidenceEntryV1, journals, *, audited_sources=None) -> dict:
        body = row.payload()
        if row.kind in {"history", "read"}:
            result, read_id, expected, history = self._prepare(
                {key: body[key] for key in ("sample", "published", "evaluated")}, row.sequence, journals,
            )
            _require(_json(expected) == row.canonical_body and read_id == row.read_id
                     and row.source_key == history.observation.source_key.source_key
                     and (row.kind, row.record_id) == (
                         ("history", history.history_id) if result == "accepted" else ("read", read_id)
                     ), "SOURCE_CONTINUITY")
        elif row.kind == "final":
            _require(row.record_id == canonical_digest([body["plan_id"], body["component"]]), "FINAL_ID")
            self._verify_final(body, row.sequence, journals)
        elif row.kind == "rpc_binding":
            self._verify_rpc_binding(body, row.sequence, journals)
        elif row.kind == "receipt":
            self._verify_receipt(row, body, journals, audited_sources)
        else:
            _require(row.kind == "issue" and bool(body["code"]), "UNKNOWN_JOURNAL_ENTRY")
        return body

    @staticmethod
    def _receipt_id(owner: EvidenceJournalV1, row: EvidenceEntryV1) -> str:
        return canonical_digest([asdict(owner.stream), row.kind, row.record_id])

    def _inputs_copied(self, owner, sample, sequence, journals, *, planning=False):
        for edge in sample["inputs"]:
            ref = _ref(edge["reference"])
            if ref.stream == owner.stream and planning:
                continue
            producer = owner if ref.stream == owner.stream else journals.get(ref.stream)
            _require(producer is not None, "INTAKE_DEPENDENCY_STORE")
            source = producer.entry("history", ref.record_id)
            _require(source is not None, "INTAKE_DEPENDENCY_MISSING")
            receipt = self.entry("receipt", self._receipt_id(producer, source))
            if receipt is None or receipt.sequence >= sequence:
                return False
            body = receipt.payload()
            _require(body["source_digest"] == source.digest and body["copy"] is not None,
                     "INTAKE_DEPENDENCY_COPY")
        return True

    def _receipt(self, owner: EvidenceJournalV1, row: EvidenceEntryV1, when: EvidenceTimeV1,
                 sequence: int, journals) -> dict:
        payload = row.payload()
        copy = trigger = None
        status = "disposed"
        _require(owner.stream in (FEATURE_STREAM, MARKET_STREAM) and self.stream.store == "bridge",
                 "INTAKE_STREAM")
        if row.kind == "history":
            history = owner._history(row, payload)
            source = history.observation.source_key
            _require(history.available_at.time.at_utc <= when.at_utc, "INTAKE_AFTER_CUT")
            if f"{source.chain}-{source.network}" == self.stream.stream:
                _require(self._inputs_copied(owner, payload["sample"], sequence, journals),
                         "INTAKE_DEPENDENCY_PENDING")
                scoped = EvidenceHistoryV1(
                    self.stream, history.observation,
                    EvidenceBoundaryV1(when, (EvidenceStreamPositionV1(self.stream, sequence),)),
                    producer_available_at=history.available_at,
                    inputs=(history.reference("producer"),), encoded_payload_digest=history.encoded_payload_digest,
                )
                copy = {"id": scoped.history_id, "history": asdict(scoped),
                        "canonical": payload["sample"]["canonical"], "encoded": payload["sample"]["encoded"]}
                status = "copied"
                if owner.stream == MARKET_STREAM and payload["sample"]["deliver"]:
                    _require(payload["sample"]["kind"] == EvidenceKindV1.PROJECTION, "TRIGGER_REQUIRES_PROJECTION")
                    trigger = copy["id"]
        elif row.kind == "final":
            source = SourceKeyV1(**payload["source"])
            if f"{source.chain}-{source.network}" == self.stream.stream:
                ref = _ref(payload["history"])
                owner._verify_final(payload, row.sequence, journals)
                history = owner.entry("history", ref.record_id)
                _require(history is not None and _cut(payload["evaluated"]).time.at_utc <= when.at_utc,
                         "FINAL_INTAKE_TIME")
                previous = self.entry("receipt", self._receipt_id(owner, history))
                _require(previous is not None and previous.sequence < sequence, "FINAL_COPY_MISSING")
                copied = previous.payload()
                _require(copied["source_digest"] == history.digest and copied["copy"] is not None, "FINAL_COPY_DIGEST")
                _require(copied["intake"]["at_utc"] <= when.at_utc, "FINAL_INTAKE_TIME")
                _require(self._inputs_copied(owner, history.payload()["sample"], previous.sequence, journals),
                         "INTAKE_DEPENDENCY_PENDING")
                trigger = copied["copy"]["id"]
                status = "final"
        return {
            "source": asdict(owner.stream), "source_sequence": row.sequence, "source_digest": row.digest,
            "intake": asdict(when), "status": status, "copy": copy,
            "trigger": None if trigger is None else {
                "trigger_id": canonical_digest([asdict(self.stream), self._receipt_id(owner, row), trigger]),
                "history_id": trigger, "source_id": row.record_id,
            },
        }

    def _verify_receipt(self, entry, body, journals, audited_sources):
        if entry.sequence > 1:
            previous = self.at(entry.sequence - 1)
            _require(previous is not None and previous.kind == "receipt" and (
                previous.payload()["intake"]["at_utc"] <= body["intake"]["at_utc"]
            ), "INTAKE_TIME_CLOSED")
        owner = journals.get(EvidenceStreamV1(**body["source"]))
        _require(owner is not None, "INTAKE_STORE_MISSING")
        source = owner.at(body["source_sequence"])
        _require(source is not None and source.digest == body["source_digest"], "INTAKE_SOURCE_DIGEST")
        already_audited = (audited_sources is not None and owner in audited_sources
                           and source.sequence <= audited_sources[owner])
        if not already_audited:
            owner.verify(source, journals)
        _require(self._receipt_id(owner, source) == entry.record_id, "INTAKE_ID")
        if source.sequence > 1:
            prior = owner.at(source.sequence - 1)
            _require(prior is not None and prior.digest == source.previous, "INTAKE_SOURCE_CONTINUITY")
            receipt = self.entry("receipt", self._receipt_id(owner, prior))
            _require(receipt is not None and receipt.sequence < entry.sequence, "INTAKE_CURSOR_GAP")
            _require(receipt.payload()["source_digest"] == prior.digest, "INTAKE_CURSOR_DIGEST")
        expected = self._receipt(owner, source, EvidenceTimeV1(**body["intake"]), entry.sequence, journals)
        _require(_json(expected) == entry.canonical_body, "INTAKE_CONTENT")

    def intake_page(self, owner: EvidenceJournalV1, when: EvidenceTimeV1, cut: EvidenceHeadV1, journals, *,
                    limit=PAGE_ROWS, check_budget=None, should_yield=None) -> dict:
        """Reserve a page and atomically publish the prefix completed within budget."""
        key = "intake:" + owner.stream.store
        owner.anchor(cut)
        scanned = 0
        with self.transaction():
            frontier = EvidenceHeadV1(**self.state(key, {}))
            owner.anchor(frontier)
            if frontier.sequence:
                acknowledged = self.entry("receipt", self._receipt_id(owner, owner.at(frontier.sequence)))
                _require(acknowledged is not None and acknowledged.payload()["source_digest"] == frontier.digest,
                         "INTAKE_CURSOR_RECEIPT")
            _require(frontier.sequence <= cut.sequence, "INTAKE_HEAD_ROLLBACK")
            pending = self.state("reservation")
            waiting = {"rows": 0, "scanned": 0, "frontier": frontier.sequence,
                       "remaining": cut.sequence - frontier.sequence}
            if pending is None:
                if not waiting["remaining"] or when.at_utc < self.state("intake_time", when.at_utc):
                    return waiting
                rows = owner.page(frontier.sequence, cut.sequence, limit=limit)
                scanned = len(rows)
                _require(bool(rows), "INTAKE_PAGE_MISSING")
                end = frontier
                next_receipt = self.head().sequence + 1
                for row in rows:
                    if should_yield is not None and should_yield():
                        break
                    if check_budget is not None:
                        check_budget()
                    _require(row.sequence == end.sequence + 1 and row.previous == end.digest, "INTAKE_SOURCE_CONTINUITY")
                    payload = row.payload()
                    visibility = payload["published"]["at_utc"] if row.kind in {"history", "read"} else (
                        payload["evaluated"]["time"]["at_utc"] if row.kind == "final" else None
                    )
                    if row.kind == "rpc_binding":
                        visibility = payload["evaluated_at_utc"]
                    if visibility is not None and visibility > when.at_utc:
                        break
                    if row.kind == "history":
                        sample = payload["sample"]
                        source = sample["source"]
                        if (f"{source['chain']}-{source['network']}" == self.stream.stream
                                and not self._inputs_copied(owner, sample, next_receipt, journals,
                                                            planning=True)):
                            break
                    end = EvidenceHeadV1(row.sequence, row.digest)
                if end == frontier:
                    return {**waiting, "scanned": scanned}
                pending = {"source": asdict(owner.stream), "after": asdict(frontier),
                           "through": asdict(end), "time": asdict(when)}
                self.save("reservation", pending)
            elif pending["source"] != asdict(owner.stream):
                return waiting
        if should_yield is not None and should_yield():
            return {**waiting, "scanned": scanned}
        with self.transaction():
            _require(self.state("reservation") == pending and (
                EvidenceHeadV1(**self.state(key, {})) == frontier
            ), "INTAKE_RESERVATION_CHANGED")
            reserved = EvidenceHeadV1(**pending["through"])
            _require(pending["after"] == asdict(frontier) and frontier.sequence < reserved.sequence <= cut.sequence
                     and reserved.sequence - frontier.sequence <= limit, "INTAKE_RESERVATION_CUT")
            owner.anchor(reserved)
            when = EvidenceTimeV1(**pending["time"])
            _require(when.at_utc >= self.state("intake_time", when.at_utc), "INTAKE_TIME_CLOSED")
            prev = frontier
            rows = owner.page(prev.sequence, reserved.sequence, limit=limit)
            receipt_head = self.head()
            self.anchor(receipt_head)
            published = 0
            _require(len(rows) == reserved.sequence - frontier.sequence, "INTAKE_PAGE_GAP")
            for row in rows:
                if should_yield is not None and should_yield():
                    break
                if check_budget is not None:
                    check_budget()
                _require(row.sequence == prev.sequence + 1 and row.previous == prev.digest, "INTAKE_SOURCE_CONTINUITY")
                owner.verify(row, journals)
                body = self._receipt(owner, row, when, receipt_head.sequence + 1, journals)
                receipt = self._insert_after(receipt_head, "receipt", self._receipt_id(owner, row), body)
                receipt_head = EvidenceHeadV1(receipt.sequence, receipt.digest)
                prev = EvidenceHeadV1(row.sequence, row.digest)
                published += 1
            if not published:
                return {**waiting, "scanned": scanned}
            complete = prev.sequence == reserved.sequence
            _require(not complete or prev == reserved, "INTAKE_PAGE_GAP")
            self.save("head", asdict(receipt_head))
            self.save(key, asdict(prev))
            self.save("intake_time", when.at_utc)
            self.save("reservation", None if complete else {**pending, "after": asdict(prev)})
        return {"rows": published, "scanned": scanned + published,
                "frontier": prev.sequence, "remaining": cut.sequence - prev.sequence}

    def outbox_page(self, after: int) -> list[tuple[int, dict]]:
        result = []
        for data in self.db.execute(
            """SELECT * FROM ep_v1_entry
            WHERE sequence>? AND sequence<=? AND kind='receipt'
            AND json_extract(body, '$.trigger') IS NOT NULL ORDER BY sequence LIMIT ?""",
            (after, self.head().sequence, PAGE_ROWS),
        ):
            row = EvidenceEntryV1(*data)
            trigger = row.payload()["trigger"]
            parent = self._get(
                "kind='receipt' AND json_extract(body, '$.copy.id') IS NOT NULL "
                "AND json_extract(body, '$.copy.id')=?", (trigger["history_id"],),
            )
            _require(parent is not None and parent.sequence <= row.sequence, "OUTBOX_COPY_MISSING")
            parent.payload()
            result.append((row.sequence, trigger))
        return result

    def verify_intake_frontiers(self, cut: EvidenceHeadV1, expected: dict) -> None:
        if self.stream.store == "bridge":
            for stream in (FEATURE_STREAM, MARKET_STREAM):
                _require(self.state("intake:" + stream.store) == expected.get(stream.store), "PROOF_INTAKE_CURSOR")
            if cut.sequence:
                _require(self.state("intake_time") == self.at(cut.sequence).payload()["intake"]["at_utc"],
                         "PROOF_INTAKE_TIME")


def _verify_pages(source, cut, journals, progress, page_limit, *, should_yield=None, check_budget=None):
    """Advance a verified cursor by a fixed number of indexed journal pages."""
    checked = EvidenceHeadV1(**progress["head"])
    pages = rows = 0
    current_id = None
    try:
        live_head = source.head()
        _require(checked.sequence <= cut.sequence <= live_head.sequence, "PROOF_HEAD_ROLLBACK")
        seen = EvidenceHeadV1(**progress["seen"])
        _require(seen.sequence <= cut.sequence, "PROOF_HEAD_ROLLBACK")
        source.anchor(seen)
        source.anchor(checked)
        source.anchor(cut)
        progress["seen"] = asdict(cut)
        while (checked.sequence < cut.sequence and pages < page_limit
               and (should_yield is None or not should_yield())):
            pages += 1
            batch = source.page(checked.sequence, cut.sequence)
            _require(bool(batch), "PROOF_PAGE_GAP")
            for row in batch:
                if should_yield is not None and should_yield():
                    break
                if check_budget is not None:
                    check_budget()
                rows += 1
                current_id = row.record_id
                _require(row.sequence == checked.sequence + 1 and row.previous == checked.digest, "PROOF_SEQUENCE")
                body = source.verify(row, journals)
                if row.kind == "issue":
                    progress["issues"] += 1
                    progress["first_issue"] = progress["first_issue"] or {"id": current_id, "code": body["code"]}
                if row.kind == "receipt":
                    progress["intake"][body["source"]["store"]] = {
                        "sequence": body["source_sequence"], "digest": body["source_digest"],
                    }
                checked = EvidenceHeadV1(row.sequence, row.digest)
        if checked.sequence == cut.sequence:
            _require(checked == cut, "PROOF_CUT_DIGEST")
            if cut == live_head:
                source.verify_intake_frontiers(cut, progress["intake"])
    except (ValueError, KeyError, TypeError, OverflowError, sqlite3.DatabaseError) as error:
        if isinstance(error, sqlite3.OperationalError):
            raise
        code = str(error) if isinstance(error, EvidenceIntegrityErrorV1) else type(error).__name__
        progress["failure"] = progress["failure"] or {"id": current_id, "code": code}
    progress["head"] = asdict(checked)
    return {
        **progress, "cut": asdict(cut), "rows": rows, "pages": pages, "remaining": max(0, cut.sequence - checked.sequence),
        "status": "FAILED" if progress["failure"] or progress["issues"] else (
            "MATCH" if cut == checked else "PENDING"
        ),
    }


def _new_progress():
    return {"head": asdict(EvidenceHeadV1()), "seen": asdict(EvidenceHeadV1()),
            "issues": 0, "first_issue": None, "failure": None, "intake": {}}


def checkpoint_v1(proof: EvidenceJournalV1, source: EvidenceJournalV1, cut: EvidenceHeadV1, journals, *,
                  page_limit=PAGE_LIMIT, should_yield=None, check_budget=None) -> dict:
    with proof.transaction():
        key = "proof:" + _json(asdict(source.stream))
        progress = proof.state(key, _new_progress())
        report = _verify_pages(source, cut, journals, progress, page_limit,
                               should_yield=should_yield, check_budget=check_budget)
        proof.save(key, progress)
    return report


def full_audit_v1(source: EvidenceJournalV1, cut: EvidenceHeadV1, journals, *, audited_sources=None) -> dict:
    """Walk from genesis, reusing producer checks from the same pinned reads."""
    head = EvidenceHeadV1()
    report = _new_progress()
    rows = 0
    record_id = None
    try:
        if audited_sources is not None:
            _require(all(owner.stream in (MARKET_STREAM, FEATURE_STREAM) for owner in audited_sources),
                     "AUDIT_SOURCE_STREAM")
            _require(all(owner.db.in_transaction and owner.db.execute("PRAGMA query_only").fetchone()[0]
                         for owner in audited_sources), "AUDIT_SOURCE_READ")
        live_head = source.head()
        _require(cut.sequence <= live_head.sequence, "PROOF_HEAD_ROLLBACK")
        source.anchor(cut)
        for data in source.db.execute(
            "SELECT * FROM ep_v1_entry WHERE sequence<=? ORDER BY sequence", (cut.sequence,),
        ):
            row = EvidenceEntryV1(*data)
            rows += 1
            record_id = row.record_id
            _require(row.sequence == head.sequence + 1 and row.previous == head.digest, "PROOF_SEQUENCE")
            body = source.verify(row, journals, audited_sources=audited_sources)
            if row.kind == "issue":
                report["issues"] += 1
                report["first_issue"] = report["first_issue"] or {"id": record_id, "code": body["code"]}
            if row.kind == "receipt":
                report["intake"][body["source"]["store"]] = {
                    "sequence": body["source_sequence"], "digest": body["source_digest"],
                }
            head = EvidenceHeadV1(row.sequence, row.digest)
        _require(head == cut, "PROOF_CUT_DIGEST")
        if cut == live_head:
            source.verify_intake_frontiers(cut, report["intake"])
    except (ValueError, KeyError, TypeError, OverflowError, sqlite3.DatabaseError) as error:
        code = str(error) if isinstance(error, EvidenceIntegrityErrorV1) else type(error).__name__
        report["failure"] = {"id": record_id, "code": code}
    return {
        **report, "head": asdict(head), "cut": asdict(cut), "rows": rows,
        "status": "FAILED" if report["failure"] or report["issues"] else "MATCH",
    }
