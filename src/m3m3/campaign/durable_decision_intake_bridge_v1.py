"""Read-only durable sources to V6.8.1 shadow decision runtime inputs."""
from __future__ import annotations

import argparse
import ast
from bisect import bisect_left
from collections import OrderedDict
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import json
import inspect
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import time
from typing import Any, Callable, Iterable, Mapping, NamedTuple
from uuid import uuid4

import psutil

from m3m3.data_contract.observation import Availability
from m3m3.decision.adapters.common_v1 import (
    SignalSourceBindingV1, canonical_source_digest,
)
from m3m3.decision.intake_bridge_contract_v1 import (
    INTAKE_BRIDGE_SCHEMA_V1, DecisionIntakeSourceV1,
    DecisionIntakeWarningCodeV1, DurableDecisionIntakePolicyV1,
    DurableDecisionIntakeSourcePathsV1, ShadowRiskSeedV1,
)
from m3m3.decision.materializers.codecs_v1 import (
    decode_signal_source_payload_v1, encode_signal_source_payload_v1,
)
from m3m3.decision.materializers.common_v1 import (
    append_signal_source_snapshot_v1,
)
from m3m3.decision.risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PositionRiskContextV1,
    RiskIdentityV1, RiskMissingFieldV1, SystemRiskContextV1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionRuntimeSafetyErrorV1, ShadowDecisionTriggerKindV1,
    ShadowDecisionTriggerV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.live_downstream_lineage_v1 import LiveTokenLineageWatchV1
from m3m3.events.targeted_market_watch_v1 import (
    TargetedMarketWatchTriggerV1, TargetedMarketWatchV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1
from m3m3.storage.decision_intake_bridge_state_v1 import (
    DecisionIntakeBridgeStateStoreV1,
)
from m3m3.storage.feature_evidence_v1 import acquisition_history_parent_v1
from m3m3.storage.functional_effect_receipt_v1 import canonical_effect_digest
from m3m3.fusion.projection_v1 import (
    ACTIVITY_FIELDS, FUSED_PROJECTION_VERSION, has_field_provenance_v1, project_fused_v1,
)
from m3m3.storage.fused_v1 import FUSED_AVAILABLE_SQL, fused_snapshot_candidate_from_payloads
from m3m3.storage.sqlite_bounded_v1 import bounded_chunks_v1, placeholders_v1
from m3m3.storage.signal_source_history_v1 import (
    SIGNAL_SOURCE_HISTORY_SCHEMA_V1, SignalSourceHistoryRecordV1,
    SignalSourceHistoryStoreV1,
)
from m3m3.runtime.supervisor import RuntimeLock
from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.campaign.cycle_profile_v1 import StageLapV1, summarize_values
from m3m3.campaign.admission_profile_bridge_v1 import (
    FrozenAdmissionV1, acquisition_admission_v1, acquisition_snapshot_cutoff_v1,
    observation_highwater_v1, snapshot_admission_v1,
)
from m3m3.campaign.curve_supply_v1 import supply_highwater


EXECUTION_ENABLED = False
SHADOW_ONLY = True
INTAKE_TELEMETRY_SCHEMA_V1 = "m3m3-durable-decision-intake-telemetry/v1"
INTAKE_WARNING_SCHEMA_V1 = "m3m3-durable-decision-intake-warning/v1"
INTAKE_REPORT_SCHEMA_V1 = "m3m3-durable-decision-intake-report/v1"
RISK_CONTEXT_EXPORT_SCHEMA_V1 = "m3m3-shadow-decision-risk-contexts/v1"

_SOURCE_ORDER = tuple(DecisionIntakeSourceV1)
_FORBIDDEN_TOKENS = (
    "signer", "privatekey", "secretkey", "signtransaction", "submit",
    "sendtransaction", "sendrawtransaction", "broadcast", "swap", "router",
    "buy", "sell", "orderexecution", "executionengine", "executionwallet",
    "transactionbuilder",
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _within(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_decision_intake_root_v1(
    path: str | Path, *, allow_test_root: bool = False,
) -> Path:
    root = Path(path).resolve()
    if allow_test_root:
        if root == Path(root.anchor):
            raise ValueError("test bridge root cannot be a filesystem root")
        return root
    allowed = (
        _repo_root() / "data" / "shadow" / "decision_inputs" / "v6_8_1a"
    ).resolve()
    if root == allowed or not _within(root, allowed):
        raise ValueError("intake root requires a v6_8_1a run-id subdirectory")
    if root.exists() and not root.is_dir():
        raise ValueError("intake root must be a directory")
    return root


def _prohibited_name(name: str) -> bool:
    compact = "".join(character for character in name.lower() if character.isalnum())
    return any(token in compact for token in _FORBIDDEN_TOKENS)


def assert_intake_bridge_import_surface_safe_v1() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)
    if any(_prohibited_name(name) for name in imported):
        raise ShadowDecisionRuntimeSafetyErrorV1(
            "FORBIDDEN_EXECUTION_CAPABILITY"
        )


def assert_no_forbidden_decision_intake_capability_v1(*surfaces: object) -> None:
    """Inspect attributes statically so sensitive properties are never evaluated."""
    for surface in surfaces:
        for name in dir(surface):
            if not _prohibited_name(name):
                continue
            try:
                member = inspect.getattr_static(surface, name)
            except AttributeError:
                continue
            if member is not None:
                raise ShadowDecisionRuntimeSafetyErrorV1(
                    "FORBIDDEN_EXECUTION_CAPABILITY"
                )


def _canonical_chain(value: str) -> str:
    aliases = {
        "sol": "solana", "solana": "solana", "solana:mainnet": "solana",
        "robinhood": "robinhood", "robinhood:mainnet": "robinhood",
    }
    return aliases.get(str(value).strip().lower(), str(value).strip().lower())


def intake_trigger_v1(*, source, row_id, identity, chain, network, token, kind, available, source_digest,
                      history_cut=None, market_snapshot_id=None):
    order = canonical_digest({"source": source, "row_id": row_id, "kind": kind.value})
    return ShadowDecisionTriggerV1.create(
        chain=chain, network=network, token_address=token, trigger_kind=kind,
        trigger_identity=f"{source}:{identity}:{kind.value}", evaluated_at_utc=available,
        durable_order=int(order[:15], 16), source_digest=source_digest, history_cut=history_cut,
        market_snapshot_id=market_snapshot_id,
    )


def history_risk_inputs_v1(history, trigger):
    references = {}
    liquidity = market_at = liquidity_at = None
    for component, field in (("market", "price_usd"), ("liquidity", "liquidity_usd")):
        record = history.latest_at_or_before(
            component=component, chain=trigger.chain, network=trigger.network,
            token_address=trigger.token_address, evaluated_at_utc=trigger.evaluated_at_utc,
            **trigger.history_selection,
        )
        if record is None:
            continue
        fields = record.payload.get("fused_projection")
        if fields is None and (trigger.history_cut is None or record.source_name != "canonical_fused_snapshot"):
            continue
        reference = None if fields is None else fields.get(field)
        references[component] = {"record_id": record.record_id, "digest": record.source_digest,
                                 "field": reference}
        if fields is None:
            snapshot = decode_signal_source_payload_v1(component, record.payload)
            selected = snapshot.features.get(field)
            if component == "market":
                market_at = canonical_utc(snapshot.time.fused_at_utc)
            elif selected is not None and selected.availability is Availability.VALUE and selected.unit == "USD":
                liquidity = MoneyValueV1(selected.value, "USD")
                liquidity_at = canonical_utc(selected.source_observed_at or snapshot.time.fused_at_utc)
        elif component == "market":
            market_at = None if reference is None else reference["observed_at_utc"]
        else:
            selected = decode_signal_source_payload_v1(component, record.payload).features[field]
            liquidity = MoneyValueV1(selected.value, "USD")
            liquidity_at = reference["observed_at_utc"]
    return references, liquidity, market_at, liquidity_at


def _atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
    try:
        temporary.write_text(
            json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


class _BridgePublicationDeferred(Exception):
    """A checkpoint drain ended while writing a disposable export."""


def _atomic_stream(
    path: Path, chunks: Iterable[str], *,
    replace_attempts: int | None = 5, replace_delay_seconds: float = 0.02,
    sleep: Callable[[float], None] = time.sleep, newline: str | None = "\n", should_yield=None,
) -> int:
    """Publish text produced chunk by chunk, with bounded sharing retries.

    SQLite remains authoritative.  Only a Windows-style sharing violation is
    retried (see ``replace_with_retry``); all other publication errors still
    fail closed immediately.  Memory stays flat: chunks are written as they
    are produced.
    """
    if replace_attempts is not None and replace_attempts < 1:
        raise ValueError("replace_attempts must be positive")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline=newline) as stream:
            for index, chunk in enumerate(chunks):
                if should_yield is not None and index % 128 == 0 and should_yield():
                    raise _BridgePublicationDeferred
                stream.write(chunk)
            if should_yield is not None and should_yield():
                raise _BridgePublicationDeferred
            stream.flush()
            os.fsync(stream.fileno())
        if replace_attempts is None:
            return replace_with_retry(temporary, path)
        return replace_with_retry(
            temporary, path, max_attempts=replace_attempts,
            initial_delay_seconds=replace_delay_seconds,
            max_delay_seconds=replace_delay_seconds, sleep=sleep,
        )
    finally:
        temporary.unlink(missing_ok=True)


def _parse_boundary(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _atomic_jsonl(
    path: Path, values: Iterable[dict[str, Any]], *,
    replace_attempts: int = 5, replace_delay_seconds: float = 0.02,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Publish ``values`` as canonical JSON lines (see ``_atomic_stream``)."""
    return _atomic_stream(
        path, (json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ) + "\n" for value in values),
        replace_attempts=replace_attempts,
        replace_delay_seconds=replace_delay_seconds, sleep=sleep,
    )


def _indent_member(text: str) -> str:
    """Indent a ``json.dumps(indent=2)`` block as an element of a nested list."""
    return "\n".join("    " + line for line in text.split("\n"))


def _risk_context_document_chunks(
    complete: Iterable[dict[str, Any]], incomplete: Iterable[dict[str, Any]],
) -> Iterable[str]:
    """Chunks whose concatenation equals the legacy risk-contexts.json bytes.

    The legacy writer was ``json.dumps({... "records": complete,
    "incomplete_records": incomplete ...}, sort_keys=True, indent=2)`` + "\n".
    Keys are sorted: execution_enabled, incomplete_records, records,
    schema_version, shadow_only.  Streaming the two lists member by member
    yields the same bytes without holding the whole document in memory.
    """
    def array(name: str, members: Iterable[dict[str, Any]], last: bool) -> Iterable[str]:
        iterator = iter(members)
        first = next(iterator, None)
        if first is None:
            yield f'  "{name}": []' + ("" if last else ",") + "\n"
            return
        yield f'  "{name}": [\n'
        text = _indent_member(json.dumps(first, sort_keys=True, indent=2, allow_nan=False))
        for member in iterator:
            yield text + ",\n"
            text = _indent_member(json.dumps(member, sort_keys=True, indent=2, allow_nan=False))
        yield text + "\n"
        yield "  ]" + ("" if last else ",") + "\n"

    yield "{\n"
    yield '  "execution_enabled": false,\n'
    yield from array("incomplete_records", incomplete, False)
    yield from array("records", complete, False)
    yield f'  "schema_version": {json.dumps(RISK_CONTEXT_EXPORT_SCHEMA_V1)},\n'
    yield '  "shadow_only": true\n'
    yield "}\n"


def _risk_export_item(row: dict[str, Any]) -> dict[str, Any]:
    """The risk-contexts.json member for one stored risk record."""
    if row["complete"]:
        return {
            "context_id": row["context_id"], "trigger_id": row["trigger_id"],
            "chain": row["chain"], "network": row["network"],
            "token_address": row["token_address"],
            "available_at_utc": row["available_at_utc"], **row["payload"],
        }
    item = {
        key: row[key] for key in (
            "context_id", "trigger_id", "chain", "network",
            "token_address", "available_at_utc", "missing_fields",
        )
    }
    payload = row.get("payload") or {}
    item.update({
        "source_version": RISK_CONTEXT_EXPORT_SCHEMA_V1,
        "known_fields": payload.get("known_fields", {}),
        "provenance": payload.get("provenance", {}),
    })
    return item


def _append_jsonl(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def _code_head() -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=_repo_root(), check=True,
            capture_output=True, text=True, timeout=10,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "UNAVAILABLE"


@dataclass(frozen=True)
class DurableDecisionIntakeBridgePathsV1:
    root: Path
    history_db: Path
    trigger_jsonl: Path
    risk_context_json: Path
    state_db: Path
    telemetry: Path
    warnings: Path
    start: Path
    pid: Path
    report: Path
    writer_lock: Path

    @classmethod
    def create(
        cls, root: str | Path, *, allow_test_root: bool = False,
    ) -> "DurableDecisionIntakeBridgePathsV1":
        value = validate_decision_intake_root_v1(
            root, allow_test_root=allow_test_root,
        )
        return cls(
            value, value / "source-history.sqlite3", value / "triggers.jsonl",
            value / "risk-contexts.json", value / "bridge-state.sqlite3",
            value / "telemetry" / "snapshots.jsonl",
            value / "telemetry" / "warnings.jsonl",
            value / "process" / "start.json", value / "process" / "pid.json",
            value / "reports" / "smoke-input-report.json",
            value / "process" / "bridge.writer.lock",
        )


@dataclass(frozen=True)
class _HistoryWriteV1:
    component: str
    binding: SignalSourceBindingV1 | None = None
    record: SignalSourceHistoryRecordV1 | None = None


@dataclass(frozen=True)
class _CandidateV1:
    source: DecisionIntakeSourceV1
    row_id: str
    source_digest: str
    chain: str
    network: str
    token_address: str
    event_at_utc: str
    trigger_kinds: tuple[ShadowDecisionTriggerKindV1, ...]
    trigger_identity: str
    history: tuple[_HistoryWriteV1, ...]
    metadata: dict[str, Any]
    fused_snapshot: Any | None = None
    source_rowid: int | None = None
    producer_available_at: str | None = None
    durable_read_at: str | None = None
    source_read_highwater: int | None = None
    read_observation_highwater: int | None = None
    market_read_highwater: int | None = None

    @property
    def ready_at(self) -> str:
        return self.producer_available_at or self.event_at_utc

    @property
    def order_key(self) -> tuple[str, str, str]:
        return (self.event_at_utc, self.source.value, self.row_id)


@dataclass(frozen=True)
class FrontierCutV1:
    """Where one cycle closes the publication frontier (B8, 2026-11-14).

    ``closed_through_utc`` is an INCLUSIVE bound: the closed set is exactly the
    durable triggers with ``evaluated_at_utc <= closed_through_utc``.
    ``constrained`` is False when no pending row can still produce a trigger
    at or below the cycle boundary (closed through the boundary itself) and
    True when the cut is strictly below ``cut_utc`` (the minimum projected
    availability ``P`` of the pending rows; ``closed_through_utc`` is then
    ``P`` minus one microsecond).
    """

    closed_through_utc: str
    constrained: bool
    cut_utc: str


class IntakeSourceCursorRegressionErrorV1(RuntimeError):
    """A pending-index source table lost rows the bridge had already consumed."""


def _receipt_time(ready: datetime, boundary: datetime, closed: datetime | None) -> datetime:
    return max(ready, boundary) if closed is None else max(ready, boundary, closed + timedelta(microseconds=1))


class _ListSourceViewV1:
    """Per-cycle view over a fully loaded candidate list (legacy loaders).

    This reproduces, call for call, the counting and selection the bridge did
    inline before the pending index existed.  It is used for the four source
    loaders that are not indexed and by the full-scan reference mode.
    """

    def __init__(
        self, bridge: "DurableDecisionIntakeBridgeV1", source: DecisionIntakeSourceV1,
        candidates: list[_CandidateV1], skipped: int = 0,
    ) -> None:
        self._state = bridge.state
        self._source = source
        self._candidates = candidates
        self._skipped = skipped

    def scanned(self) -> int:
        return len(self._candidates) + self._skipped

    def duplicates(self) -> int:
        return self._skipped + sum(
            self._state.is_processed(self._source.value, candidate.row_id)
            for candidate in self._candidates
        )

    def pending_stats(self, boundary_time: datetime) -> tuple[int, datetime | None]:
        count = 0
        oldest: datetime | None = None
        for candidate in self._candidates:
            event_time = parse_utc(candidate.ready_at)
            if event_time <= boundary_time and not self._state.is_processed(
                self._source.value, candidate.row_id,
            ):
                count += 1
                if oldest is None or event_time < oldest:
                    oldest = event_time
        return count, oldest

    def pending_count(self, boundary_time: datetime) -> int:
        return self.pending_stats(boundary_time)[0]

    def pending_projection(
        self, closed_through: str | None, watermark_last: str | None,
        all_late: bool, boundary: datetime,
    ) -> tuple[bool, datetime | None]:
        """Split every unprocessed row into late-type and not (see the bridge).

        Late-type is the exact predicate of ``_available_at``: ``all_late``, or
        the parsed event time is ``<=`` ``closed_through``, or the raw event
        string is ``<=`` ``watermark_last`` (a plain string comparison there).
        Returns ``(any late-type row, earliest parsed event time of the rows
        that are not late-type)``.  Rows beyond the cycle boundary are
        included: they are pending too.
        """
        closed = None if closed_through is None else parse_utc(closed_through)
        has_late = False
        earliest: datetime | None = None
        for candidate in self._candidates:
            if self._state.is_processed(self._source.value, candidate.row_id):
                continue
            event = parse_utc(candidate.ready_at)
            if candidate.producer_available_at is not None:
                receipt = _receipt_time(event, boundary, closed)
                earliest = receipt if earliest is None else min(earliest, receipt)
            elif (
                all_late or (closed is not None and event <= closed)
                or (watermark_last is not None
                    and candidate.event_at_utc <= watermark_last)
            ):
                has_late = True
            elif earliest is None or event < earliest:
                earliest = event
        return has_late, earliest

    def select(self, boundary_time: datetime, limit: int) -> list[_CandidateV1]:
        eligible = [
            candidate for candidate in self._candidates
            if parse_utc(candidate.ready_at) <= boundary_time
            and not self._state.is_processed(self._source.value, candidate.row_id)
        ]
        eligible.sort(key=lambda row: row.order_key)
        return eligible[:limit]

    def inflight_candidate(self, source):
        for candidate in self._candidates:
            if (candidate.row_id, candidate.source_digest) == (source["source_row_id"], source["source_digest"]):
                return candidate
        raise ValueError("EVIDENCE_HISTORY_CAPTURE_SOURCE_MISSING")

    def discard(self, row_id: str) -> None:
        """Nothing to maintain: the list is a per-cycle snapshot."""


_PendingKeyV1 = tuple[str, str, int, datetime, bool, str]


class _SourceReadV1(NamedTuple):
    read_at: datetime
    source_highwater: int
    observation_highwater: int | None


class _PendingIndexV1:
    """In-memory index of unprocessed durable source rows (one source, one thread).

    The first ``refresh`` scans light columns of the whole source table; every
    later one reads only ``rowid > cursor``.  Each row entering the index is
    validated once with the same per-row decode the full scan used, so a
    malformed row still fails closed in the cycle in which it appears, but it is
    not decoded again until it is selected.  Only keys are kept
    (event time, row ID, rowid, ready time and receipt requirement), sorted by the order
    key the decoded candidate would have, so memory is O(pending rows).

    The source tables are append-only (fused: no writer deletes or updates;
    history: update/delete triggers), so a ``MAX(rowid)`` below the cursor means
    rows vanished and the index fails closed.  Staleness of a key (a row
    processed without ``discard``) is harmless for selection, which re-checks
    ``is_processed`` before use.
    """

    table = ""

    def __init__(
        self, bridge: "DurableDecisionIntakeBridgeV1", source: DecisionIntakeSourceV1,
        connection: sqlite3.Connection,
    ) -> None:
        self._bridge = bridge
        self._source = source
        self._connection = connection
        self._cursor = 0
        self._started = False
        self._total = 0
        self._pending: list[_PendingKeyV1] = []
        self._by_id: dict[str, _PendingKeyV1] = (
            OrderedDict() if bridge.admission is not None else {}
        )
        self._reads: dict[str, _SourceReadV1] = {}

    def freeze_receipts(self, boundary: datetime, closed: datetime | None, market_highwater: int | None) -> None:
        """Reserve availability from this view even when processing is deferred."""
        if closed is not None and boundary <= closed:
            return
        fresh = [(entry[1], entry[2]) for entry in self._pending
                 if entry[4] and entry[3] <= boundary and entry[1] not in self._reads]
        if not fresh:
            return
        highwater = (
            # The auxiliary receipt high-water is the market observation
            # prefix for fused rows and the fused snapshot prefix for history.
            observation_highwater_v1(self._connection)
            if self._source is DecisionIntakeSourceV1.FUSED_SNAPSHOTS and self._bridge.admission is not None
            else market_highwater if self._source is DecisionIntakeSourceV1.SOURCE_HISTORY else None
        )
        self._bridge.state.record_source_reads(
            self._source.value, fresh, self._cursor, canonical_utc(boundary.isoformat()), highwater,
        )
        read = _SourceReadV1(boundary, self._cursor, highwater)
        self._reads.update((row_id, read) for row_id, _ in fresh)

    def covered_rowid(self) -> int:
        # Entries are inserted in SQLite rowid order, independent of the
        # event-time order in which the bridge processes them.
        first_pending = next(iter(self._by_id.values()), None)
        return self._cursor if first_pending is None else first_pending[2] - 1

    def inflight_candidate(self, source):
        row_id, rowid = source["source_row_id"], source["source_rowid"]
        entry = self._by_id.get(row_id)
        if entry is None or (rowid is not None and entry[2] != rowid):
            raise ValueError("ADMISSION_INFLIGHT_SOURCE_MISSING")
        rowid = entry[2]
        candidate = self._candidate(self._fetch_rows((rowid,))[rowid])
        if (candidate.row_id, candidate.source_digest) != (row_id, source["source_digest"]):
            raise ValueError("ADMISSION_INFLIGHT_SOURCE_MISMATCH")
        return replace(candidate, source_rowid=rowid)

    @property
    def cursor(self) -> int:
        return self._cursor

    @property
    def pending_total(self) -> int:
        return len(self._pending)

    # -- subclass hooks -------------------------------------------------
    def _light_rows(self, low: int, high: int) -> list[tuple]:
        raise NotImplementedError

    def _stage(
        self, light: list[tuple], processed: frozenset[str] | None,
    ) -> tuple[int, list[_PendingKeyV1], set[str]]:
        raise NotImplementedError

    def _fetch_rows(self, rowids: tuple[int, ...]) -> dict[int, sqlite3.Row]:
        raise NotImplementedError

    def _candidate(self, row: sqlite3.Row) -> _CandidateV1:
        raise NotImplementedError

    # -- maintenance ----------------------------------------------------
    def refresh(self) -> None:
        top = self._connection.execute(
            f"SELECT MAX(rowid) FROM {self.table}"
        ).fetchone()[0]
        if self._cursor and (top is None or int(top) < self._cursor):
            raise IntakeSourceCursorRegressionErrorV1(
                f"{self.table} MAX(rowid)={top} is below the consumed cursor "
                f"{self._cursor}"
            )
        if top is None or int(top) == self._cursor:
            self._started = True
            return
        top = int(top)
        processed = (
            None if self._started
            else self._bridge.state.processed_row_ids(self._source.value)
        )
        light = self._light_rows(self._cursor, top)
        # Stage everything first: a validation failure leaves the index intact.
        added, entries, chain_values = self._stage(light, processed)
        if not self._started:
            reads = self._bridge.state.pending_source_reads(self._source.value)
            for entry in entries:
                receipt = reads.pop(entry[1], None)
                if receipt is None:
                    continue
                observed = parse_utc(receipt["read_at_utc"])
                if (entry[2] != receipt["source_rowid"] or not entry[4] or observed < entry[3]
                        or receipt["source_highwater"] > top):
                    raise ValueError("ADMISSION_SOURCE_READ_MISMATCH")
                self._reads[entry[1]] = _SourceReadV1(
                    observed, receipt["source_highwater"], receipt["observation_highwater"],
                )
            if reads:
                raise ValueError("ADMISSION_SOURCE_READ_MISSING")
        for entry in entries:
            if entry[1] in self._by_id:
                raise ValueError("duplicate durable source row identity")
        self._total += added
        if entries:
            self._pending.extend(entries)
            self._pending.sort()
            for entry in entries:
                self._by_id[entry[1]] = entry
        self._absorb(chain_values)
        self._cursor = top
        self._started = True

    def _absorb(self, chain_values: set[str]) -> None:
        """Hook for per-source side state."""

    def discard(self, row_id: str) -> None:
        self._reads.pop(row_id, None)
        entry = self._by_id.pop(row_id, None)
        if entry is None:
            return
        position = bisect_left(self._pending, entry)
        if position < len(self._pending) and self._pending[position] == entry:
            del self._pending[position]

    # -- cycle view -----------------------------------------------------
    def scanned(self) -> int:
        return self._total

    def duplicates(self) -> int:
        return self._total - len(self._pending)

    def pending_stats(self, boundary_time: datetime) -> tuple[int, datetime | None]:
        count = 0
        oldest: datetime | None = None
        for entry in self._pending:
            event_time = entry[3]
            if event_time <= boundary_time:
                count += 1
                if oldest is None or event_time < oldest:
                    oldest = event_time
        return count, oldest

    def pending_count(self, boundary_time: datetime) -> int:
        return sum(1 for entry in self._pending if entry[3] <= boundary_time)

    def pending_projection(
        self, closed_through: str | None, watermark_last: str | None,
        all_late: bool, boundary: datetime,
    ) -> tuple[bool, datetime | None]:
        """Same contract and the same predicate as ``_ListSourceViewV1``.

        One pass over the in-memory keys (``pending_stats`` and
        ``pending_count`` already make one each per cycle); no database access.
        """
        closed = None if closed_through is None else parse_utc(closed_through)
        has_late = False
        earliest: datetime | None = None
        for entry in self._pending:
            event = entry[3]
            if entry[4]:
                read = self._reads.get(entry[1])
                receipt = _receipt_time(event, boundary, closed) if read is None else read.read_at
                earliest = receipt if earliest is None else min(earliest, receipt)
            elif (
                all_late or (closed is not None and event <= closed)
                or (watermark_last is not None and entry[0] <= watermark_last)
            ):
                has_late = True
            elif earliest is None or event < earliest:
                earliest = event
        return has_late, earliest

    def select(self, boundary_time: datetime, limit: int) -> list[_CandidateV1]:
        chosen: list[_PendingKeyV1] = []
        stale: list[str] = []
        if limit > 0:
            state = self._bridge.state
            for entry in self._pending:
                if len(chosen) >= limit:
                    break
                if entry[3] > boundary_time:
                    continue
                if state.is_processed(self._source.value, entry[1]):
                    stale.append(entry[1])
                    continue
                chosen.append(entry)
        for row_id in stale:
            self.discard(row_id)
        return self._decode(chosen)

    def _decode(self, chosen: list[_PendingKeyV1]) -> list[_CandidateV1]:
        result: list[_CandidateV1] = []
        for chunk in bounded_chunks_v1(chosen):
            rows = self._fetch_rows(tuple(entry[2] for entry in chunk))
            for entry in chunk:
                row = rows.get(entry[2])
                if row is None:
                    raise ValueError("pending index source row vanished")
                candidate = self._candidate(row)
                if (candidate.row_id != entry[1] or candidate.event_at_utc != entry[0]
                        or parse_utc(candidate.ready_at) != entry[3] or (candidate.producer_available_at is not None) != entry[4]):
                    raise ValueError("pending index source row changed after entry")
                read = self._reads.get(entry[1])
                if self._bridge.admission is not None or read is not None:
                    highwater = None if read is None else read.observation_highwater
                    candidate = replace(
                        candidate, source_rowid=entry[2],
                        durable_read_at=None if read is None else canonical_utc(read.read_at.isoformat()),
                        source_read_highwater=None if read is None else read.source_highwater,
                        read_observation_highwater=highwater if self._source is DecisionIntakeSourceV1.FUSED_SNAPSHOTS else None,
                        market_read_highwater=highwater if self._source is DecisionIntakeSourceV1.SOURCE_HISTORY else None,
                    )
                result.append(candidate)
        return result


class _FusedPendingIndexV1(_PendingIndexV1):
    table = "fused_v1_snapshots"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.chain_values: frozenset[str] = frozenset()

    def _light_rows(self, low: int, high: int) -> list[tuple]:
        return [
            (row[0], row[1], row[2]) for row in self._connection.execute(
                """SELECT rowid,snapshot_id,chain FROM fused_v1_snapshots
                   WHERE rowid>? AND rowid<=? ORDER BY rowid""", (low, high),
            )
        ]

    def _fetch_rows(self, rowids: tuple[int, ...]) -> dict[int, sqlite3.Row]:
        return {
            int(row["rid"]): row for row in self._connection.execute(
                f"""SELECT rowid AS rid,snapshot_id,snapshot_json,quality_json
                    FROM fused_v1_snapshots
                    WHERE rowid IN ({placeholders_v1(len(rowids))})""", rowids,
            )
        } if rowids else {}

    def _candidate(self, row: sqlite3.Row) -> _CandidateV1:
        return self._bridge._fused_candidate(
            row["snapshot_id"], row["snapshot_json"], row["quality_json"],
        )

    def admission_prerequisite(self, candidate: _CandidateV1, boundary: str) -> _CandidateV1 | None:
        cutoff = candidate.durable_read_at
        cutoff_time = parse_utc(cutoff)
        for entry in self._pending:
            event, _, rowid, ready, stamped, token = entry
            if event > cutoff:
                break
            if (token != candidate.token_address or rowid > candidate.market_read_highwater
                    or ready > cutoff_time):
                continue
            read = self._reads.get(entry[1])
            if stamped and (read is None or read.read_at > cutoff_time):
                continue
            prerequisite, = self._decode([entry])
            if canonical_utc(self._bridge._available_at(prerequisite, boundary)) <= cutoff:
                return prerequisite
        return None

    def _stage(self, light, processed):
        bridge, state = self._bridge, self._bridge.state
        total = 0
        chain_values: set[str] = set()
        needed: list[tuple[int, str]] = []
        for rowid, snapshot_id, chain in light:
            if _canonical_chain(chain) != bridge.chain:
                continue
            chain_values.add(chain)
            total += 1
            done = (
                snapshot_id in processed if processed is not None
                else state.is_processed(self._source.value, snapshot_id)
            )
            if not done:
                needed.append((int(rowid), snapshot_id))
        entries = []
        for chunk in bounded_chunks_v1(needed):
            rows = self._fetch_rows(tuple(rowid for rowid, _ in chunk))
            for rowid, snapshot_id in chunk:
                row = rows.get(rowid)
                if row is None or row["snapshot_id"] != snapshot_id:
                    raise ValueError("fused snapshot vanished during index entry")
                # Same per-row decode and identity checks the full scan ran.
                candidate = self._candidate(row)
                entries.append((
                    candidate.event_at_utc, candidate.row_id, rowid,
                    parse_utc(candidate.ready_at),
                    candidate.producer_available_at is not None,
                    candidate.token_address,
                ))
        return total, entries, chain_values

    def _absorb(self, chain_values: set[str]) -> None:
        if chain_values - self.chain_values:
            self.chain_values = self.chain_values | frozenset(chain_values)


class _HistoryPendingIndexV1(_PendingIndexV1):
    table = "signal_source_history_v1"

    def _light_rows(self, low: int, high: int) -> list[tuple]:
        return [
            (row[0], row[1]) for row in self._connection.execute(
                """SELECT rowid,record_id FROM signal_source_history_v1
                   WHERE chain=? AND network=? AND rowid>? AND rowid<=?
                   ORDER BY rowid""",
                (self._bridge.chain, self._bridge.network, low, high),
            )
        ]

    def _fetch_rows(self, rowids: tuple[int, ...]) -> dict[int, sqlite3.Row]:
        return {
            int(row["rid"]): row for row in self._connection.execute(
                f"""SELECT rowid AS rid,* FROM signal_source_history_v1
                    WHERE rowid IN ({placeholders_v1(len(rowids))})""", rowids,
            )
        } if rowids else {}

    def _candidate(self, row: sqlite3.Row) -> _CandidateV1:
        return self._bridge._history_candidate(row)

    def _stage(self, light, processed):
        state = self._bridge.state
        entries = []
        for chunk in bounded_chunks_v1(light):
            rows = self._fetch_rows(tuple(int(item[0]) for item in chunk))
            for rowid, record_id in chunk:
                row = rows.get(int(rowid))
                if row is None or row["record_id"] != record_id:
                    raise ValueError("source history row vanished during index entry")
                # Every row is validated (and its time parsed) on entry, as the
                # full scan did each cycle, whether or not it was processed.
                candidate = self._candidate(row)
                event_time = parse_utc(candidate.ready_at)
                done = (
                    record_id in processed if processed is not None
                    else state.is_processed(self._source.value, record_id)
                )
                if not done:
                    entries.append((
                        candidate.event_at_utc, candidate.row_id, int(rowid),
                        event_time,
                        candidate.producer_available_at is not None,
                        candidate.token_address,
                    ))
        return len(light), entries, set()


class DurableDecisionIntakeBridgeV1:
    """Bounded bridge. Source handles are always SQLite read-only handles."""

    _SCHEMAS = {
        DecisionIntakeSourceV1.CANONICAL_EVENTS: {
            "wallet_event_v1_events": {
                "event_id", "chain", "token", "timestamp", "payload",
            },
        },
        DecisionIntakeSourceV1.CANONICAL_TRADES: {
            "canonical_wallet_trade": {
                "event_id", "chain", "target_identifier",
                "block_timestamp_utc", "payload_json",
            },
        },
        DecisionIntakeSourceV1.MARKET_WATCHES: {
            "targeted_market_watch": {"watch_id", "chain", "payload_json"},
            "targeted_market_watch_trigger": {
                "watch_trigger_id", "watch_id", "registered_at_utc", "payload_json",
            },
        },
        DecisionIntakeSourceV1.LINEAGE: {
            "live_token_lineage": {"lineage_id", "state", "payload_json"},
            "functional_effect_receipt_v1": {
                "receipt_sequence", "effect_identity", "effect_kind",
                "effect_digest", "receipt_hash", "created_at_utc", "provenance_json",
            },
        },
        DecisionIntakeSourceV1.FUSED_SNAPSHOTS: {
            "fused_v1_snapshots": {
                "snapshot_id", "chain", "address", "fused_at_utc",
                "snapshot_json", "quality_json",
            },
        },
        DecisionIntakeSourceV1.SOURCE_HISTORY: {
            "signal_source_history_v1": {
                "record_id", "component", "chain", "network", "token_address",
                "observed_at_utc", "persisted_at_utc", "source_name",
                "source_version", "source_identity", "source_digest",
                "payload_json", "schema_version",
            },
        },
    }

    def __init__(
        self, *, root: str | Path, sources: DurableDecisionIntakeSourcePathsV1,
        chain: str, network: str, policy: DurableDecisionIntakePolicyV1 =
        DurableDecisionIntakePolicyV1(), risk_seed: ShadowRiskSeedV1 =
        ShadowRiskSeedV1(), allow_test_root: bool = False,
        code_head: str | None = None, capability_surfaces: tuple[object, ...] = (),
        export_interval_seconds: float | None = 0.0,
        _full_scan_reference: bool = False,
        admission: FrozenAdmissionV1 | None = None,
        strict_evidence: bool = False,
        feature_db: Path | None = None,
        supply_register: Path | None = None,
    ) -> None:
        # ``_full_scan_reference`` keeps the pre-index loaders (decode every
        # fused/history row every cycle) as a test oracle.  Production uses the
        # pending index; both must produce identical cycles.
        self._full_scan_reference = bool(_full_scan_reference)
        self._indexes: dict[DecisionIntakeSourceV1, _PendingIndexV1] = {}
        # ``triggers.jsonl`` / ``risk-contexts.json`` / the report are
        # compatibility exports of SQLite state; every in-process consumer
        # reads SQLite.  0 publishes on every cycle (default, unchanged);
        # a positive value publishes when that many seconds of cycle time
        # have passed; None publishes only on ``publish_exports`` (the
        # campaign calls it at a clean close).  The cost of a publication is
        # linear in the rows exported, so long campaigns must not pay it
        # every cycle.
        if export_interval_seconds is not None and (
            isinstance(export_interval_seconds, bool)
            or not isinstance(export_interval_seconds, (int, float))
            or not math.isfinite(float(export_interval_seconds))
            or export_interval_seconds < 0
        ):
            raise ValueError("export interval must be None or a finite non-negative number")
        self._export_interval_seconds = (
            None if export_interval_seconds is None else float(export_interval_seconds)
        )
        self._last_export_boundary: datetime | None = None
        self._last_export_counts: tuple[int, int, int] | None = None
        if not isinstance(sources, DurableDecisionIntakeSourcePathsV1):
            raise ValueError("validated source paths required")
        if not isinstance(policy, DurableDecisionIntakePolicyV1):
            raise ValueError("validated bridge policy required")
        if not isinstance(risk_seed, ShadowRiskSeedV1):
            raise ValueError("validated shadow risk seed required")
        chain_value, network_value = chain.strip().lower(), network.strip().lower()
        if (chain_value, network_value) not in {
            ("solana", "mainnet"), ("robinhood", "mainnet"),
        }:
            raise ValueError("unsupported intake chain/network scope")
        if not sources.configured():
            raise ValueError("at least one durable source is required")
        if admission is not None and (
            admission.chain != chain_value or _full_scan_reference
            or policy.trigger_every_snapshot != (admission.material_change_bps is None)
            or (admission.material_change_bps is not None
                and policy.market_material_change_bps != admission.material_change_bps)
            or {source for source, _ in sources.configured()} != {
                DecisionIntakeSourceV1.FUSED_SNAPSHOTS, DecisionIntakeSourceV1.SOURCE_HISTORY,
            }
        ):
            raise ValueError("UNSUPPORTED_ADMISSION_INTAKE_PATH")
        self.admission = admission
        self.strict_evidence = strict_evidence
        self._feature_db = feature_db
        if supply_register is not None and (
            admission is None or chain_value != "solana" or admission.launch_curve_policy != "include"
        ):
            raise ValueError("CURVE_SUPPLY_REQUIRES_SOLANA_CURVE_ADMISSION")
        self._supply_register = supply_register
        if strict_evidence and sources.source_history is not None and feature_db is None:
            raise ValueError("EVIDENCE_ACQUISITION_STORE_REQUIRED")
        assert_intake_bridge_import_surface_safe_v1()
        assert_no_forbidden_decision_intake_capability_v1(*capability_surfaces)
        self.paths = DurableDecisionIntakeBridgePathsV1.create(
            root, allow_test_root=allow_test_root,
        )
        self.paths.root.mkdir(parents=True, exist_ok=True)
        self.sources, self.chain, self.network = sources, chain_value, network_value
        self.policy, self.risk_seed = policy, risk_seed
        self.code_head = code_head or _code_head()
        self.run_id = self.paths.root.name
        self._connections: dict[DecisionIntakeSourceV1, sqlite3.Connection] = {}
        self._skipped_processed: dict[DecisionIntakeSourceV1, int] = {}
        self._fused_chain_values: frozenset[str] = frozenset()
        output_paths = {
            value.resolve() for value in (
                self.paths.history_db, self.paths.state_db,
            )
        }
        try:
            for source, path in sources.configured():
                if path in output_paths or _within(path, self.paths.root):
                    raise ValueError("source databases must be outside the output root")
                self._connections[source] = self._open_source(source, path)
            if admission is not None:
                observation_highwater_v1(self._connections[DecisionIntakeSourceV1.FUSED_SNAPSHOTS])
        except BaseException:
            for connection in self._connections.values():
                connection.close()
            raise
        self.writer_lock = RuntimeLock(self.paths.writer_lock)
        self.writer_lock.acquire()
        try:
            self.history = SignalSourceHistoryStoreV1(self.paths.history_db)
            self.state = DecisionIntakeBridgeStateStoreV1(
                self.paths.state_db, policy_digest=policy.policy_digest,
                risk_seed_digest=risk_seed.seed_digest,
                admission_profile_digest=None if admission is None else admission.digest,
                strict_evidence=self.strict_evidence,
            )
        except BaseException:
            if hasattr(self, "history"):
                self.history.close()
            self.writer_lock.release()
            for connection in self._connections.values():
                connection.close()
            raise
        # Timing breakdown of the latest process_cycle (observation only; never
        # part of telemetry, state or any digest).
        self.last_cycle_profile: dict[str, Any] = {}
        self._started_at = _utc_now()
        self._rss_initial = psutil.Process().memory_info().rss
        metadata = {
            "schema_version": INTAKE_BRIDGE_SCHEMA_V1,
            "run_id": self.run_id, "pid": os.getpid(), "code_head": self.code_head,
            "started_at_utc": self._started_at, "chain": self.chain,
            "network": self.network, "shadow_only": True,
            "execution_enabled": False, "policy_digest": policy.policy_digest,
            "risk_seed_digest": risk_seed.seed_digest,
            "sources": {source.value: str(path) for source, path in sources.configured()},
        }
        _atomic_json(self.paths.start, metadata)
        _atomic_json(self.paths.pid, {
            "schema_version": INTAKE_BRIDGE_SCHEMA_V1, "run_id": self.run_id,
            "pid": os.getpid(), "started_at_utc": self._started_at,
        })

    @classmethod
    def _open_source(
        cls, source: DecisionIntakeSourceV1, path: Path,
    ) -> sqlite3.Connection:
        if not path.is_file():
            raise ValueError(f"SOURCE_DB_UNAVAILABLE:{source.value}")
        connection = sqlite3.connect(
            f"file:{path.as_posix()}?mode=ro", uri=True, timeout=30,
        )
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA query_only=ON")
            if int(connection.execute("PRAGMA query_only").fetchone()[0]) != 1:
                raise ValueError("read-only source guard did not engage")
            for table, columns in cls._SCHEMAS[source].items():
                actual = {
                    row[1] for row in connection.execute(f"PRAGMA table_info({table})")
                }
                if not columns <= actual:
                    raise ValueError(f"SOURCE_SCHEMA_MISMATCH:{source.value}:{table}")
            return connection
        except BaseException:
            connection.close()
            raise

    @staticmethod
    def _history_record(row: sqlite3.Row) -> SignalSourceHistoryRecordV1:
        return SignalSourceHistoryRecordV1(
            row["record_id"], row["component"], row["chain"], row["network"],
            row["token_address"], row["observed_at_utc"], row["persisted_at_utc"],
            row["source_name"], row["source_version"], row["source_identity"],
            row["source_digest"], json.loads(row["payload_json"]),
            row["schema_version"],
        )

    def _load_events(self, connection: sqlite3.Connection) -> list[_CandidateV1]:
        result = []
        for row in connection.execute(
            """SELECT event_id,payload FROM wallet_event_v1_events
               ORDER BY timestamp,event_id""",
        ):
            event = CanonicalWalletEventV1.from_dict(json.loads(row["payload"]))
            if _canonical_chain(event.chain) != self.chain:
                continue
            if event.event_id != row["event_id"]:
                raise ValueError("canonical event identity mismatch")
            binding = SignalSourceBindingV1(
                self.chain, self.network, event.token_address, event.observed_at_utc,
                "canonical_wallet_events", event.schema_version, event.event_id,
                (event,), canonical_source_digest((event,)),
            )
            result.append(_CandidateV1(
                DecisionIntakeSourceV1.CANONICAL_EVENTS, event.event_id,
                canonical_digest(event.to_dict()), self.chain, self.network,
                event.token_address, event.observed_at_utc,
                (ShadowDecisionTriggerKindV1.ACTIVITY,), event.event_id,
                (_HistoryWriteV1("activity", binding),),
                {"event_id": event.event_id, "tx_hash": event.tx_hash},
            ))
        return result

    def _load_trades(self, connection: sqlite3.Connection) -> list[_CandidateV1]:
        result = []
        for row in connection.execute(
            """SELECT event_id,payload_json FROM canonical_wallet_trade
               ORDER BY block_timestamp_utc,event_id""",
        ):
            trade = CanonicalWalletTradeV1.from_dict(json.loads(row["payload_json"]))
            if _canonical_chain(trade.chain) != self.chain:
                continue
            token = trade.target.asset.identifier
            if trade.event_id != row["event_id"] or token is None:
                raise ValueError("canonical trade identity/token mismatch")
            binding = SignalSourceBindingV1(
                self.chain, self.network, token, trade.block_timestamp_utc,
                "canonical_wallet_trades", trade.schema_version, trade.event_id,
                (trade,), canonical_source_digest((trade,)),
            )
            result.append(_CandidateV1(
                DecisionIntakeSourceV1.CANONICAL_TRADES, trade.event_id,
                canonical_digest(trade.to_dict()), self.chain, self.network, token,
                trade.block_timestamp_utc,
                (ShadowDecisionTriggerKindV1.CANONICAL_TRADE,), trade.event_id,
                (_HistoryWriteV1("activity", binding),),
                {"event_id": trade.event_id, "tx_hash": trade.tx_hash,
                 "trade_type": trade.trade_type},
            ))
        return result

    @staticmethod
    def _watch_historical_at_trigger(watch: TargetedMarketWatchV1) -> bool:
        return (
            watch.state == "ACTIVE" and watch.last_attempt_at_utc is None
            and watch.last_success_at_utc is None
            and watch.successful_observation_count == 0
            and watch.failed_attempt_count == 0
            and watch.trigger_timestamp_utc <= watch.created_at_utc
        )

    def _load_watches(self, connection: sqlite3.Connection) -> list[_CandidateV1]:
        if not self.policy.trigger_watch_creation:
            return []
        result = []
        rows = connection.execute(
            """SELECT t.watch_trigger_id,t.payload_json trigger_json,
                      w.payload_json watch_json
               FROM targeted_market_watch_trigger t
               JOIN targeted_market_watch w ON w.watch_id=t.watch_id
               ORDER BY t.registered_at_utc,t.watch_trigger_id""",
        )
        for row in rows:
            raw_trigger = json.loads(row["trigger_json"])
            expected = raw_trigger.pop("watch_trigger_id", None)
            trigger = TargetedMarketWatchTriggerV1(**raw_trigger)
            watch = TargetedMarketWatchV1.from_dict(json.loads(row["watch_json"]))
            if _canonical_chain(watch.chain) != self.chain:
                continue
            token = watch.asset.identifier
            if (expected or trigger.watch_trigger_id) != row["watch_trigger_id"] \
                    or trigger.watch_id != watch.watch_id or token is None:
                raise ValueError("market watch trigger identity mismatch")
            history: tuple[_HistoryWriteV1, ...] = ()
            if self._watch_historical_at_trigger(watch):
                binding = SignalSourceBindingV1(
                    self.chain, self.network, token, watch.created_at_utc,
                    "targeted_market_watch", watch.schema_version, watch.watch_id,
                    (watch,), canonical_source_digest((watch,)),
                )
                history = (_HistoryWriteV1("market_watch", binding),)
            result.append(_CandidateV1(
                DecisionIntakeSourceV1.MARKET_WATCHES, trigger.watch_trigger_id,
                canonical_digest(trigger.to_dict()), self.chain, self.network, token,
                trigger.registered_at_utc,
                (ShadowDecisionTriggerKindV1.MARKET_WATCH_TRIGGER,),
                trigger.watch_trigger_id, history,
                {"watch_id": watch.watch_id, "trigger_type": trigger.trigger_type,
                 "history_point_in_time_safe": bool(history)},
            ))
        return result

    def _load_lineage(self, connection: sqlite3.Connection) -> list[_CandidateV1]:
        lineages = {
            row["lineage_id"]: LiveTokenLineageWatchV1.from_dict(
                json.loads(row["payload_json"])
            ) for row in connection.execute(
                "SELECT lineage_id,payload_json FROM live_token_lineage"
            )
        }
        result = []
        rows = connection.execute(
            """SELECT receipt_sequence,effect_identity,effect_digest,receipt_hash,
                      created_at_utc,provenance_json
               FROM functional_effect_receipt_v1
               WHERE effect_kind='LINEAGE_STATE_TRANSITION'
               ORDER BY created_at_utc,receipt_sequence"""
        )
        for row in rows:
            matching = [
                lineage for lineage_id, lineage in lineages.items()
                if row["effect_identity"].startswith(lineage_id + ":")
            ]
            if len(matching) != 1:
                raise ValueError("lineage transition identity mismatch")
            lineage = matching[0]
            if _canonical_chain(lineage.chain) != self.chain:
                continue
            token = lineage.asset.identifier
            if token is None:
                raise ValueError("lineage token identity missing")
            payload = {
                "lineage_id": lineage.lineage_id, "state": lineage.state,
                "reason_codes": lineage.reason_codes,
            }
            suffix = f":{lineage.state}:{canonical_effect_digest(payload)}"
            if (not row["effect_identity"].endswith(suffix)
                    or row["effect_digest"] != canonical_effect_digest(payload)):
                # Current mutable state cannot reconstruct this historical transition.
                continue
            binding = SignalSourceBindingV1(
                self.chain, self.network, token, row["created_at_utc"],
                "live_token_lineage", lineage.schema_version, lineage.lineage_id,
                (lineage,), canonical_source_digest((lineage,)),
            )
            provenance = json.loads(row["provenance_json"])
            result.append(_CandidateV1(
                DecisionIntakeSourceV1.LINEAGE, row["receipt_hash"],
                row["effect_digest"], self.chain, self.network, token,
                row["created_at_utc"],
                (ShadowDecisionTriggerKindV1.LINEAGE_TRANSITION,),
                row["effect_identity"], (_HistoryWriteV1("lineage", binding),),
                {"lineage_id": lineage.lineage_id,
                 "receipt_sequence": int(row["receipt_sequence"]),
                 "effect_identity": row["effect_identity"],
                 "effect_digest": row["effect_digest"], "state": lineage.state,
                 "reason_codes": list(lineage.reason_codes),
                 "provenance": provenance},
            ))
        return result

    def _fused_candidate(
        self, snapshot_id: str, snapshot_json: str, quality_json: str,
    ) -> _CandidateV1:
        candidate = self.fused_candidate_for_scope(
            self.chain, self.network, snapshot_id, snapshot_json, quality_json,
        )
        if self.admission is not None:
            candidate = replace(candidate, event_at_utc=canonical_utc(candidate.event_at_utc))
        return candidate

    @classmethod
    def fused_candidate_for_scope(
        cls, chain: str, network: str, snapshot_id: str, snapshot_json: str, quality_json: str,
        *, legacy_receipt: bool = False,
    ) -> _CandidateV1:
        """Fully decode and validate one stored fused snapshot row."""
        candidate = fused_snapshot_candidate_from_payloads(snapshot_json, quality_json)
        snapshot = candidate.snapshot
        if (
            snapshot.identity.snapshot_id != snapshot_id
            or _canonical_chain(snapshot.identity.chain) != chain
        ):
            raise ValueError("fused snapshot identity mismatch")
        token = snapshot.identity.address
        digest = canonical_source_digest(snapshot)
        field_provenance = not legacy_receipt and has_field_provenance_v1(snapshot)
        histories = []
        for component in ("market", "liquidity", "holder", "activity"):
            metric_binding = component in {"holder", "activity"}
            projection = None
            payload = snapshot
            if legacy_receipt and metric_binding:
                payload = cls._legacy_fused_metrics(snapshot, component)
                if not payload:
                    continue
            elif not legacy_receipt:
                projection = project_fused_v1(snapshot, component)
                if projection is None and (field_provenance or metric_binding):
                    continue
                if metric_binding:
                    payload = projection.values
            histories.append(_HistoryWriteV1(component, SignalSourceBindingV1(
                chain, network, token, projection.observed_at_utc if field_provenance else snapshot.time.fused_at_utc,
                f"canonical_fused_{component}_metrics" if metric_binding else "canonical_fused_snapshot",
                FUSED_PROJECTION_VERSION if field_provenance else snapshot.provenance.fusion_version,
                projection.source_identity if metric_binding and field_provenance else snapshot_id, payload,
                canonical_source_digest(payload) if metric_binding else digest,
                projection_references=projection.references if field_provenance else None,
            )))
        return _CandidateV1(
            DecisionIntakeSourceV1.FUSED_SNAPSHOTS,
            snapshot.identity.snapshot_id, digest, chain, network,
            token, snapshot.time.fused_at_utc,
            (ShadowDecisionTriggerKindV1.MARKET_SNAPSHOT,
             ShadowDecisionTriggerKindV1.LIQUIDITY_SNAPSHOT),
            snapshot.identity.snapshot_id, tuple(histories),
            {"snapshot_id": snapshot.identity.snapshot_id}, snapshot,
            producer_available_at=None if legacy_receipt else snapshot.time.available_at_utc,
        )

    @classmethod
    def _legacy_fused_metrics(cls, snapshot, component):
        fields = ("holder_count",) if component == "holder" else ACTIVITY_FIELDS
        values = {}
        for name in fields:
            value = cls._metric(snapshot, name)
            if value is None or value < 0:
                continue
            if name.endswith(("_count", "_count_24h")):
                if not value.is_integer():
                    continue
                value = int(value)
            values[name] = value
        return values

    def _load_fused_full(
        self, connection: sqlite3.Connection,
    ) -> tuple[list[_CandidateV1], int]:
        # Reference path (tests only): decodes every unprocessed row each cycle.
        # Processed rows only count as scanned duplicates.
        result = []
        processed = self.state.processed_row_ids(
            DecisionIntakeSourceV1.FUSED_SNAPSHOTS.value,
        )
        skipped = 0
        chain_values: set[str] = set()
        rows = connection.execute(
            """SELECT snapshot_id,chain,snapshot_json,quality_json
               FROM fused_v1_snapshots ORDER BY fused_at_utc,snapshot_id""",
        )
        for row in rows:
            if _canonical_chain(row["chain"]) != self.chain:
                continue
            chain_values.add(row["chain"])
            if row["snapshot_id"] in processed:
                skipped += 1
                continue
            result.append(self._fused_candidate(
                row["snapshot_id"], row["snapshot_json"], row["quality_json"],
            ))
        self._fused_chain_values = frozenset(chain_values)
        return result, skipped

    @classmethod
    def _history_candidate(cls, row: sqlite3.Row, *, legacy_receipt: bool = False) -> _CandidateV1:
        """Fully decode and validate one stored source-history row."""
        record = cls._history_record(row)
        # Decode now so malformed durable history fails before watermark advance.
        decode_signal_source_payload_v1(record.component, record.payload)
        producer = None if legacy_receipt else record.payload.get("producer_available_at_utc")
        if producer is not None and producer != record.persisted_at_utc:
            raise ValueError("source history producer availability mismatch")
        return _CandidateV1(
            DecisionIntakeSourceV1.SOURCE_HISTORY, record.record_id,
            record.source_digest, record.chain, record.network,
            record.token_address, record.persisted_at_utc,
            (ShadowDecisionTriggerKindV1.SOURCE_UPDATE,), record.record_id,
            (_HistoryWriteV1(record.component, record=record),),
            {"record_id": record.record_id, "component": record.component,
             "source_identity": record.source_identity},
            producer_available_at=(record.persisted_at_utc
                                   if not legacy_receipt and "fused_projection" in record.payload else producer),
        )

    def _load_history_full(self, connection: sqlite3.Connection) -> list[_CandidateV1]:
        # Reference path (tests only): decodes every row of the chain each cycle.
        rows = connection.execute(
            """SELECT * FROM signal_source_history_v1
               WHERE chain=? AND network=?
               ORDER BY persisted_at_utc,record_id""", (self.chain, self.network),
        )
        return [self._history_candidate(row) for row in rows]

    def _load_candidates(self) -> dict[DecisionIntakeSourceV1, Any]:
        """One per-cycle view per configured source (see ``_ListSourceViewV1``)."""
        loaders = {
            DecisionIntakeSourceV1.CANONICAL_EVENTS: self._load_events,
            DecisionIntakeSourceV1.CANONICAL_TRADES: self._load_trades,
            DecisionIntakeSourceV1.MARKET_WATCHES: self._load_watches,
            DecisionIntakeSourceV1.LINEAGE: self._load_lineage,
        }
        self._skipped_processed = {}
        views: dict[DecisionIntakeSourceV1, Any] = {}
        for source, connection in self._connections.items():
            if source in loaders:
                views[source] = _ListSourceViewV1(self, source, loaders[source](connection))
            elif self._full_scan_reference:
                if source is DecisionIntakeSourceV1.FUSED_SNAPSHOTS:
                    candidates, skipped = self._load_fused_full(connection)
                    self._skipped_processed[source] = skipped
                    views[source] = _ListSourceViewV1(self, source, candidates, skipped)
                else:
                    views[source] = _ListSourceViewV1(
                        self, source, self._load_history_full(connection),
                    )
            else:
                index = self._indexes.get(source)
                if index is None:
                    index = (
                        _FusedPendingIndexV1 if source is DecisionIntakeSourceV1.FUSED_SNAPSHOTS
                        else _HistoryPendingIndexV1
                    )(self, source, connection)
                    self._indexes[source] = index
                index.refresh()
                if source is DecisionIntakeSourceV1.FUSED_SNAPSHOTS:
                    self._fused_chain_values = index.chain_values
                    self._skipped_processed[source] = index.duplicates()
                views[source] = index
        return views

    def _plan_frontier_cut(
        self, boundary: str, loaded: dict[DecisionIntakeSourceV1, Any],
    ) -> FrontierCutV1:
        """Derive the cycle's frontier cut from ``_available_at`` (call after the writes).

        A trigger created in a later cycle gets ``evaluated_at_utc`` from
        ``_available_at(row, boundary')`` with ``boundary' >= boundary``:

        * ``boundary'`` when the row's event time is ``<= closed_through_utc``
          of the frontier (parsed times), or its source is bootstrapped and the
          raw event string is ``<=`` the source watermark (``last_event_at_utc``,
          the same string comparison ``_available_at`` makes; a bootstrapped
          source without watermark treats every row so).  Both thresholds only
          ever grow, so judging with today's values is conservative.  Such a
          "late-type" row projects ``boundary`` (a lower bound; ``boundary'``
          is strictly larger unless a caller repeats a boundary).
        * its own event time otherwise.

        ``P`` is the minimum projection over every row still pending after the
        writes (rows beyond the boundary included: they project their event
        time, which is above the boundary).  No trigger created later can have
        ``evaluated_at_utc < P``.  Rows not visible yet are covered by the same
        rule: they either project at least ``boundary`` or their event time,
        which exceeds the new ``closed_through_utc`` (they were not late-type).

        * ``P > boundary`` (or no pending row): the cut is the boundary,
          inclusive.  With an empty backlog this is exactly the old rule
          "close every durable trigger" because no trigger is later than the
          boundary of its own cycle.
        * ``P <= boundary``: the cut is strictly below ``P``; the persisted
          bound is ``P - 1us`` so ``closed_through_utc`` keeps meaning
          "inclusive" for ``_available_at`` and a pending row exactly at
          ``P`` keeps its own event time instead of being shifted to a boundary.

        Monotonicity: when constrained by a non-late row, its event time is
        above the old ``closed_through_utc`` (otherwise it would be late-type),
        hence ``P - 1us >= old``; when constrained by a late-type row,
        ``P == boundary >= old`` fails only if a caller repeated a boundary,
        in which case the state refuses the regression (fail closed).
        """
        meta = self.state.publication_frontier_meta()
        closed_old = None if meta is None else canonical_utc(meta["closed_through_utc"])
        boundary_time = parse_utc(boundary)
        any_late = False
        earliest: datetime | None = None
        for source, view in loaded.items():
            watermark = self.state.watermark(source.value)
            watermark_last: str | None = None
            all_late = False
            if watermark["bootstrap_complete"]:
                watermark_last = watermark["last_event_at_utc"]
                all_late = watermark_last is None
            has_late, first = view.pending_projection(
                closed_old, watermark_last, all_late, boundary_time,
            )
            any_late = any_late or has_late
            if first is not None and (earliest is None or first < earliest):
                earliest = first
        projections = []
        if any_late:
            projections.append(boundary_time)
        if earliest is not None:
            projections.append(earliest)
        if not projections or min(projections) > boundary_time:
            return FrontierCutV1(boundary, False, boundary)
        projected = min(projections)
        through = canonical_utc((projected - timedelta(microseconds=1)).isoformat())
        return FrontierCutV1(through, True, canonical_utc(projected.isoformat()))

    def _available_at(self, candidate: _CandidateV1, boundary: str) -> str:
        if getattr(candidate, "durable_read_at", None) is not None:
            return candidate.durable_read_at
        frontier = self.state.publication_frontier_meta()
        if getattr(candidate, "producer_available_at", None) is not None:
            closed = None if frontier is None else parse_utc(frontier["closed_through_utc"])
            return canonical_utc(_receipt_time(parse_utc(candidate.producer_available_at), parse_utc(boundary), closed).isoformat())
        if (
            frontier is not None
            and parse_utc(candidate.event_at_utc)
            <= parse_utc(frontier["closed_through_utc"])
        ):
            # The source row became durable only after this prefix closed.  Its
            # availability is this cycle boundary, never its older event time.
            return boundary
        watermark = self.state.watermark(candidate.source.value)
        if (watermark["bootstrap_complete"]
                and (watermark["last_event_at_utc"] is None
                     or candidate.event_at_utc <= watermark["last_event_at_utc"])):
            return boundary
        return candidate.event_at_utc

    @staticmethod
    def _metric(snapshot: Any, name: str) -> float | None:
        feature = snapshot.features.get(name)
        if feature is None or feature.availability is not Availability.VALUE:
            return None
        value = feature.value
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            try:
                value = float(value)
            except (TypeError, ValueError):
                return None
        value = float(value)
        return value if math.isfinite(value) else None

    def _snapshot_plan(
        self, candidate: _CandidateV1,
    ) -> tuple[tuple[ShadowDecisionTriggerKindV1, ...], tuple[dict[str, Any], ...]]:
        return self._plan_snapshot(
            candidate, trigger_every_snapshot=self.policy.trigger_every_snapshot,
            material_change_bps=self.policy.market_material_change_bps,
            baseline=self.state.snapshot_baseline,
        )

    @staticmethod
    def _plan_snapshot(candidate, *, trigger_every_snapshot, material_change_bps, baseline):
        if candidate.fused_snapshot is None:
            return candidate.trigger_kinds, ()
        plans = []
        triggers = []
        metric_names = {
            "market": ("price_usd", "market_cap_usd"),
            "liquidity": ("liquidity_usd",),
        }
        kinds = {
            "market": ShadowDecisionTriggerKindV1.MARKET_SNAPSHOT,
            "liquidity": ShadowDecisionTriggerKindV1.LIQUIDITY_SNAPSHOT,
        }
        for component in ("market", "liquidity"):
            metrics = {
                name: DurableDecisionIntakeBridgeV1._metric(candidate.fused_snapshot, name)
                for name in metric_names[component]
            }
            prior = baseline(component, candidate.chain, candidate.network, candidate.token_address)
            material = trigger_every_snapshot or prior is None
            if prior is not None and not material:
                for name, current in metrics.items():
                    old = prior["metrics"].get(name)
                    if (old is None) != (current is None):
                        material = True
                        break
                    if old is not None and current is not None:
                        denominator = abs(float(old))
                        change = math.inf if denominator == 0 and current != old else (
                            0.0 if denominator == 0 else
                            abs(current - float(old)) / denominator * 10_000.0
                        )
                        if change >= material_change_bps:
                            material = True
                            break
            if material:
                triggers.append(kinds[component])
                plans.append({
                    "component": component, "chain": candidate.chain,
                    "network": candidate.network,
                    "token_address": candidate.token_address,
                    "snapshot_id": candidate.row_id,
                    "snapshot_at_utc": candidate.event_at_utc,
                    "metrics": metrics,
                })
        return tuple(triggers), tuple(plans)

    def _admission_verdict(self, candidate: _CandidateV1, available: str, highwater: int | None,
                           market_highwater: int | None, *, market_parent=None,
                           supply_register=None, mint_supply_highwater=None) -> dict[str, Any]:
        if candidate.fused_snapshot is not None:
            market = self._connections[DecisionIntakeSourceV1.FUSED_SNAPSHOTS]
            prior = self.state.latest_snapshot_admission(
                candidate.token_address, canonical_utc(candidate.event_at_utc), candidate.row_id, available,
            )
            return snapshot_admission_v1(
                self.admission, market, candidate.fused_snapshot, None if prior is None else prior["verdict"],
                highwater=highwater, evaluated_at_utc=available,
                supply_register=supply_register, mint_supply_highwater=mint_supply_highwater,
            )
        record = candidate.history[0].record
        if market_parent is not None:
            return acquisition_admission_v1(record, self.state.snapshot_admission_parent(
                market_parent, source_highwater=market_highwater,
            ))
        cutoff = acquisition_snapshot_cutoff_v1(record, available)
        latest = self.state.latest_snapshot_admission(
            candidate.token_address, cutoff, "\uffff", cutoff, source_highwater=market_highwater,
        )
        return acquisition_admission_v1(record, latest)

    def _capture_history(self, write: _HistoryWriteV1, available: str) -> str:
        if write.record is not None:
            record = write.record
            projected = "fused_projection" in record.payload
            copy_at_receipt = projected or "producer_available_at_utc" in record.payload
            if projected:
                prior = self.history.projection_at_or_before(
                    component=record.component, chain=record.chain, network=record.network,
                    token_address=record.token_address, source_identity=record.source_identity, evaluated_at_utc=available,
                )
                if prior is not None:
                    if prior.payload != record.payload or prior.observed_at_utc != record.observed_at_utc:
                        raise ValueError("source projection identity conflict")
                    return prior.record_id
            return self.history.append(
                component=record.component, chain=record.chain,
                network=record.network, token_address=record.token_address,
                observed_at_utc=record.observed_at_utc,
                persisted_at_utc=available if copy_at_receipt else record.persisted_at_utc,
                source_name=record.source_name, source_version=record.source_version,
                source_identity=record.source_identity, payload=record.payload,
            )
        assert write.binding is not None
        binding = write.binding
        if write.component in {"holder", "activity"} and binding.projection_references is not None:
            prior = self.history.projection_at_or_before(
                component=write.component, chain=binding.chain, network=binding.network,
                token_address=binding.token_address, source_identity=binding.source_identity, evaluated_at_utc=available,
            )
            if prior is not None:
                expected = encode_signal_source_payload_v1(write.component, binding.payload)
                expected["fused_projection"] = binding.projection_references
                if prior.payload != expected or prior.observed_at_utc != binding.observed_at_utc:
                    raise ValueError("fused projection identity conflict")
                return prior.record_id
        if write.component == "activity" and not isinstance(binding.payload, Mapping):
            prior = self.history.latest_at_or_before(
                component="activity", chain=binding.chain, network=binding.network,
                token_address=binding.token_address, evaluated_at_utc=available,
            )
            decoded = () if prior is None else decode_signal_source_payload_v1(
                "activity", prior.payload,
            )
            # Provider activity metrics and canonical wallet events are two
            # explicit evidence shapes.  Never coerce metric names into event
            # identities when a canonical event snapshot follows one.
            old = () if isinstance(decoded, Mapping) else tuple(decoded)
            keyed = {row.event_id: row for row in (*old, *tuple(binding.payload))}
            payload = tuple(sorted(
                keyed.values(), key=lambda row: (
                    row.block_timestamp_utc, row.schema_version, row.event_id,
                ),
            ))
            binding = SignalSourceBindingV1(
                binding.chain, binding.network, binding.token_address,
                max(row.block_timestamp_utc for row in payload), binding.source_name,
                binding.source_version, binding.source_identity, payload,
                canonical_source_digest(payload),
            )
        return append_signal_source_snapshot_v1(
            self.history, component=write.component, source=binding,
            persisted_at_utc=available,
        )

    def _has_materializable_history(
        self, *, token_address: str, evaluated_at_utc: str,
    ) -> bool:
        return self.history.has_any_at_or_before(
            chain=self.chain, network=self.network,
            token_address=token_address, evaluated_at_utc=evaluated_at_utc,
        )

    def _latest_fused_at_or_before(self, token: str, at_utc: str) -> Any | None:
        connection = self._connections.get(DecisionIntakeSourceV1.FUSED_SNAPSHOTS)
        if connection is None:
            return None
        # The chain predicate lets SQLite use the (chain,address,fused_at_utc)
        # index; filtering on address alone scanned the table per trigger.
        chains = sorted(self._fused_chain_values | {self.chain})
        rows = connection.execute(
            f"""SELECT snapshot_json,quality_json FROM fused_v1_snapshots INDEXED BY idx_fused_v1_snapshots_identity_time
               WHERE chain IN ({",".join("?" * len(chains))})
                 AND address=? AND julianday({FUSED_AVAILABLE_SQL})<=julianday(?)
                 AND json_extract(snapshot_json,'$.time.available_at_utc') IS NULL
               ORDER BY fused_at_utc DESC,snapshot_id DESC""",
            (*chains, token, at_utc),
        )
        for row in rows:
            snapshot = fused_snapshot_candidate_from_payloads(row[0], row[1]).snapshot
            if (_canonical_chain(snapshot.identity.chain) == self.chain
                    and parse_utc(snapshot.time.available_at_utc or snapshot.time.fused_at_utc) <= parse_utc(at_utc)):
                return snapshot
        return None

    def _risk_record(
        self, trigger: ShadowDecisionTriggerV1,
    ) -> dict[str, Any]:
        missing = list(self.risk_seed.missing_fields())
        identity = RiskIdentityV1(
            trigger.chain, trigger.network, trigger.token_address,
        )
        market_references, liquidity, market_at, liquidity_at = history_risk_inputs_v1(self.history, trigger)
        snapshot = None if market_references or trigger.history_cut is not None else self._latest_fused_at_or_before(
            trigger.token_address, trigger.evaluated_at_utc,
        )
        if snapshot is not None:
            market_at = snapshot.time.fused_at_utc
            feature = snapshot.features.get("liquidity_usd")
            if (feature is not None
                    and feature.availability is Availability.VALUE
                    and feature.value is not None and feature.unit == "USD"):
                liquidity = MoneyValueV1(feature.value, "USD")
                liquidity_at = feature.source_observed_at or market_at
            price = snapshot.features.get("price_usd")
            if price is not None and price.source_digest is not None:
                market_at = price.source_observed_at if price.availability is Availability.VALUE else None
        fee_kind = (
            FeeKindV1.SOLANA_FEE if trigger.chain == "solana"
            else FeeKindV1.NOT_APPLICABLE
        )
        market = MarketRiskContextV1(
            identity, liquidity, None, market_at,
            liquidity_at,
            None, None, fee_kind, None, None,
        )
        for field, value in (
            (RiskMissingFieldV1.LIQUIDITY, market.liquidity),
            (RiskMissingFieldV1.QUOTE_OBSERVED_AT, market.quote_observed_at_utc),
            (RiskMissingFieldV1.EXPECTED_SLIPPAGE_BPS,
             market.expected_slippage_bps),
            (RiskMissingFieldV1.EXPECTED_PRICE_IMPACT_BPS,
             market.expected_price_impact_bps),
            (RiskMissingFieldV1.MARKET_SNAPSHOT_FRESHNESS,
             market.market_observed_at_utc),
            (RiskMissingFieldV1.LIQUIDITY_SNAPSHOT_FRESHNESS,
             market.liquidity_observed_at_utc),
        ):
            if value is None:
                missing.append(field.value)
        if fee_kind is not FeeKindV1.NOT_APPLICABLE and market.fee_cost is None:
            missing.append(RiskMissingFieldV1.FEE_OR_GAS_ESTIMATE.value)
        provenance = {
            "source_identity": self.risk_seed.source_identity,
            "risk_seed_schema": self.risk_seed.schema_version,
            "risk_seed_digest": self.risk_seed.seed_digest,
            "requested_exposure_semantics": "SHADOW_HYPOTHETICAL_EXPOSURE",
            "shadow_only": True, "execution_enabled": False,
        }
        if market_references:
            provenance["market_source_records"] = market_references
        if trigger.history_cut is not None:
            provenance["history_cut"] = trigger.history_cut
        if self.risk_seed.complete:
            position = PositionRiskContextV1(
                identity, self.risk_seed.requested_exposure,
                self.risk_seed.current_token_exposure,
                self.risk_seed.position_exists,
                self.risk_seed.last_exit_at_utc, self.risk_seed.last_reject_at_utc,
                self.risk_seed.last_risk_block_at_utc,
            )
            payload = {
                "system": SystemRiskContextV1(
                    self.risk_seed.kill_switch_enabled, False,
                ).to_dict(),
                "portfolio": self.risk_seed.portfolio.to_dict(),
                "market": market.to_dict(), "position": position.to_dict(),
                "provenance": provenance,
            }
        else:
            known_fields = {
                "system": {
                    "execution_enabled": False,
                    **({} if self.risk_seed.kill_switch_enabled is None else {
                        "kill_switch_enabled": self.risk_seed.kill_switch_enabled,
                    }),
                },
                "portfolio": None if self.risk_seed.portfolio is None
                else self.risk_seed.portfolio.to_dict(),
                "market": market.to_dict(),
                "position": {
                    "identity": identity.to_dict(),
                    "requested_exposure": None
                    if self.risk_seed.requested_exposure is None
                    else self.risk_seed.requested_exposure.to_dict(),
                    "current_token_exposure": None
                    if self.risk_seed.current_token_exposure is None
                    else self.risk_seed.current_token_exposure.to_dict(),
                    "position_exists": self.risk_seed.position_exists,
                    "last_exit_at_utc": self.risk_seed.last_exit_at_utc,
                    "last_reject_at_utc": self.risk_seed.last_reject_at_utc,
                    "last_risk_block_at_utc": self.risk_seed.last_risk_block_at_utc,
                },
            }
            payload = {"known_fields": known_fields, "provenance": provenance}
        context_identity = {
            "schema_version": RISK_CONTEXT_EXPORT_SCHEMA_V1,
            "trigger_id": trigger.trigger_id, "chain": trigger.chain,
            "network": trigger.network, "token_address": trigger.token_address,
            "available_at_utc": trigger.evaluated_at_utc,
            "risk_seed_digest": self.risk_seed.seed_digest,
            "payload": payload,
        }
        return {
            "context_id": canonical_digest(context_identity),
            "trigger_id": trigger.trigger_id, "chain": trigger.chain,
            "network": trigger.network, "token_address": trigger.token_address,
            "available_at_utc": trigger.evaluated_at_utc,
            "complete": self.risk_seed.complete,
            "missing_fields": tuple(sorted(set(missing))), "payload": payload,
        }

    def _emit_warning(
        self, code: DecisionIntakeWarningCodeV1, *, cycle: int,
        recorded_at_utc: str, context: dict[str, Any], key: str = "global",
    ) -> bool:
        latest = self.state.latest_warning_cycle(code)
        if latest is not None and cycle - latest < self.policy.warning_cooldown_cycles:
            return False
        warning_id = canonical_digest({
            "schema_version": INTAKE_WARNING_SCHEMA_V1, "code": code.value,
            "cycle": cycle, "key": key, "context": context,
        })
        payload = {
            "schema_version": INTAKE_WARNING_SCHEMA_V1,
            "warning_id": warning_id, "cycle": cycle,
            "recorded_at_utc": recorded_at_utc, "code": code.value,
            "context": context,
        }
        if self.state.append_warning(
            warning_id=warning_id, cycle=cycle, recorded_at_utc=recorded_at_utc,
            code=code, context=context,
        ):
            _append_jsonl(self.paths.warnings, payload)
            return True
        return False

    def _export_due(self, boundary: str) -> bool:
        if self._last_export_boundary is None:
            if (
                self._export_interval_seconds is None
                and self.paths.trigger_jsonl.is_file()
                and self.paths.risk_context_json.is_file()
            ):
                # Restart of a run that already published both files: no
                # in-run consumer reads them (every reader uses SQLite) and
                # ``publish_exports`` refreshes them at the clean close, so
                # the linear-cost first-cycle export is skipped.
                return False
            return True  # the first cycle always publishes, so the files exist
        if self._export_interval_seconds == 0.0:
            return True
        if self._export_interval_seconds is None:
            return False
        elapsed = (_parse_boundary(boundary) - self._last_export_boundary).total_seconds()
        return elapsed >= self._export_interval_seconds

    def _maybe_export(self, *, cycle: int, recorded_at_utc: str, should_yield=None) -> dict[str, Any]:
        self._published_this_cycle = self._export_due(recorded_at_utc)
        if self._published_this_cycle:
            if should_yield is not None:
                return self._export(cycle=cycle, recorded_at_utc=recorded_at_utc, should_yield=should_yield)
            return self._export(cycle=cycle, recorded_at_utc=recorded_at_utc)
        if self._last_export_boundary is None:
            # Restart skip: leave ``_last_export_counts`` None so the clean
            # close still sees the exports as stale and republishes them, and
            # mark the first cycle as handled so later cycles do not export.
            self._last_export_boundary = _parse_boundary(recorded_at_utc)
        triggers, complete, incomplete = self.state.export_counts()
        return {
            "triggers": triggers, "risk_complete": complete,
            "risk_incomplete": incomplete, "trigger_publication_retries": 0,
        }

    def exports_stale(self) -> bool:
        """True when SQLite state has rows the published files do not."""
        return self._last_export_counts != self.state.export_counts()

    def publish_exports(self, *, evaluated_at_utc: str | None = None) -> dict[str, Any]:
        """Publish the compatibility exports now if they are stale (or absent).

        Called by the campaign at a clean close so ``triggers.jsonl``,
        ``risk-contexts.json`` and the report equal the final SQLite state.
        """
        boundary = canonical_utc(evaluated_at_utc or _utc_now())
        if not self.exports_stale() and self.paths.risk_context_json.is_file() \
                and self.paths.trigger_jsonl.is_file():
            # The report also carries processed-row stats, warnings and history
            # counts that change without any new trigger; refresh it (cheap).
            self.write_report(evaluated_at_utc=boundary)
            return {"published": False}
        export = self._export(cycle=self.state.current_cycle(), recorded_at_utc=boundary)
        self.write_report(evaluated_at_utc=boundary)
        return {"published": True, **export}

    def _export(self, *, cycle: int, recorded_at_utc: str, should_yield=None) -> dict[str, Any]:
        counts = self.state.export_counts()
        publication_retries = _atomic_stream(
            self.paths.trigger_jsonl, (line + "\n" for line in self.state.iter_trigger_json()),
            should_yield=should_yield,
        )
        if publication_retries:
            self._emit_warning(
                DecisionIntakeWarningCodeV1.TRIGGER_PUBLICATION_RETRY,
                cycle=cycle, recorded_at_utc=recorded_at_utc,
                context={
                    "path": str(self.paths.trigger_jsonl),
                    "retry_count": publication_retries,
                },
            )
        # This bridge is the only writer of its state, so the counts taken
        # before streaming describe exactly what was published.
        _atomic_stream(
            self.paths.risk_context_json,
            _risk_context_document_chunks(
                (_risk_export_item(row) for row in self.state.iter_risk_records(complete=True)),
                (_risk_export_item(row) for row in self.state.iter_risk_records(complete=False)),
            ),
            replace_attempts=None,  # shared helper default: 10 s bounded retry
            # The previous writer used Path.write_text, i.e. the platform line
            # ending; keep the file byte-identical on every platform.
            newline=None,
            should_yield=should_yield,
        )
        self._last_export_boundary = _parse_boundary(recorded_at_utc)
        self._last_export_counts = counts
        return {
            "triggers": counts[0], "risk_complete": counts[1],
            "risk_incomplete": counts[2],
            "trigger_publication_retries": publication_retries,
        }

    @staticmethod
    def _missing_field_frequency(rows: Iterable[dict[str, Any]]) -> dict[str, int]:
        frequency: dict[str, int] = {}
        for row in rows:
            for field in row["missing_fields"]:
                frequency[field] = frequency.get(field, 0) + 1
        return dict(sorted(frequency.items()))

    def process_cycle(
        self, *, evaluated_at_utc: str, downstream_pending: int = 0,
        should_yield: Callable[[], bool] | None = None,
        receipt_clock: Callable[[], str] | None = None,
    ) -> dict[str, Any]:
        with self.pinned_cycle() as process:
            return process(
                evaluated_at_utc=evaluated_at_utc, downstream_pending=downstream_pending,
                should_yield=should_yield, receipt_clock=receipt_clock,
            )

    @contextmanager
    def pinned_cycle(self):
        """Hold the source views until this bridge has captured its inputs."""
        # BEGIN alone does not establish a SQLite read snapshot. Read the
        # producer tables before sampling the receipt clock, then keep those
        # same views through selection and admission.
        with ExitStack() as snapshots:
            highwaters = {}
            for source, table in (
                (DecisionIntakeSourceV1.FUSED_SNAPSHOTS, _FusedPendingIndexV1.table),
                (DecisionIntakeSourceV1.SOURCE_HISTORY, _HistoryPendingIndexV1.table),
            ):
                connection = self._connections.get(source)
                if connection is not None:
                    connection.execute("BEGIN")
                    snapshots.callback(connection.rollback)
                    highwaters[source] = connection.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {table}").fetchone()[0]

            feature = None
            if self._feature_db is not None:
                feature = sqlite3.connect(self._feature_db.resolve().as_uri() + "?mode=ro", uri=True)
                snapshots.callback(feature.close)
                feature.row_factory = sqlite3.Row
                feature.execute("BEGIN")
                feature.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()

            supply = supply_top = None
            if self._supply_register is not None:
                supply = sqlite3.connect(self._supply_register.resolve().as_uri() + "?mode=ro", uri=True)
                snapshots.callback(supply.close)
                supply.execute("BEGIN")
                supply_top = supply_highwater(supply)

            def process(*, evaluated_at_utc, downstream_pending=0, should_yield=None, receipt_clock=None):
                boundary = canonical_utc(evaluated_at_utc)
                if receipt_clock is not None:
                    received_at = canonical_utc(receipt_clock())
                    if received_at < boundary:
                        return {"clock_behind": True}
                    boundary = received_at
                result = self._process_source_snapshot(
                    boundary=boundary, downstream_pending=downstream_pending, should_yield=should_yield,
                    source_snapshots=snapshots,
                    reserve_receipts=receipt_clock is not None or self.admission is not None or self.strict_evidence,
                    market_highwater=highwaters.get(DecisionIntakeSourceV1.FUSED_SNAPSHOTS), feature=feature,
                    supply=supply, supply_top=supply_top,
                )
                if DecisionIntakeSourceV1.SOURCE_HISTORY in highwaters:
                    result["acquired_highwater"] = highwaters[DecisionIntakeSourceV1.SOURCE_HISTORY]
                if DecisionIntakeSourceV1.FUSED_SNAPSHOTS in highwaters:
                    result["market_highwater"] = highwaters[DecisionIntakeSourceV1.FUSED_SNAPSHOTS]
                return result

            yield process

    def _process_source_snapshot(
        self, *, boundary: str, downstream_pending: int, should_yield: Callable[[], bool] | None,
        source_snapshots: ExitStack,
        reserve_receipts: bool, market_highwater: int | None, feature=None, supply=None, supply_top=None,
    ) -> dict[str, Any]:
        if type(downstream_pending) is not int or downstream_pending < 0:
            raise ValueError("downstream pending must be nonnegative")
        cycle = self.state.next_cycle()
        started = time.perf_counter_ns()
        scanned: dict[str, int] = {}
        selected: list[_CandidateV1] = []
        last_selected_source: DecisionIntakeSourceV1 | None = None
        backlog = 0
        duplicates = 0
        paused = downstream_pending >= self.policy.downstream_pending_limit
        lap = StageLapV1()
        loaded = self._load_candidates()
        boundary_time = parse_utc(boundary)
        if reserve_receipts:
            frontier = self.state.publication_frontier_meta()
            closed = None if frontier is None else parse_utc(frontier["closed_through_utc"])
            for view in loaded.values():
                if isinstance(view, _PendingIndexV1):
                    view.freeze_receipts(boundary_time, closed, market_highwater if self.admission is not None else None)
        if should_yield is not None and should_yield():
            return {"deadline_reached": True}
        lap.mark("load_candidates")
        oldest_pending_event: Any = None
        for source, view in loaded.items():
            scanned[source.value] = view.scanned()
            duplicates += view.duplicates()
            count, oldest = view.pending_stats(boundary_time)
            backlog += count
            if oldest is not None and (
                oldest_pending_event is None or oldest < oldest_pending_event
            ):
                oldest_pending_event = oldest
        if paused:
            self._emit_warning(
                DecisionIntakeWarningCodeV1.DOWNSTREAM_QUEUE_FULL, cycle=cycle,
                recorded_at_utc=boundary,
                context={"downstream_pending": downstream_pending,
                         "limit": self.policy.downstream_pending_limit},
            )
            self._emit_warning(
                DecisionIntakeWarningCodeV1.INTAKE_PAUSED, cycle=cycle,
                recorded_at_utc=boundary, context={"backlog": backlog},
            )
        else:
            last = self.state.last_source()
            order = list(_SOURCE_ORDER)
            if last in {item.value for item in order}:
                index = next(i for i, item in enumerate(order) if item.value == last)
                order = order[index + 1:] + order[:index + 1]
            for source in order:
                view = loaded.get(source)
                # The cycle stops as soon as max_rows_per_cycle is reached, so
                # at most that many rows are ever kept from this source.
                additions = [] if view is None else view.select(
                    boundary_time, min(
                        self.policy.batch_per_source,
                        self.policy.max_rows_per_cycle - len(selected),
                    ),
                )
                selected.extend(additions)
                if additions:
                    last_selected_source = source
                if len(selected) >= self.policy.max_rows_per_cycle:
                    selected = selected[:self.policy.max_rows_per_cycle]
                    break
        selected.sort(key=lambda row: row.order_key)
        inflight = (self.state.admission_inflight() if self.admission is not None else
                    self.state.history_capture() if self.strict_evidence else None)
        if inflight is not None and not paused:
            source = DecisionIntakeSourceV1(inflight["source_name"])
            retry = loaded[source].inflight_candidate(inflight)
            selected = [retry, *(row for row in selected if (row.source, row.row_id) != (source, retry.row_id))]
            selected = selected[:self.policy.max_rows_per_cycle]
        lap.mark("selection_backlog")
        emitted = 0
        captured = 0
        risk_created = 0
        point_in_time_rejections = 0
        identity_mismatches = 0
        source_latencies: dict[str, float] = {}
        available_ns = 0
        record_ns = 0
        event_to_intake: list[float] = []
        positions = {(row.source, row.row_id): index for index, row in enumerate(selected)}
        for index, candidate in enumerate(selected):
            if should_yield is not None and should_yield():
                return {"deadline_reached": True}
            row_started = time.perf_counter_ns()
            if inflight is None and self.admission is not None and candidate.market_read_highwater is not None:
                prerequisite = loaded[DecisionIntakeSourceV1.FUSED_SNAPSHOTS].admission_prerequisite(candidate, boundary)
                if prerequisite is not None:
                    position = positions.pop((prerequisite.source, prerequisite.row_id), None)
                    if position is not None and position > index:
                        selected[position] = candidate
                    candidate = prerequisite
            available = inflight["available_at_utc"] if inflight is not None else self._available_at(candidate, boundary)
            market_parent = None
            if self.strict_evidence and candidate.source is DecisionIntakeSourceV1.SOURCE_HISTORY:
                # The final and its fused parent can reach intake in different cycles.
                parent = acquisition_history_parent_v1(feature, candidate.history[0].record)
                if parent is None:
                    if inflight is not None:
                        raise ValueError("EVIDENCE_HISTORY_CAPTURE_PARENT_MISSING")
                    continue
                available = max(available, parent["evaluated_at_utc"])
                market_parent = parent["market_id"]
                if market_parent is not None:
                    received = self.state.processed_at(DecisionIntakeSourceV1.FUSED_SNAPSHOTS.value, market_parent)
                    if received is None:
                        if inflight is not None:
                            raise ValueError("EVIDENCE_HISTORY_CAPTURE_PARENT_MISSING")
                        continue
                    available = max(available, received)
            available_ns += time.perf_counter_ns() - row_started
            if parse_utc(available) > parse_utc(boundary):
                point_in_time_rejections += 1
                if inflight is not None:
                    break
                continue
            verdict = None
            admission_reservation = None
            if self.admission is not None:
                available = canonical_utc(available)
                if inflight is None:
                    highwater = candidate.read_observation_highwater
                    if candidate.fused_snapshot is not None and highwater is None:
                        highwater = observation_highwater_v1(self._connections[DecisionIntakeSourceV1.FUSED_SNAPSHOTS])
                    # History is written to its own SQLite DB. Keep the original
                    # availability boundary if we crash before the intake commit.
                    inflight = {
                        "source_name": candidate.source.value, "source_row_id": candidate.row_id,
                        "source_rowid": candidate.source_rowid, "source_digest": candidate.source_digest,
                        "available_at_utc": available, "observation_highwater": highwater,
                        **({"mint_supply_highwater": supply_top}
                           if supply is not None and candidate.fused_snapshot is not None else {}),
                        **({"source_read_highwater": candidate.source_read_highwater}
                           if candidate.source_read_highwater is not None else {}),
                        **({"market_read_highwater": candidate.market_read_highwater}
                           if candidate.market_read_highwater is not None else {}),
                    }
                    admission_reservation = inflight
                supply_cut = inflight.get("mint_supply_highwater")
                if supply is not None and candidate.fused_snapshot is not None and (
                    type(supply_cut) is not int or not 0 <= supply_cut <= supply_top
                ):
                    raise ValueError("MINT_SUPPLY_HIGHWATER_INVALID")
                verdict = self._admission_verdict(
                    candidate, available, inflight["observation_highwater"], inflight.get("market_read_highwater"),
                    market_parent=market_parent, supply_register=supply, mint_supply_highwater=supply_cut,
                )
            admitted = verdict is None or verdict["state"] == "ADMITTED"
            kinds, baselines = self._snapshot_plan(candidate) if admitted else ((), ())
            history_ids = []
            writes = candidate.history if admitted or not self.strict_evidence else ()
            if writes and admission_reservation is not None:
                # Only a cross-store write needs a separately durable reservation.
                self.state.reserve_admission_source(admission_reservation)
                admission_reservation = None
            if self.strict_evidence and writes and inflight is None:
                # Resume this source first if the history write outlives the source receipt.
                inflight = {
                    "source_name": candidate.source.value, "source_row_id": candidate.row_id,
                    "source_rowid": candidate.source_rowid, "source_digest": candidate.source_digest,
                    "available_at_utc": canonical_utc(available),
                }
                self.state.reserve_history_capture(inflight)
            for write in writes:
                try:
                    history_ids.append(self._capture_history(write, available))
                    captured += 1
                except BaseException:
                    self._emit_warning(
                        DecisionIntakeWarningCodeV1.SOURCE_HISTORY_CAPTURE_FAILED,
                        cycle=cycle, recorded_at_utc=boundary,
                        context={"source": candidate.source.value,
                                 "row_id": candidate.row_id,
                                 "component": write.component},
                        key=candidate.row_id,
                    )
                    raise
            if (not candidate.history and not self._has_materializable_history(
                    token_address=candidate.token_address,
                    evaluated_at_utc=available)):
                identity_mismatches += 1
                self._emit_warning(
                    DecisionIntakeWarningCodeV1.POINT_IN_TIME_REJECTED,
                    cycle=cycle, recorded_at_utc=boundary,
                    context={"source": candidate.source.value,
                             "row_id": candidate.row_id,
                             "reason": "NO_POINT_IN_TIME_MATERIALIZABLE_SOURCE"},
                    key=candidate.row_id,
                )
                kinds = ()
            history_cut = self.history.input_cut() if verdict is not None or self.strict_evidence else None
            market_snapshot_id = None if verdict is None else (
                candidate.row_id if candidate.fused_snapshot is not None else verdict["snapshot_id"]
            )
            if self.strict_evidence and candidate.fused_snapshot is not None:
                market_snapshot_id = candidate.row_id
            try:
                triggers = tuple(intake_trigger_v1(
                    source=candidate.source.value, row_id=candidate.row_id, identity=candidate.trigger_identity,
                    chain=candidate.chain, network=candidate.network, token=candidate.token_address,
                    kind=kind, available=available, source_digest=candidate.source_digest, history_cut=history_cut,
                    market_snapshot_id=market_snapshot_id,
                ) for kind in kinds)
            except BaseException:
                self._emit_warning(
                    DecisionIntakeWarningCodeV1.TRIGGER_IDENTITY_INVALID,
                    cycle=cycle, recorded_at_utc=boundary,
                    context={"source": candidate.source.value,
                             "row_id": candidate.row_id}, key=candidate.row_id,
                )
                raise
            risk_records = tuple(self._risk_record(trigger) for trigger in triggers)
            record_started = time.perf_counter_ns()
            new_triggers, new_risks = self.state.record_source(
                source_name=candidate.source.value, source_row_id=candidate.row_id,
                source_digest=candidate.source_digest,
                source_event_at_utc=candidate.event_at_utc,
                available_at_utc=available,
                metadata={**candidate.metadata, "history_record_ids": history_ids},
                triggers=triggers, risk_records=risk_records,
                snapshot_baselines=baselines,
                admission_reservation=admission_reservation,
                admission=None if verdict is None else {
                    "source_name": candidate.source.value, "source_row_id": candidate.row_id,
                    "source_rowid": candidate.source_rowid, "source_digest": candidate.source_digest,
                    "chain": self.chain, "network": self.network, "token_address": candidate.token_address,
                    "event_at_utc": canonical_utc(candidate.event_at_utc), "available_at_utc": available,
                    "profile_digest": self.admission.digest, "verdict": verdict,
                    "trigger_ids": sorted(trigger.trigger_id for trigger in triggers),
                    "history_record_ids": history_ids,
                    "history_cut": history_cut,
                    "market_snapshot_id": market_snapshot_id,
                    **({"source_read_highwater": inflight["source_read_highwater"]}
                       if "source_read_highwater" in inflight else {}),
                    **({"market_read_highwater": inflight["market_read_highwater"]}
                       if "market_read_highwater" in inflight else {}),
                    **({"snapshot_baselines": {item["component"]: item["metrics"] for item in baselines}}
                       if self.admission.material_change_bps is not None else {}),
                },
            )
            inflight = None
            record_ns += time.perf_counter_ns() - record_started
            loaded[candidate.source].discard(candidate.row_id)
            try:
                event_to_intake.append(
                    (parse_utc(boundary) - parse_utc(candidate.event_at_utc)).total_seconds()
                )
            except Exception:  # noqa: BLE001 - observation only
                pass
            emitted += new_triggers
            risk_created += new_risks
            if risk_records and any(not row["complete"] for row in risk_records):
                self._emit_warning(
                    DecisionIntakeWarningCodeV1.RISK_CONTEXT_INCOMPLETE,
                    cycle=cycle, recorded_at_utc=boundary,
                    context={"source": candidate.source.value,
                             "row_id": candidate.row_id,
                             "missing_fields": list(risk_records[0]["missing_fields"])},
                    key=candidate.row_id,
                )
            source_latencies[candidate.source.value] = (
                source_latencies.get(candidate.source.value, 0.0)
                + (time.perf_counter_ns() - row_started) / 1_000_000.0
            )
        source_snapshots.close()
        if should_yield is not None and should_yield():
            return {"deadline_reached": True}
        lap.mark("writes")
        lap.add("writes.available_at", available_ns / 1e9)
        lap.add("writes.record_source", record_ns / 1e9)
        if last_selected_source is not None:
            self.state.set_last_source(last_selected_source.value)
        remaining_backlog = 0
        for source, view in loaded.items():
            remaining = view.pending_count(boundary_time)
            if not remaining and not paused:
                self.state.mark_bootstrap_complete(source.value)
            remaining_backlog += remaining
        lap.mark("post_select_backlog")
        watermarks = self.state.watermarks()
        lap.mark("watermark_stats")
        configured_sources = {source.value for source in self._connections}
        bootstrapped = {
            row["source_name"] for row in watermarks if row["bootstrap_complete"]
        }
        publication_frontier = None
        frontier_cut: FrontierCutV1 | None = None
        coverage = None if self.admission is None else {
            source.value: view.covered_rowid() for source, view in loaded.items()
        }
        if not paused and configured_sources.issubset(bootstrapped):
            # B8: the backlog no longer gates the close.  The frontier closes
            # the chronological prefix no pending row can still enter.
            frontier_cut = self._plan_frontier_cut(boundary, loaded)
            publication_frontier = self.state.close_publication_frontier(
                closed_through_utc=frontier_cut.closed_through_utc,
                producer_closed_at_utc=boundary, closed_prefix=True,
                should_yield=should_yield,
                admission_coverage=coverage,
            )
            if publication_frontier is None:
                return {"deadline_reached": True}
        elif coverage is not None:
            self.state.record_admission_coverage(coverage)
        lap.mark("frontier_close")
        try:
            if should_yield is not None:
                export = self._maybe_export(cycle=cycle, recorded_at_utc=boundary, should_yield=should_yield)
            else:
                export = self._maybe_export(cycle=cycle, recorded_at_utc=boundary)
        except _BridgePublicationDeferred:
            return {"deadline_reached": True}
        if should_yield is not None and should_yield():
            return {"deadline_reached": True}
        lap.mark("export")
        stats = self.state.stats()
        lap.mark("stats")
        telemetry = {
            "schema_version": INTAKE_TELEMETRY_SCHEMA_V1,
            "cycle": cycle, "timestamp_utc": boundary, "shadow_only": True,
            "execution_enabled": False, "rows_scanned_by_source": scanned,
            "rows_selected": len(selected), "triggers_emitted": emitted,
            "triggers_by_type": stats["triggers_by_type"],
            "duplicates": duplicates,
            "source_history_captured": captured,
            "risk_contexts_created": risk_created,
            "risk_contexts_complete": stats["risk_contexts_complete"],
            "risk_contexts_incomplete": stats["risk_contexts_incomplete"],
            "missing_risk_fields": list(self.risk_seed.missing_fields()),
            "missing_risk_field_frequency": self.state.missing_field_frequency(),
            "watermarks": stats["watermarks"], "backlog": remaining_backlog,
            "publication_frontier": publication_frontier,
            **self._frontier_cut_telemetry(frontier_cut, publication_frontier),
            "downstream_pending": downstream_pending, "intake_paused": paused,
            "point_in_time_rejections": point_in_time_rejections,
            "identity_mismatches": identity_mismatches,
            "source_latency_ms": {
                key: round(value, 6) for key, value in sorted(source_latencies.items())
            },
            "cycle_duration_ms": round(
                (time.perf_counter_ns() - started) / 1_000_000.0, 6,
            ),
            "rss_bytes": psutil.Process().memory_info().rss,
            **export,
        }
        lap.mark("telemetry_build")
        backlog_series = self.state.recent_telemetry_backlogs(
            self.policy.warning_repeat_cycles - 1,
        ) + [remaining_backlog]
        if (len(backlog_series) >= self.policy.warning_repeat_cycles
                and all(right > left for left, right in zip(
                    backlog_series, backlog_series[1:], strict=False,
                ))):
            self._emit_warning(
                DecisionIntakeWarningCodeV1.INTAKE_BACKLOG_GROWING,
                cycle=cycle, recorded_at_utc=boundary,
                context={"backlog_series": backlog_series},
            )
        self.state.append_telemetry(cycle, boundary, telemetry)
        _append_jsonl(self.paths.telemetry, telemetry)
        lap.mark("telemetry_write")
        if self._published_this_cycle:
            self.write_report(evaluated_at_utc=boundary)
        lap.mark("report")
        self._record_cycle_profile(
            lap, boundary=boundary, backlog=backlog,
            remaining_backlog=remaining_backlog,
            oldest_pending_event=oldest_pending_event,
            event_to_intake=event_to_intake,
            frontier_closed=publication_frontier is not None,
        )
        return telemetry

    def _frontier_cut_telemetry(
        self, cut: FrontierCutV1 | None, frontier: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Observation only: never raises, never feeds a decision."""
        result: dict[str, Any] = {
            "frontier_cut_utc": None, "frontier_cut_constrained": None,
            "frontier_closed_through_utc": None, "frontier_closed_triggers": None,
            "durable_triggers_not_closed": None,
        }
        try:
            if cut is not None:
                result["frontier_cut_utc"] = cut.cut_utc
                result["frontier_cut_constrained"] = cut.constrained
            if frontier is not None:
                closed = int(frontier["durable_trigger_count"])
                result["frontier_closed_through_utc"] = frontier["closed_through_utc"]
                result["frontier_closed_triggers"] = closed
                result["durable_triggers_not_closed"] = max(
                    0, int(self.state.stats()["trigger_count"]) - closed,
                )
        except Exception:  # noqa: BLE001 - observation only
            pass
        return result

    def _record_cycle_profile(
        self, lap: StageLapV1, *, boundary: str, backlog: int,
        remaining_backlog: int, oldest_pending_event: Any,
        event_to_intake: list[float], frontier_closed: bool,
    ) -> None:
        """Expose the timing breakdown of the cycle just finished (never raises)."""
        try:
            oldest_age = None if oldest_pending_event is None else round(max(
                0.0, (parse_utc(boundary) - oldest_pending_event).total_seconds(),
            ), 3)
            self.last_cycle_profile = {
                "stages": lap.snapshot(), "total_s": round(lap.total(), 6),
                "backlog_start": backlog, "backlog_end": remaining_backlog,
                "oldest_pending_event_age_s": oldest_age,
                "frontier_closed": frontier_closed,
                "event_to_intake_s": summarize_values(event_to_intake),
            }
        except Exception:  # noqa: BLE001
            self.last_cycle_profile = {}

    def freeze_existing_publication_frontier(
        self, *, evaluated_at_utc: str,
    ) -> dict[str, Any]:
        """Close the exact already-recorded trigger set without source intake.

        Finalization calls this only after its admission barrier.  Unlike
        ``process_cycle`` it never loads configured source databases, captures
        history, creates triggers, or advances a source watermark.  It merely
        makes the complete durable trigger table replayable as one immutable
        cumulative prefix.
        """
        boundary = canonical_utc(evaluated_at_utc)
        before = self.state.publication_frontier()
        frontier = self.state.close_publication_frontier(
            closed_through_utc=boundary, producer_closed_at_utc=boundary,
            freeze_admission_capture=self.strict_evidence and self.admission is not None,
        )
        return {
            "schema_version": "m3m3-decision-intake-final-frontier/v1",
            "chain": self.chain,
            "boundary_utc": boundary,
            "before_count": (
                0 if before is None else int(before["durable_trigger_count"])
            ),
            "after_count": int(frontier["durable_trigger_count"]),
            "generation": int(frontier["generation"]),
            "identity_digest": str(frontier["identity_digest"]),
            "source_admissions": 0,
        }

    def write_report(self, *, evaluated_at_utc: str | None = None) -> dict[str, Any]:
        trigger_count, risk_complete, risk_incomplete = self.state.export_counts()
        summary = self.state.report_aggregates()
        connection = sqlite3.connect(self.paths.history_db)
        try:
            history_count = int(connection.execute(
                "SELECT COUNT(*) FROM signal_source_history_v1"
            ).fetchone()[0])
        finally:
            connection.close()
        report = {
            "schema_version": INTAKE_REPORT_SCHEMA_V1, "run_id": self.run_id,
            "code_head": self.code_head,
            "evaluated_at_utc": canonical_utc(evaluated_at_utc or _utc_now()),
            "shadow_only": True, "execution_enabled": False,
            "trigger_count": trigger_count,
            "tokens": summary["tokens"],
            "source_types": summary["source_types"],
            "history_records": history_count,
            "risk_contexts_complete": risk_complete,
            "risk_contexts_incomplete": risk_incomplete,
            "expected_defer_reasons": summary["expected_defer_reasons"],
            "missing_risk_field_frequency": self.state.missing_field_frequency(),
            "date_range": {"first": summary["first"], "last": summary["last"]},
            "state": self.state.stats(), "warnings": self.state.warnings(),
            "rss_initial_bytes": self._rss_initial,
            "rss_current_bytes": psutil.Process().memory_info().rss,
            "state_db_bytes": self.paths.state_db.stat().st_size,
        }
        _atomic_json(self.paths.report, report)
        return report

    def close(self, *, clean: bool = False) -> None:
        """Close the bridge; ``clean`` records the state store's clean-close marker.

        Callers pass ``clean=True`` only on a normal shutdown (no exception in
        flight).  Default and every error path keep the plain close.
        """
        self.history.close()
        if clean:
            self.state.close_clean()
        else:
            self.state.close()
        for connection in self._connections.values():
            connection.close()
        self.writer_lock.release()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close(clean=exc_type is None)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="durable-decision-intake-bridge")
    parser.add_argument("--shadow", action="store_true", required=True)
    parser.add_argument("--execution-disabled", action="store_true", required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--chain", default="solana")
    parser.add_argument("--network", default="mainnet")
    parser.add_argument("--canonical-events-db", type=Path)
    parser.add_argument("--canonical-trades-db", type=Path)
    parser.add_argument("--market-watches-db", type=Path)
    parser.add_argument("--lineage-db", type=Path)
    parser.add_argument("--fused-snapshots-db", type=Path)
    parser.add_argument("--source-history-db", type=Path)
    parser.add_argument("--shadow-risk-seed-json", type=Path)
    parser.add_argument("--evaluated-at", required=True, help="Earliest cycle time for live source reads")
    bounds = parser.add_mutually_exclusive_group(required=True)
    bounds.add_argument("--duration", type=float)
    bounds.add_argument("--max-cycles", type=int)
    parser.add_argument("--cycle-interval", type=float, default=0.0)
    parser.add_argument("--batch-per-source", type=int, default=100)
    parser.add_argument("--max-rows-per-cycle", type=int, default=500)
    parser.add_argument("--downstream-pending", type=int, default=0)
    parser.add_argument("--downstream-pending-limit", type=int, default=1_000)
    parser.add_argument("--market-material-change-bps", type=float, default=100.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _build_parser().parse_args(argv)
    if not arguments.shadow or not arguments.execution_disabled:
        raise ShadowDecisionRuntimeSafetyErrorV1(
            "CLI requires --shadow --execution-disabled"
        )
    if arguments.max_cycles is not None and arguments.max_cycles < 1:
        raise ValueError("max cycles must be positive")
    if arguments.duration is not None and (
        not math.isfinite(arguments.duration) or arguments.duration <= 0
    ):
        raise ValueError("duration must be finite and positive")
    if not math.isfinite(arguments.cycle_interval) or arguments.cycle_interval < 0:
        raise ValueError("cycle interval must be finite and nonnegative")
    sources = DurableDecisionIntakeSourcePathsV1(
        canonical_events=arguments.canonical_events_db,
        canonical_trades=arguments.canonical_trades_db,
        market_watches=arguments.market_watches_db,
        lineage=arguments.lineage_db,
        fused_snapshots=arguments.fused_snapshots_db,
        source_history=arguments.source_history_db,
    )
    policy = DurableDecisionIntakePolicyV1(
        batch_per_source=arguments.batch_per_source,
        max_rows_per_cycle=arguments.max_rows_per_cycle,
        downstream_pending_limit=arguments.downstream_pending_limit,
        market_material_change_bps=arguments.market_material_change_bps,
    )
    risk_seed = ShadowRiskSeedV1()
    if arguments.shadow_risk_seed_json is not None:
        risk_seed = ShadowRiskSeedV1.from_dict(json.loads(
            arguments.shadow_risk_seed_json.read_text(encoding="utf-8")
        ))
    with DurableDecisionIntakeBridgeV1(
        root=arguments.output_root, sources=sources, chain=arguments.chain,
        network=arguments.network, policy=policy, risk_seed=risk_seed,
    ) as bridge:
        started = time.monotonic()
        cycles = 0
        while True:
            if arguments.max_cycles is not None and cycles >= arguments.max_cycles:
                break
            if arguments.duration is not None and time.monotonic() - started >= arguments.duration:
                break
            telemetry = bridge.process_cycle(
                evaluated_at_utc=arguments.evaluated_at,
                downstream_pending=arguments.downstream_pending,
                receipt_clock=_utc_now if arguments.fused_snapshots_db or arguments.source_history_db else None,
            )
            cycles += 1
            if telemetry.get("clock_behind") or telemetry["backlog"] == 0:
                break
            if arguments.cycle_interval:
                time.sleep(arguments.cycle_interval)
    return 0


__all__ = [
    "EXECUTION_ENABLED", "SHADOW_ONLY", "DurableDecisionIntakeBridgePathsV1",
    "DurableDecisionIntakeBridgeV1", "assert_intake_bridge_import_surface_safe_v1",
    "assert_no_forbidden_decision_intake_capability_v1",
    "validate_decision_intake_root_v1",
]


if __name__ == "__main__":
    raise SystemExit(main())
