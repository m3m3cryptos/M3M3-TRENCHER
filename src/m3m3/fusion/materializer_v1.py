"""Continuous, append-only materialization of canonical fused V1 snapshots.

The materializer has no provider client and no link to ML, signals, risk, or
trading.  It consumes immutable ``shadow_v1_*`` evidence, stores only new
deterministic ``fused_v1_*`` snapshots, and can be stopped cooperatively.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import time
from typing import Callable, Iterable

from m3m3.core.config import DATA_DIR
from m3m3.data_contract import QualityState
from m3m3.decision.evidence_provenance_contract_v1 import (
    EVIDENCE_PROVENANCE_KEY, EvidenceTimeV1, evidence_provenance_version_v1,
)
from m3m3.decision.signal_contract_v1 import canonical_utc
from m3m3.fusion.v1 import (
    DIRECT_FEATURE_NAMES,
    TOKEN_INFO_SOURCE_IDENTIFIER,
    FusionPolicyV1,
    FUSION_ANCHOR_SOURCE_IDENTIFIERS,
    LegacyFusionSourceWindow,
    SourceObservation,
    fuse_observations,
    is_fusion_anchor,
)
from m3m3.ingestion.market_provider_v1 import MarketProviderWarningCodeV1
from m3m3.storage.evidence_provenance_comparison_v1 import (
    COMPARISON_MINIMUM_FREE_DISK_ENV, DEFAULT_MINIMUM_FREE_DISK_BYTES, attempt_comparison_v1,
    compare_market_page_v1, comparison_enabled_v1,
)
from m3m3.storage.fused_v1 import (
    append_fused_snapshot,
    ensure_fused_v1_schema,
    load_shadow_source_observations,
    open_fused_v1,
)
from m3m3.storage.shadow_v1 import emit_market_provider_warning_v1


DEFAULT_FUSION_LOG_FILE = DATA_DIR / "shadow" / "m3m3_shadow_v1_fusion.log"
DEFAULT_FUSION_INTERVAL_SECONDS = 30
DEFAULT_MAX_SOURCE_AGE_SECONDS = 120.0
MIN_FUSION_INTERVAL_SECONDS = 15
EVIDENCE_PROVENANCE_VERSION_ENV = "M3M3_EVIDENCE_PROVENANCE_VERSION"
FUSION_PAGE_ROWS = 512
FUSION_CYCLE_BUDGET_SECONDS = 10.0
FUSION_SQLITE_BUSY_SECONDS = 0.1
FUSION_WRITER_HANDOFF_SECONDS = 0.75
# Stop starting work before the wall limit so the last SQLite write and the
# cursor commit have time to finish, including a WAL autocheckpoint.
FUSION_CYCLE_FINISH_SECONDS = 1.25


@dataclass
class MaterializationCycleResult:
    """Non-sensitive results for one append-only fusion cycle."""

    anchors_considered: int = 0
    candidates: int = 0
    persisted: int = 0
    already_materialized: int = 0
    liquidity_recoveries: int = 0
    quality_counts: dict[str, int] = field(
        default_factory=lambda: {state.value: 0 for state in QualityState}
    )
    errors: int = 0
    insufficient_inputs: int = 0
    pending: bool = False


@dataclass
class FusionCycleCursor:
    """Track a frozen source cut until its anchors have been visited."""

    completed_through: int = 0
    through: int | None = None
    before: tuple[int, str, str] | None = None
    saw_anchor: bool = False
    groups_without_anchors: int = 0


_PROGRESS_SCHEMA = """CREATE TABLE IF NOT EXISTS fused_v1_worker_progress (
    policy_hash TEXT NOT NULL, anchor_limit INTEGER NOT NULL,
    history TEXT NOT NULL, fresh TEXT NOT NULL, PRIMARY KEY (policy_hash,anchor_limit)
)"""


class _FusionInterrupted(Exception):
    pass


@contextmanager
def _interruptible_read(connection, should_stop):
    # Limit filesystem polling by the SQLite VM during large reads.
    next_check = 0.0

    def progress():
        nonlocal next_check
        now = time.monotonic()
        if now < next_check:
            return 0
        next_check = now + 0.025
        return int(should_stop())

    connection.set_progress_handler(progress, 2000)
    try:
        yield
    except sqlite3.OperationalError as exc:
        if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT and should_stop():
            raise _FusionInterrupted from exc
        raise
    finally:
        connection.set_progress_handler(None, 0)


class _UtcFormatter(logging.Formatter):
    converter = time.gmtime


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def configure_logging(log_file: Path, *, level: str = "INFO") -> logging.Logger:
    """Use an isolated logger so the fusion log never shares collector handlers."""
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("m3m3.fusion.materializer_v1")
    logger.setLevel(getattr(logging, level.upper()))
    logger.propagate = False
    if logger.handlers:
        return logger
    formatter = _UtcFormatter("%(asctime)sZ %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S")
    stream = logging.StreamHandler()
    stream.setFormatter(formatter)
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(stream)
    logger.addHandler(file_handler)
    return logger


def _safe_error(exc: BaseException) -> str:
    text = " ".join(str(exc).split())[:1000]
    return re.sub(
        r"(?i)(api[_-]?key|authorization|bearer|token)\s*([=:])\s*\S+",
        r"\1\2[REDACTED]",
        text,
    )


def _source_groups(sources: Iterable[SourceObservation]) -> dict[tuple[str, str], list[SourceObservation]]:
    groups: dict[tuple[str, str], list[SourceObservation]] = defaultdict(list)
    for source in sources:
        groups[(source.chain, source.address)].append(source)
    return groups


def _anchor_sort_key(source: SourceObservation) -> tuple[str, str]:
    return (source.captured_at_utc, source.observation_id)


def _iter_fusion_anchors(
    groups: dict[tuple[str, str], list[SourceObservation]],
    *,
    max_anchors_per_chain: int | None,
) -> Iterable[tuple[list[SourceObservation], SourceObservation]]:
    """Yield newest anchors first, optionally bounded independently per chain."""
    anchors = [
        (group, source)
        for group in groups.values()
        for source in group
        if is_fusion_anchor(source)
    ]
    selected_by_chain: dict[str, int] = defaultdict(int)
    for group, anchor in sorted(anchors, key=lambda item: _anchor_sort_key(item[1]), reverse=True):
        if max_anchors_per_chain is not None and selected_by_chain[anchor.chain] >= max_anchors_per_chain:
            continue
        selected_by_chain[anchor.chain] += 1
        yield group, anchor


def _existing_snapshot_ids(connection: sqlite3.Connection) -> set[str]:
    return {str(row["snapshot_id"]) for row in connection.execute("SELECT snapshot_id FROM fused_v1_snapshots")}


def _anchor_page(
    connection: sqlite3.Connection, cursor: FusionCycleCursor, max_anchors_per_chain: int | None,
    *, limit: int, prioritize_new: bool = False,
) -> list[sqlite3.Row]:
    if cursor.through is None:
        cursor.through = connection.execute("SELECT max(rowid) FROM shadow_v1_observations").fetchone()[0] or 0
    if cursor.through == cursor.completed_through:
        return []
    identifiers = sorted(FUSION_ANCHOR_SOURCE_IDENTIFIERS)
    parameters = [cursor.completed_through, cursor.through, *identifiers]
    dirty = f"""SELECT observation_id, chain, address, captured_at_utc, {int(prioritize_new)} AS priority
               FROM shadow_v1_observations
               WHERE rowid>? AND rowid<=? AND source_identifier IN (?,?)"""
    if cursor.completed_through:
        # A backfilled row can change an older anchor only when it passes both
        # visibility cuts. SQLite timestamps round to milliseconds, so these
        # predicates can admit extra anchors. Fusion applies the exact cuts.
        dirty += """
            UNION ALL
            SELECT DISTINCT old.observation_id, old.chain, old.address, old.captured_at_utc, 0 AS priority
            FROM shadow_v1_observations incoming
            CROSS JOIN shadow_v1_observations old
              ON old.chain=incoming.chain AND old.address=incoming.address
              AND coalesce(
                  julianday(old.captured_at_utc)>=julianday(incoming.captured_at_utc)
                  AND max(julianday(old.captured_at_utc), julianday(old.ingested_at_utc))
                      >=max(julianday(incoming.captured_at_utc), julianday(incoming.ingested_at_utc)),
                  1)
            WHERE incoming.rowid>? AND incoming.rowid<=? AND old.rowid<=?
              AND old.source_identifier IN (?,?)"""
        parameters.extend((cursor.completed_through, cursor.through, cursor.completed_through, *identifiers))
    if max_anchors_per_chain is not None:
        # The per-chain limit applies to the newest anchors in the entire cut,
        # including anchors that were already handled in an earlier cut.
        fields = ",".join("?" for _ in DIRECT_FEATURE_NAMES)
        dirty = f"""
            SELECT dirty.* FROM ({dirty}) dirty JOIN (
                SELECT observation_id, row_number() OVER (
                    PARTITION BY chain ORDER BY captured_at_utc DESC, observation_id DESC
                ) AS anchor_rank
                FROM shadow_v1_observations o
                WHERE rowid<=? AND source_identifier IN (?,?) AND (
                    source_identifier=? OR EXISTS (
                        SELECT 1 FROM json_each(o.normalized_json, '$.features') f
                        WHERE f.key IN ({fields}) AND json_extract(f.value, '$.availability')='VALUE'
                    )
                )
            ) ranked ON ranked.observation_id=dirty.observation_id
            WHERE ranked.anchor_rank<=?
        """
        parameters.extend((cursor.through, *identifiers, TOKEN_INFO_SOURCE_IDENTIFIER,
                           *DIRECT_FEATURE_NAMES, max_anchors_per_chain))
    before = ""
    if cursor.before is not None:
        before = "WHERE (priority, captured_at_utc, observation_id) < (?,?,?)"
        parameters.extend(cursor.before)
    return list(connection.execute(
        f"""SELECT * FROM ({dirty}) {before}
            ORDER BY priority DESC, captured_at_utc DESC, observation_id DESC LIMIT ?""",
        (*parameters, limit),
    ))


def _warn_insufficient_inputs(connection, result, groups, cycle_index):
    result.insufficient_inputs = groups
    if groups and connection.execute(
        """SELECT 1 FROM sqlite_master
           WHERE type='table' AND name='market_provider_warning_v1'""",
    ).fetchone() is not None:
        emit_market_provider_warning_v1(
            connection,
            provider_name="fusion",
            code=MarketProviderWarningCodeV1.FUSION_INPUT_INSUFFICIENT.value,
            cycle=cycle_index,
            recorded_at_utc=utc_now_iso(),
            context={"identity_groups_without_anchor": groups},
        )


def _count_source_groups(connection: sqlite3.Connection, highwater: int) -> int:
    return connection.execute(
        """SELECT count(*) FROM (SELECT 1 FROM shadow_v1_observations
           WHERE rowid<=? GROUP BY chain,address)""", (highwater,),
    ).fetchone()[0]


def materialize_cycle(
    connection: sqlite3.Connection,
    *,
    policy: FusionPolicyV1 | None = None,
    max_anchors_per_chain: int | None = None,
    logger: logging.Logger | None = None,
    cycle_index: int = 0,
    stop_file: Path | None = None,
    evidence_provenance_version: str | None = None,
    cursor: FusionCycleCursor | None = None,
    deadline: float | None = None,
    prioritize_new: bool = False,
) -> MaterializationCycleResult:
    """Append snapshots from a source cut, optionally advancing a bounded page.

    A token-level savepoint means a malformed source record cannot commit a
    partial snapshot or prevent independently valid tokens from proceeding.
    """
    if max_anchors_per_chain is not None and max_anchors_per_chain < 1:
        raise ValueError("max_anchors_per_chain must be at least 1 when configured")
    version = evidence_provenance_version_v1(
        {} if evidence_provenance_version is None else {EVIDENCE_PROVENANCE_KEY: evidence_provenance_version},
    )
    policy = policy or FusionPolicyV1(max_source_age_seconds=DEFAULT_MAX_SOURCE_AGE_SECONDS)
    result = MaterializationCycleResult()
    comparison = comparison_enabled_v1()

    def should_stop():
        return (deadline is not None and time.monotonic() >= deadline) or _stop_requested(stop_file)

    def check_budget():
        if should_stop():
            raise _FusionInterrupted

    try:
        check_budget()
        _materialize_cut(
            connection, result, policy, cursor=cursor, max_anchors_per_chain=max_anchors_per_chain,
            logger=logger, cycle_index=cycle_index, legacy=version is None, reuse_selection=version is None and not comparison,
            check_budget=check_budget, should_stop=should_stop, bounded=deadline is not None or stop_file is not None,
            prioritize_new=prioritize_new,
        )
    except _FusionInterrupted:
        result.pending = True
    connection.commit()
    if comparison and os.environ.get("M3M3_SHADOW_ONLY") == "1" and not should_stop():
        def compare():
            try:
                with _interruptible_read(connection, should_stop):
                    return compare_market_page_v1(
                        connection, EvidenceTimeV1(datetime.now(timezone.utc).isoformat(), "market_publication"),
                        minimum_free_disk_bytes=int(os.environ.get(
                            COMPARISON_MINIMUM_FREE_DISK_ENV, DEFAULT_MINIMUM_FREE_DISK_BYTES,
                        )),
                        check_budget=check_budget,
                    )
            except _FusionInterrupted:
                result.pending = True

        attempt_comparison_v1("market_scan", compare)
    return result


def _materialize_cut(
    connection, result, policy, *, cursor, max_anchors_per_chain, logger, cycle_index,
    legacy, reuse_selection, check_budget, should_stop, bounded, prioritize_new,
):
    if cursor is None:
        ensure_fused_v1_schema(connection)
        limited_cut = FusionCycleCursor() if reuse_selection and max_anchors_per_chain is not None else None
        with _interruptible_read(connection, should_stop) if bounded else nullcontext():
            existing = _existing_snapshot_ids(connection)
            identities = None
            if limited_cut is not None:
                rows = _anchor_page(connection, limited_cut, max_anchors_per_chain, limit=-1)
                identities = {(row["chain"], row["address"]) for row in rows}
            sources = load_shadow_source_observations(
                connection, identities=identities,
                through=limited_cut.through if limited_cut is not None else None, check_budget=check_budget,
            )
        groups = _source_groups(sources)
        highwater = (limited_cut.through if limited_cut is not None
                     else max((source.ingest_sequence for source in sources), default=None))
        anchors = tuple(_iter_fusion_anchors(groups, max_anchors_per_chain=max_anchors_per_chain))
        if not anchors:
            with _interruptible_read(connection, should_stop) if bounded else nullcontext():
                count = _count_source_groups(connection, highwater) if limited_cut is not None else len(groups)
            _warn_insufficient_inputs(connection, result, count, cycle_index)
        work = anchors
    else:
        existing = None
        with _interruptible_read(connection, should_stop):
            page = _anchor_page(
                connection, cursor, max_anchors_per_chain, limit=FUSION_PAGE_ROWS + 1,
                prioritize_new=prioritize_new,
            )
        highwater = cursor.through
        work = _load_anchor_page(connection, page[:FUSION_PAGE_ROWS], highwater, check_budget, should_stop)

    windows = {}
    for group, anchor in work:
        check_budget()
        if cursor is None or is_fusion_anchor(anchor):
            identity = anchor.chain, anchor.address
            if reuse_selection and len(group) >= 4 and identity not in windows:
                try:
                    windows[identity] = LegacyFusionSourceWindow(group, check_budget)
                except (ValueError, TypeError, KeyError, OverflowError):
                    # A malformed row can be outside a particular anchor's visibility cut.
                    windows[identity] = None
            _materialize_anchor(
                connection, result, policy, group, anchor, highwater, legacy,
                windows.get(identity), existing, logger, check_budget if bounded else None,
            )
            if cursor is not None:
                cursor.saw_anchor = True
        if cursor is not None:
            priority = int(prioritize_new and anchor.ingest_sequence > cursor.completed_through)
            cursor.before = (priority, *_anchor_sort_key(anchor))

    if cursor is not None:
        result.pending = len(page) > FUSION_PAGE_ROWS
        if not result.pending:
            if not cursor.saw_anchor:
                if highwater > cursor.completed_through:
                    with _interruptible_read(connection, should_stop):
                        cursor.groups_without_anchors = _count_source_groups(connection, highwater)
                check_budget()
                _warn_insufficient_inputs(connection, result, cursor.groups_without_anchors, cycle_index)
                connection.commit()
            cursor.completed_through = highwater
            cursor.through = cursor.before = None


def _load_anchor_page(connection, page, highwater, check_budget, should_stop):
    groups = {}
    for row in page:
        check_budget()
        identity = row["chain"], row["address"]
        if identity not in groups:
            with _interruptible_read(connection, should_stop):
                group = load_shadow_source_observations(
                    connection, identity=identity, through=highwater, check_budget=check_budget,
                )
            groups[identity] = group, {source.observation_id: source for source in group}
        group, by_id = groups[identity]
        yield group, by_id[row["observation_id"]]


def _materialize_anchor(
    connection, result, policy, group, anchor, highwater, legacy, window, existing, logger, check_budget,
):
    result.anchors_considered += 1
    try:
        candidate = fuse_observations(
            group, fused_at_utc=anchor.captured_at_utc, policy=policy,
            source_cutoff_utc=anchor.available_at_utc, source_highwater=highwater,
            legacy_token_info_polls=legacy, legacy_window=window, check_budget=check_budget,
        )
    except _FusionInterrupted:
        raise
    except Exception as exc:  # A corrupt identity must not stop other source identities.
        result.errors += 1
        if logger:
            logger.warning(
                "fusion_token_error chain=%s address=%s anchor_id=%s detail=%s",
                anchor.chain, anchor.address, anchor.observation_id, _safe_error(exc),
            )
        return
    result.candidates += 1
    snapshot_id = candidate.snapshot.identity.snapshot_id
    exists = snapshot_id in existing if existing is not None else connection.execute(
        "SELECT 1 FROM fused_v1_snapshots WHERE snapshot_id=?", (snapshot_id,),
    ).fetchone() is not None
    if exists:
        result.already_materialized += 1
        return
    if check_budget is not None:
        check_budget()
    owns_transaction = not connection.in_transaction
    operation = "acquire_market_writer" if owns_transaction else "persist_fused_snapshot"
    try:
        if owns_transaction:
            _acquire_market_writer(connection, check_budget)
        connection.execute("SAVEPOINT fused_v1_snapshot")
        operation = "persist_fused_snapshot"
        snapshot = candidate.snapshot
        publication = max(canonical_utc(snapshot.time.available_at_utc or snapshot.time.fused_at_utc),
                          canonical_utc(utc_now_iso()))
        candidate = replace(candidate, snapshot=replace(snapshot, time=replace(snapshot.time, available_at_utc=publication)))
        append_fused_snapshot(connection, candidate)
        connection.execute("RELEASE SAVEPOINT fused_v1_snapshot")
        if owns_transaction:
            operation = "commit_fused_snapshot"
            connection.commit()
    except BaseException as exc:
        if owns_transaction:
            connection.rollback()
        elif connection.in_transaction:
            connection.execute("ROLLBACK TO SAVEPOINT fused_v1_snapshot")
            connection.execute("RELEASE SAVEPOINT fused_v1_snapshot")
        if not isinstance(exc, Exception) or isinstance(exc, _FusionInterrupted):
            raise
        if isinstance(exc, sqlite3.OperationalError):
            exc.fusion_operation = operation
            raise  # Leave this anchor pending on transient database errors.
        if isinstance(exc, sqlite3.IntegrityError) and connection.execute(
            "SELECT 1 FROM fused_v1_snapshots WHERE snapshot_id=?", (snapshot_id,),
        ).fetchone() is not None:
            result.already_materialized += 1
            return
        result.errors += 1
        if logger:
            logger.warning(
                "fusion_persist_error chain=%s address=%s snapshot_id=%s detail=%s",
                anchor.chain, anchor.address, snapshot_id, _safe_error(exc),
            )
        return
    if existing is not None:
        existing.add(snapshot_id)
    result.persisted += 1
    result.quality_counts[candidate.quality.state.value] += 1
    result.liquidity_recoveries += int(candidate.liquidity_recovered_from_trenches_zero)


def _acquire_market_writer(connection, check_budget):
    # A short native/GMGN batch can overlap fusion's first write. Retry only
    # the writer handoff, before any snapshot changes, within the cycle budget.
    deadline = time.monotonic() + FUSION_WRITER_HANDOFF_SECONDS
    while True:
        if check_budget is not None:
            check_budget()
        try:
            connection.execute("BEGIN IMMEDIATE")
            return
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY or time.monotonic() >= deadline:
                raise
            time.sleep(min(0.01, max(0, deadline - time.monotonic())))


def _stop_requested(stop_file: Path | None) -> bool:
    return stop_file is not None and stop_file.is_file()


def _sleep_with_stop_check(
    seconds: float,
    *,
    stop_file: Path | None,
    sleep: Callable[[float], None],
) -> bool:
    """Sleep in short chunks so Windows campaign stop requests are cooperative."""
    deadline = time.monotonic() + seconds
    while True:
        if _stop_requested(stop_file):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        sleep(min(5.0, remaining))


def _legacy_worker_cycle(connection, *, policy, max_anchors_per_chain, deadline, **kwargs):
    """Visit one fresh page before resuming the original historical cut."""
    key = (policy.policy_hash, max_anchors_per_chain or 0)
    select = "SELECT history, fresh FROM fused_v1_worker_progress WHERE policy_hash=? AND anchor_limit=?"
    stored = connection.execute(select, key).fetchone()
    if stored is None:
        highwater = connection.execute("SELECT max(rowid) FROM shadow_v1_observations").fetchone()[0] or 0
        with connection:
            connection.execute(
                "INSERT OR IGNORE INTO fused_v1_worker_progress VALUES (?,?,?,?)",
                (*key, json.dumps(asdict(FusionCycleCursor(through=highwater))),
                 json.dumps(asdict(FusionCycleCursor(completed_through=highwater)))),
            )
        stored = connection.execute(select, key).fetchone()
    history, fresh = (FusionCycleCursor(**json.loads(value)) for value in stored)
    options = dict(policy=policy, max_anchors_per_chain=max_anchors_per_chain, deadline=deadline, **kwargs)
    fresh.saw_anchor |= history.saw_anchor
    result = materialize_cycle(connection, cursor=fresh, prioritize_new=True, **options)
    if history.through is not None:
        if time.monotonic() < deadline:
            backfill = materialize_cycle(connection, cursor=history, **options)
            for name in ("anchors_considered", "candidates", "persisted", "already_materialized",
                         "liquidity_recoveries", "errors", "insufficient_inputs"):
                setattr(result, name, getattr(result, name) + getattr(backfill, name))
            for state, count in backfill.quality_counts.items():
                result.quality_counts[state] += count
        result.pending |= history.through is not None
    current = (json.dumps(asdict(history)), json.dumps(asdict(fresh)))
    if tuple(stored) != current:
        # A published anchor is durable before the page can move past it.
        # A crash before this commit may retry anchors via snapshot ID.
        with connection:
            connection.execute(
                """UPDATE fused_v1_worker_progress SET history=?, fresh=?
                   WHERE policy_hash=? AND anchor_limit=? AND history=? AND fresh=?""",
                (*current, *key, *stored),
            )
    return result


def run_forever(
    *,
    db_path: Path,
    log_file: Path = DEFAULT_FUSION_LOG_FILE,
    interval_seconds: float = DEFAULT_FUSION_INTERVAL_SECONDS,
    max_source_age_seconds: float = DEFAULT_MAX_SOURCE_AGE_SECONDS,
    max_anchors_per_chain: int | None = None,
    stop_file: Path | None = None,
    once: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    logger: logging.Logger | None = None,
    evidence_provenance_version: str | None = None,
) -> int:
    """Materialize V1 snapshots continuously until Ctrl+C or a stop file."""
    if interval_seconds < MIN_FUSION_INTERVAL_SECONDS:
        raise ValueError(f"interval_seconds must be at least {MIN_FUSION_INTERVAL_SECONDS}")
    policy = FusionPolicyV1(max_source_age_seconds=max_source_age_seconds)
    logger = logger or configure_logging(log_file)
    if _stop_requested(stop_file):
        return 0
    durable = not once and evidence_provenance_version is None and not comparison_enabled_v1()
    while True:
        connection = None
        try:
            connection = open_fused_v1(db_path, timeout=FUSION_SQLITE_BUSY_SECONDS)
            if durable:
                connection.execute(_PROGRESS_SCHEMA)
            break
        except sqlite3.OperationalError as exc:
            if connection is not None:
                connection.close()
            if (getattr(exc, "sqlite_errorcode", 0) & 0xFF) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            logger.warning("fusion_open_database_error operation=%s sqlite_errorcode=%s sqlite_errorname=%s detail=%s",
                           "open_fused_v1", exc.sqlite_errorcode, exc.sqlite_errorname, _safe_error(exc))
            if _stop_requested(stop_file):
                return 0
            sleep(FUSION_SQLITE_BUSY_SECONDS)
    cursor = None if once else FusionCycleCursor()
    cycle_index = 0
    started = utc_now_iso()
    logger.info(
        "fusion_v1_started db=%s interval_seconds=%s policy_version=%s policy_hash=%s max_source_age_seconds=%s",
        db_path, interval_seconds, policy.policy_version, policy.policy_hash, policy.max_source_age_seconds,
    )
    try:
        while True:
            if _stop_requested(stop_file):
                logger.info("fusion_v1_stop_requested source=stop_file")
                return 0
            cycle_started = time.monotonic()
            try:
                options = dict(
                    policy=policy,
                    max_anchors_per_chain=max_anchors_per_chain,
                    logger=logger,
                    cycle_index=cycle_index,
                    stop_file=stop_file,
                    deadline=cycle_started + FUSION_CYCLE_BUDGET_SECONDS if cursor is not None else None,
                )
                if durable:
                    options["deadline"] -= FUSION_CYCLE_FINISH_SECONDS
                    cycle = _legacy_worker_cycle(connection, **options)
                else:
                    cycle = materialize_cycle(
                        connection, cursor=cursor, evidence_provenance_version=evidence_provenance_version, **options,
                    )
            except sqlite3.Error as exc:
                connection.rollback()
                logger.warning(
                    "fusion_cycle_database_error operation=%s sqlite_errorcode=%s sqlite_errorname=%s detail=%s",
                    getattr(exc, "fusion_operation", "materialize_cycle"), getattr(exc, "sqlite_errorcode", None),
                    getattr(exc, "sqlite_errorname", None), _safe_error(exc),
                )
                cycle = None
            if cycle is not None:
                logger.info(
                    "fusion_v1_cycle anchors=%s candidates=%s persisted=%s already_materialized=%s "
                    "liquidity_recoveries=%s insufficient_inputs=%s cycle_errors=%s pending=%s elapsed_seconds=%.3f",
                    cycle.anchors_considered, cycle.candidates, cycle.persisted,
                    cycle.already_materialized, cycle.liquidity_recoveries,
                    cycle.insufficient_inputs, cycle.errors, cycle.pending, time.monotonic() - cycle_started,
                )
            if once:
                return 0
            cycle_index += 1
            delay = max(0.0, interval_seconds - (time.monotonic() - cycle_started))
            if _sleep_with_stop_check(delay, stop_file=stop_file, sleep=sleep):
                logger.info("fusion_v1_stop_requested source=stop_file")
                return 0
    except KeyboardInterrupt:
        logger.info("fusion_v1_stop_requested source=keyboard_interrupt")
        return 0
    finally:
        connection.commit()
        connection.close()
        logger.info("fusion_v1_stopped started_at=%s stopped_at=%s", started, utc_now_iso())


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Materialize canonical M3M3 fused V1 shadow snapshots")
    parser.add_argument("--db", type=Path, required=True, help="Shadow SQLite target containing shadow_v1_* tables")
    parser.add_argument("--log-file", type=Path, default=DEFAULT_FUSION_LOG_FILE, help="Fusion log target")
    parser.add_argument("--interval", type=float, default=DEFAULT_FUSION_INTERVAL_SECONDS, help="Seconds between materialization cycles")
    parser.add_argument("--max-source-age-seconds", type=float, default=DEFAULT_MAX_SOURCE_AGE_SECONDS, help="Versioned experimental fusion window")
    parser.add_argument("--max-anchors-per-chain", type=int, help="Optional newest token/info anchors per chain per cycle")
    parser.add_argument("--stop-file", type=Path, help="Optional cooperative-stop signal file")
    parser.add_argument("--once", action="store_true", help="Materialize one cycle and exit")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return run_forever(
            db_path=args.db,
            log_file=args.log_file,
            interval_seconds=args.interval,
            max_source_age_seconds=args.max_source_age_seconds,
            max_anchors_per_chain=args.max_anchors_per_chain,
            stop_file=args.stop_file,
            once=args.once,
            evidence_provenance_version=os.environ.get(EVIDENCE_PROVENANCE_VERSION_ENV),
        )
    except ValueError as exc:
        build_parser().error(str(exc))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
