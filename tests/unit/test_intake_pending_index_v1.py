"""Pending-index bridge loaders must be indistinguishable from the full scan.

The reference bridge (``_full_scan_reference=True``) decodes every fused/history
row every cycle, as the bridge did before the index.  Both bridges run over
identical source databases and are compared after every cycle.
"""
from __future__ import annotations

from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import sqlite3
from unittest.mock import patch

import pytest

import m3m3.campaign.durable_decision_intake_bridge_v1 as bridge_module
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1, IntakeSourceCursorRegressionErrorV1,
)
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1,
)
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1
from tests.unit.test_durable_decision_intake_bridge_v1 import (
    HEAD, TOKEN, _event, _risk_seed,
)

SOL_TOKENS = tuple(f"{index:x}So1{index:x}".ljust(43, "1") for index in range(1, 6))
RH_TOKEN = "0x" + "ab" * 20
B1 = "2026-10-16T00:00:00Z"
B2 = "2026-10-16T01:00:00Z"
B3 = "2026-10-16T02:00:00Z"
B_LATE = "2026-10-25T00:00:00Z"
FUTURE = "2026-10-20T00:00:00Z"


def _ts(minute: int, hour: int = 10, day: int = 14) -> str:
    return f"2026-10-{day:02d}T{hour:02d}:{minute:02d}:00Z"


def _fused(paths, observed, *, chain="SOL", token=TOKEN, price=2.0):
    def value(item, unit, path):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=observed,
        )

    source = SourceObservation(
        hashlib.sha256(f"{observed}:{chain}:{token}:{price}".encode()).hexdigest(),
        chain, token, observed, TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "liquidity_usd": value(100_000.0 + price, "USD", "$.liquidity"),
            "holder_count": value(100, "count", "$.holders"),
            "price_usd": value(price, "USD", "$.price"),
            "market_cap_usd": value(500_000.0, "USD", "$.market_cap"),
            "volume_24h_usd": value(50_000.0, "USD", "$.volume"),
        },
    )
    connection = open_fused_v1(paths["fused"])
    try:
        with connection:
            append_fused_snapshot(connection, fuse_observations((source,), fused_at_utc=observed))
    finally:
        connection.close()


def _history(paths, persisted, *, chain="solana", network="mainnet", token=TOKEN,
             identity="a"):
    assessment = RiskAssessment(
        status="LEGACY_ASSESSMENT", hard_reject=False, risk_score=20,
        quality_score=80, confidence="HIGH", reject_reasons=(),
    )
    with SignalSourceHistoryStoreV1(paths["history"]) as store:
        append_signal_source_snapshot_v1(
            store, component="security", source=SignalSourceBindingV1(
                chain, network, token, persisted, "fixture:security", "v1",
                f"{chain}-{network}-{token}-{identity}", assessment,
            ), persisted_at_utc=persisted,
        )


def _wallet_event(paths, index, observed):
    event, raw = _event(index, observed)
    with WalletEventStoreV1(paths["events"]) as store:
        store.append(event, raw)


def _new_world(root: Path, name: str) -> dict[str, Path]:
    base = root / name
    base.mkdir(parents=True)
    paths = {
        "events": base / "events.sqlite3", "fused": base / "fused.sqlite3",
        "history": base / "history.sqlite3",
    }
    with WalletEventStoreV1(paths["events"]):
        pass
    connection = open_fused_v1(paths["fused"])
    connection.close()
    with SignalSourceHistoryStoreV1(paths["history"]):
        pass
    return paths


def _sources(paths):
    return DurableDecisionIntakeSourcePathsV1(
        canonical_events=paths["events"], fused_snapshots=paths["fused"],
        source_history=paths["history"],
    )


def _open(root, paths, *, reference, policy, **kwargs):
    return DurableDecisionIntakeBridgeV1(
        root=root, sources=_sources(paths), chain="solana", network="mainnet",
        allow_test_root=True, code_head=HEAD, policy=policy,
        risk_seed=_risk_seed(), _full_scan_reference=reference, **kwargs,
    )


class _Pair:
    """An index bridge and a full-scan reference bridge over twin sources."""

    def __init__(self, tmp_path, *, policy):
        self.tmp_path, self.policy = tmp_path, policy
        self.worlds = (
            _new_world(tmp_path, "world-index"), _new_world(tmp_path, "world-ref"),
        )
        self.stack = ExitStack()
        self.bridges = None

    def write(self, action, *args, **kwargs):
        for paths in self.worlds:
            action(paths, *args, **kwargs)

    def start(self):
        self.bridges = tuple(
            self.stack.enter_context(_open(
                self.tmp_path / name, paths, reference=reference, policy=self.policy,
            )) for name, paths, reference in (
                ("bridge-index", self.worlds[0], False),
                ("bridge-ref", self.worlds[1], True),
            )
        )

    def restart(self):
        self.stack.close()
        self.stack = ExitStack()
        self.start()

    def cycle(self, boundary, **kwargs):
        results = []
        for bridge in self.bridges:
            results.append(bridge.process_cycle(evaluated_at_utc=boundary, **kwargs))
        self.assert_identical(results)
        return results[0]

    def assert_identical(self, telemetry):
        volatile = {"cycle_duration_ms", "rss_bytes", "source_latency_ms"}
        left, right = ({k: v for k, v in item.items() if k not in volatile}
                       for item in telemetry)
        assert left == right
        assert list(telemetry[0]["source_latency_ms"]) == list(telemetry[1]["source_latency_ms"])
        index, reference = self.bridges
        # selected / processed rows, in recording order
        def processed(bridge):
            return [tuple(row) for row in bridge.state._connection.execute(
                """SELECT source_name,source_row_id,source_digest,source_event_at_utc,
                          available_at_utc,metadata_json
                   FROM decision_intake_processed_source_v1 ORDER BY rowid"""
            )]
        assert processed(index) == processed(reference)
        assert index.state.stats() == reference.state.stats()
        assert index.state.watermarks() == reference.state.watermarks()
        assert [t.to_dict() for t in index.state.ordered_triggers()] == [
            t.to_dict() for t in reference.state.ordered_triggers()
        ]
        assert list(index.state.iter_risk_records(complete=True)) == list(
            reference.state.iter_risk_records(complete=True))
        assert list(index.state.iter_risk_records(complete=False)) == list(
            reference.state.iter_risk_records(complete=False))
        assert index.state.warnings() == reference.state.warnings()
        assert index.state.publication_frontier_meta() == reference.state.publication_frontier_meta()
        profile = ("backlog_start", "backlog_end", "oldest_pending_event_age_s",
                   "frontier_closed")
        assert {k: index.last_cycle_profile[k] for k in profile} == {
            k: reference.last_cycle_profile[k] for k in profile}
        assert index._fused_chain_values == reference._fused_chain_values
        assert index._skipped_processed == reference._skipped_processed
        assert index.paths.trigger_jsonl.read_bytes() == reference.paths.trigger_jsonl.read_bytes()
        assert (index.paths.risk_context_json.read_bytes()
                == reference.paths.risk_context_json.read_bytes())

    def close(self):
        self.stack.close()


def _seed_first_wave(paths):
    # fused: out-of-order fused_at, two tokens, rows of the other chain, a future row
    for minute, token, price in (
        (30, SOL_TOKENS[0], 2.0), (10, SOL_TOKENS[0], 2.5), (20, SOL_TOKENS[1], 3.0),
        (50, SOL_TOKENS[1], 3.2), (40, SOL_TOKENS[2], 1.0), (5, SOL_TOKENS[2], 1.01),
        (15, SOL_TOKENS[3], 7.0), (25, SOL_TOKENS[4], 9.0),
    ):
        _fused(paths, _ts(minute), token=token, price=price)
    _fused(paths, _ts(12), chain="ROBINHOOD", token=RH_TOKEN, price=4.0)
    _fused(paths, _ts(2), chain="ROBINHOOD", token=RH_TOKEN, price=4.1)
    _fused(paths, "2026-10-20T00:00:00Z", token=SOL_TOKENS[0], price=8.0)  # future
    # history: both chains / networks, one future
    for minute, token in ((11, SOL_TOKENS[0]), (3, SOL_TOKENS[1]), (44, SOL_TOKENS[2]),
                          (22, SOL_TOKENS[3]), (33, SOL_TOKENS[4]), (1, SOL_TOKENS[0])):
        _history(paths, _ts(minute), token=token, identity=f"h{minute}")
    _history(paths, _ts(7), chain="robinhood", token=RH_TOKEN, identity="rh7")
    _history(paths, _ts(9), identity="tn9")
    _insert_copy(  # another network of the same chain: never in scope
        paths["history"], "signal_source_history_v1", "1" * 64, "record_id",
        network="testnet",
    )
    _history(paths, "2026-10-21T00:00:00Z", identity="future")
    for index in range(4):
        _wallet_event(paths, index, _ts(index + 1, hour=9))


def _seed_second_wave(paths):
    # inserted later with OLDER fused_at / persisted_at than rows already indexed
    _fused(paths, _ts(1), token=SOL_TOKENS[0], price=2.6)
    _fused(paths, _ts(55), token=SOL_TOKENS[3], price=7.5)
    _fused(paths, _ts(3), chain="ROBINHOOD", token=RH_TOKEN, price=4.2)
    _history(paths, _ts(0), token=SOL_TOKENS[3], identity="late-old")
    _history(paths, _ts(59), token=SOL_TOKENS[1], identity="late-new")
    _history(paths, _ts(8), chain="robinhood", token=RH_TOKEN, identity="rh8")
    _wallet_event(paths, 10, _ts(1, hour=8))


def test_index_matches_full_scan_over_many_cycles(tmp_path):
    pair = _Pair(tmp_path, policy=DurableDecisionIntakePolicyV1(
        batch_per_source=3, max_rows_per_cycle=5,
    ))
    try:
        pair.write(_seed_first_wave)
        pair.start()
        first = pair.cycle(B1)
        assert first["rows_selected"] == 5  # max_rows_per_cycle hit
        assert first["backlog"] > 0
        pair.cycle(B1, downstream_pending=1_000)  # paused: nothing selected, no bootstrap
        pair.cycle(B1)
        pair.write(_seed_second_wave)  # rows older than already-indexed ones
        pair.cycle(B2)
        pair.restart()  # new instances rebuild from the state DBs and continue identically
        pair.cycle(B2)
        pair.cycle(B3)
        for _ in range(8):
            result = pair.cycle(B3)
            if result["backlog"] == 0:
                break
        assert result["backlog"] == 0
        # the future rows only become eligible once the boundary passes them
        late = pair.cycle(B_LATE)
        for _ in range(8):
            if late["backlog"] == 0:
                break
            late = pair.cycle(B_LATE)
        assert late["backlog"] == 0
        stats = pair.bridges[0].state.stats()["processed_by_source"]
        # 9 Solana fused rows + 2 added later (the Robinhood rows are out of scope)
        assert stats["FUSED_SNAPSHOTS"] == 11
        assert stats["SOURCE_HISTORY"] == 8 + 2  # in-scope history incl. later rows
        idle = pair.cycle(B_LATE)
        assert idle["triggers_emitted"] == 0 and idle["backlog"] == 0
        assert idle["duplicates"] > 0
    finally:
        pair.close()


def test_batch_one_rotates_sources_identically(tmp_path):
    pair = _Pair(tmp_path, policy=DurableDecisionIntakePolicyV1(
        batch_per_source=1, max_rows_per_cycle=2,
    ))
    try:
        pair.write(_seed_first_wave)
        pair.start()
        for _ in range(40):
            result = pair.cycle(B_LATE)
            if result["backlog"] == 0:
                break
        assert result["backlog"] == 0
    finally:
        pair.close()


def test_scanned_and_duplicates_follow_the_full_scan_definition(tmp_path):
    pair = _Pair(tmp_path, policy=DurableDecisionIntakePolicyV1(
        batch_per_source=2, max_rows_per_cycle=4,
    ))
    try:
        pair.write(_seed_first_wave)
        pair.start()
        first = pair.cycle(B1)
        # scanned = all rows of the chain / scope; the other chain and the
        # testnet history row are never counted.
        assert first["rows_scanned_by_source"]["FUSED_SNAPSHOTS"] == 9
        assert first["rows_scanned_by_source"]["SOURCE_HISTORY"] == 8
        assert first["rows_scanned_by_source"]["CANONICAL_EVENTS"] == 4
        second = pair.cycle(B1)
        assert second["duplicates"] > first["duplicates"]
    finally:
        pair.close()


def _scaling_run(tmp_path, count):
    world = _new_world(tmp_path, f"scale-{count}")
    for index in range(count):
        _fused(world, f"2026-10-14T{index // 3600:02d}:{index // 60 % 60:02d}:{index % 60:02d}Z",
               token=SOL_TOKENS[index % 5], price=1.0 + index)
    policy = DurableDecisionIntakePolicyV1(batch_per_source=20, max_rows_per_cycle=20)
    sources = DurableDecisionIntakeSourcePathsV1(fused_snapshots=world["fused"])
    per_cycle = []
    with DurableDecisionIntakeBridgeV1(
        root=tmp_path / f"bridge-scale-{count}", sources=sources, chain="solana",
        network="mainnet", allow_test_root=True, code_head=HEAD, policy=policy,
        risk_seed=_risk_seed(),
    ) as bridge:
        calls = 0
        original = bridge._fused_candidate

        def counted(*args, **kwargs):
            nonlocal calls
            calls += 1
            return original(*args, **kwargs)

        bridge._fused_candidate = counted
        added = 0
        for cycle in range(4):
            if cycle:
                for extra in range(3):
                    _fused(world, f"2026-10-15T00:{cycle:02d}:{extra:02d}Z",
                           token=SOL_TOKENS[extra], price=500.0 + cycle * 10 + extra)
                added = 3
            before = calls
            telemetry = bridge.process_cycle(evaluated_at_utc="2026-10-16T00:00:00Z")
            per_cycle.append((calls - before, added, telemetry["rows_selected"]))
    return per_cycle


def test_decodes_per_cycle_are_independent_of_the_backlog_size(tmp_path):
    small = _scaling_run(tmp_path, 300)
    large = _scaling_run(tmp_path, 3000)
    for decodes, added, selected in small[1:] + large[1:]:
        # new rows are validated once on entry; selected rows are decoded for use
        assert decodes == added + selected
    assert [row[0] for row in small[1:]] == [row[0] for row in large[1:]]
    # first cycle: every row enters the index once, plus the selected batch
    assert small[0][0] == 300 + small[0][2]
    assert large[0][0] == 3000 + large[0][2]


def _insert_copy(path, table, new_id, id_column, **overrides):
    connection = sqlite3.connect(path)
    try:
        columns = [row[1] for row in connection.execute(f"PRAGMA table_info({table})")]
        select = ",".join(
            "?" if name in overrides or name == id_column else name for name in columns
        )
        values = [overrides.get(name, new_id) if name in overrides else new_id
                  for name in columns if name in overrides or name == id_column]
        connection.execute(
            f"INSERT INTO {table}({','.join(columns)}) SELECT {select} FROM {table} LIMIT 1",
            values,
        )
        connection.commit()
    finally:
        connection.close()


def _first_failure(pair, boundary):
    errors = []
    for bridge in pair.bridges:
        try:
            bridge.process_cycle(evaluated_at_utc=boundary)
        except Exception as error:  # noqa: BLE001
            errors.append(type(error))
        else:
            errors.append(None)
    return errors


def test_malformed_history_row_fails_at_entry_even_when_not_selectable(tmp_path):
    pair = _Pair(tmp_path, policy=DurableDecisionIntakePolicyV1())
    try:
        pair.write(_seed_first_wave)
        pair.start()
        pair.cycle(B_LATE)
        # a far-future row would never be selected; it must still be rejected on entry
        for paths in pair.worlds:
            _insert_copy(
                paths["history"], "signal_source_history_v1", "0" * 64, "record_id",
                persisted_at_utc="2999-01-01T00:00:00.000000Z", source_digest="f" * 64,
            )
        first = _first_failure(pair, B_LATE)
        assert first[0] is not None and first[0] is first[1]
        assert issubclass(first[0], ValueError)
        # fail-closed: it keeps failing, nothing was half-applied
        assert _first_failure(pair, B_LATE) == first
    finally:
        pair.close()


def test_malformed_fused_row_fails_at_entry_even_when_not_selectable(tmp_path):
    pair = _Pair(tmp_path, policy=DurableDecisionIntakePolicyV1())
    try:
        pair.write(_seed_first_wave)
        pair.start()
        pair.cycle(B_LATE)
        for paths in pair.worlds:  # id/payload mismatch, far-future event time
            _insert_copy(
                paths["fused"], "fused_v1_snapshots", "not-the-embedded-id",
                "snapshot_id", fused_at_utc="2999-01-01T00:00:00Z",
            )
        first = _first_failure(pair, B_LATE)
        assert first[0] is not None and first[0] is first[1]
        assert issubclass(first[0], ValueError)
        assert _first_failure(pair, B_LATE) == first
    finally:
        pair.close()


def test_source_rowid_regression_fails_closed(tmp_path):
    world = _new_world(tmp_path, "regress")
    _seed_first_wave(world)
    with DurableDecisionIntakeBridgeV1(
        root=tmp_path / "bridge-regress", sources=_sources(world), chain="solana",
        network="mainnet", allow_test_root=True, code_head=HEAD,
        risk_seed=_risk_seed(),
    ) as bridge:
        bridge.process_cycle(evaluated_at_utc=B1)
        connection = sqlite3.connect(world["fused"])
        connection.execute("DELETE FROM fused_v1_snapshots")
        connection.commit()
        connection.close()
        with pytest.raises(IntakeSourceCursorRegressionErrorV1):
            bridge.process_cycle(evaluated_at_utc=B1)

    world = _new_world(tmp_path, "regress-history")
    _seed_first_wave(world)
    with DurableDecisionIntakeBridgeV1(
        root=tmp_path / "bridge-regress-history", sources=_sources(world),
        chain="solana", network="mainnet", allow_test_root=True, code_head=HEAD,
        risk_seed=_risk_seed(),
    ) as bridge:
        bridge.process_cycle(evaluated_at_utc=B1)
        connection = sqlite3.connect(world["history"])
        connection.execute("DROP TRIGGER ssh_no_delete")
        connection.execute("DELETE FROM signal_source_history_v1")
        connection.commit()
        connection.close()
        with pytest.raises(IntakeSourceCursorRegressionErrorV1):
            bridge.process_cycle(evaluated_at_utc=B1)


def test_restart_rebuilds_the_index_from_the_state_db(tmp_path):
    world = _new_world(tmp_path, "restart")
    _seed_first_wave(world)
    policy = DurableDecisionIntakePolicyV1(batch_per_source=2, max_rows_per_cycle=4)

    def run(root, cycles, restart_after):
        outputs = []
        bridge = _open(root, world, reference=False, policy=policy)
        try:
            for number in range(cycles):
                outputs.append(bridge.process_cycle(evaluated_at_utc=B_LATE))
                if number == restart_after:
                    bridge.close()
                    bridge = _open(root, world, reference=False, policy=policy)
            return outputs, [t.to_dict() for t in bridge.state.ordered_triggers()]
        finally:
            bridge.close()

    steady, steady_triggers = run(tmp_path / "steady", 8, restart_after=-1)
    restarted, restarted_triggers = run(tmp_path / "restarted", 8, restart_after=2)
    assert restarted_triggers == steady_triggers
    keep = ("rows_selected", "triggers_emitted", "backlog", "duplicates",
            "rows_scanned_by_source", "triggers_by_type", "watermarks")
    assert [{k: row[k] for k in keep} for row in restarted] == [
        {k: row[k] for k in keep} for row in steady
    ]


def test_index_only_keeps_keys_in_memory(tmp_path):
    world = _new_world(tmp_path, "keys")
    _seed_first_wave(world)
    with _open(tmp_path / "bridge-keys", world, reference=False,
               policy=DurableDecisionIntakePolicyV1()) as bridge:
        bridge.process_cycle(evaluated_at_utc=B1)
        for index in bridge._indexes.values():
            assert all(
                isinstance(entry[0], str) and isinstance(entry[1], str)
                and isinstance(entry[2], int) for entry in index._pending
            )
            assert len(index._by_id) == len(index._pending)
