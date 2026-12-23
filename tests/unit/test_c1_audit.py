"""Independent audit tests for the C1 cost change (rounds 2 and 3).

They compare the optimised paths with the previous implementation (``git show b477c05``), exercise restarts,
cooperative yielding, the synchronous SQLite integrity rotation, the incremental signal health and the indexes.
"""
from __future__ import annotations

from contextlib import closing, nullcontext
from dataclasses import replace
from datetime import timedelta
import json
import os
import random
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType

import pytest

import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, CampaignPolicyV1, ProspectiveCalibrationCampaignV1, _SignalHealthTail,
    _checkpoint_integrity_plan, _signal_health, _unresolved_pending_snapshots, build_checkpoint_v1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveEvidenceCaptureV1
from m3m3.storage.feature_evidence_v1 import SCHEMA_SQL, UNRESOLVED_PENDING_SQL, FeatureEvidenceStoreV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from tests.unit.test_prospective_calibration_campaign_v1 import HEAD, T0, _campaign_with_contract
from tests.unit.test_prospective_evidence_capture_v1 import TOKENS, _at, _config, _content, _snapshot, _sources

BASE = "b477c05"
REPO = Path(__file__).resolve().parents[2]
HORIZONS = (300, 600)
EDGE_REF = [0, 1, 60, 119, 120, 120.000001, 121, 150]
EDGE_TARGET = [-1, 0, 1, 60, 119, 120, 120.000001, 121, 200]


@pytest.fixture
def old_class(monkeypatch):
    result = subprocess.run(["git", "show", f"{BASE}:src/m3m3/campaign/prospective_evidence_capture_v1.py"],
                            cwd=REPO, capture_output=True)
    if result.returncode:
        pytest.skip("base revision unavailable")
    module = ModuleType("m3m3.campaign.c1_audit_base_capture")
    module.__file__ = str(REPO / "src/m3m3/campaign/prospective_evidence_capture_v1.py")
    monkeypatch.setitem(sys.modules, module.__name__, module)
    exec(compile(result.stdout, module.__file__, "exec"), module.__dict__)
    return module.ProspectiveEvidenceCaptureV1


# ----------------------------------------------------------------------------- capture scenarios

def _plan(seed, cycles=26, fut=False):
    rng = random.Random(seed)
    rf = random.Random(seed + 7777)  # separate stream: the non-fut plans stay identical to the ones already measured
    tokens = TOKENS[:3]
    plan, t, index, seen = [], 0, 0, set()
    for _ in range(cycles + 10):
        plan.append({"b": 0, "dec": [], "snap": []})
    for i in range(cycles):
        t += rng.choice([0, 1, 30, 60, 119, 121, 200, 300]) if i else 0
        if fut and i and rf.random() < 0.2:
            t -= rf.choice([30, 120, 400])  # boundary going backwards
        plan[i]["b"] = max(t, 0)
        for _ in range(rng.choice([0, 1, 1, 2, 3]) if i < cycles - 8 else 0):
            index += 1
            token, decided = rng.choice(tokens), max(0, t - rng.choice([0, 0, 10, 200]))
            if fut and rf.random() < 0.2:
                decided = t + rf.choice([30, 150])  # decision dated after the boundary
            plan[i]["dec"].append((index, token, decided))
            options = [(decided + off) for off in EDGE_REF]
            for horizon in HORIZONS:
                options += [decided + horizon + off for off in EDGE_TARGET]
            for second in options:
                if rng.random() < 0.35 and (token, second) not in seen:
                    seen.add((token, second))
                    plan[i + rng.randint(0, 9)]["snap"].append((token, second, 10 + int(second) % 7))
    for i in range(cycles, cycles + 10):
        t = max(t, max(p["b"] for p in plan[:i])) + 120
        plan[i]["b"] = t
    return plan


def _dump(capture):
    result = {}
    for name, path in (("capture", capture.paths.capture_state_db), ("outcomes", capture.paths.outcome_db)):
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            for (table,) in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall():
                if any(part in table for part in ("retry", "cursors", "future_fused", "sqlite_")):
                    continue
                order = "sequence" if table == "outcome_observation_v1" else "rowid"
                rows = db.execute(f'SELECT * FROM "{table}" ORDER BY {order}').fetchall()
                if table == "prospective_capture_telemetry_v1":
                    rows = [(r[0], r[1], _telemetry(json.loads(r[2]))) for r in rows]
                result[f"{name}.{table}"] = [list(r) for r in rows]
    return result


def _telemetry(payload):
    return {k: v for k, v in payload.items() if k not in ("cycle_latency_ms", "phase_latency_ms", "capture_limits")}


def _run(cls, root, seed, *, restarts=(), clean=True, yield_every=0, cycles=26, horizons=HORIZONS, wide=False, fut=False):
    root.mkdir(parents=True)
    decision, ledger_path, fused, _ = _sources(root / "src", tokens=TOKENS[:1], decisions=0)
    # ``wide`` exercises the order of ready batches larger than the usual quota.
    config = replace(_config(decision, fused, immutable=False, horizons=horizons, max_pending=2000 if wide else 14,
                             max_observations=1000 if wide else 3, max_decisions=1000 if wide else 2),
                     dataset_builds_enabled=False)

    def open_capture():
        capture = cls(root=root / "capture", config=config, allow_test_root=True)
        capture.start()
        return capture

    capture, payloads, calls = open_capture(), [], [0]

    rng = random.Random(seed * 1000 + yield_every)

    def should_yield():
        # random, not strictly periodic: a strictly periodic yielder can livelock one cycle by construction
        calls[0] += 1
        return rng.random() < 1.0 / yield_every

    for i, step in enumerate(_plan(seed, cycles, fut)):
        if i in restarts:
            capture.close(clean_shutdown=clean, verify_sources=False)
            capture = open_capture()
        if step["dec"]:
            with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
                for index, token, decided in step["dec"]:
                    ledger.append(_content(index, token=token, offset=decided), created_at_utc=_at(decided))
        for token, second, price in step["snap"]:
            _snapshot(fused, token=token, seconds=second, price=price)
        if yield_every:
            for _ in range(2000):
                payload = capture.cycle(boundary_utc=_at(step["b"]), should_yield=should_yield)
                if not payload.get("deadline_reached"):
                    break
            else:
                raise AssertionError("cycle never completed under periodic yielding")
        else:
            payload = capture.cycle(boundary_utc=_at(step["b"]))
        payloads.append(_telemetry(payload))
    dump = _dump(capture)
    capture.close(clean_shutdown=True, verify_sources=False)
    return payloads, dump


@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_loaded_cycles_match_base_with_edge_evidence(tmp_path, old_class, seed):
    old_payloads, old_dump = _run(old_class, tmp_path / "old", seed)
    new_payloads, new_dump = _run(ProspectiveEvidenceCaptureV1, tmp_path / "new", seed)
    assert new_payloads == old_payloads
    assert new_dump == old_dump
    assert sum(len(v) for v in old_dump.values()) > 150  # the scenario really carries work
    assert old_dump["outcomes.outcome_observation_v1"]


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_backwards_boundaries_and_future_dated_decisions_match_base(tmp_path, old_class, seed):
    old_payloads, old_dump = _run(old_class, tmp_path / "old", seed, fut=True)
    new_payloads, new_dump = _run(ProspectiveEvidenceCaptureV1, tmp_path / "new", seed, fut=True)
    assert new_payloads == old_payloads
    assert new_dump == old_dump


@pytest.mark.parametrize("seed,clean", [(1, True), (2, False), (3, True)])
def test_restarts_midway_match_uninterrupted_and_base(tmp_path, old_class, seed, clean):
    old_payloads, old_dump = _run(old_class, tmp_path / "old", seed)
    new_payloads, new_dump = _run(ProspectiveEvidenceCaptureV1, tmp_path / "new", seed, restarts=(5, 12, 20), clean=clean)
    assert new_payloads == old_payloads
    assert new_dump == old_dump


@pytest.mark.parametrize("every", [3, 7, 19])
def test_cooperative_yield_loses_and_duplicates_nothing(tmp_path, every):
    _, expected = _run(ProspectiveEvidenceCaptureV1, tmp_path / "plain", 2, wide=True)
    _, yielded = _run(ProspectiveEvidenceCaptureV1, tmp_path / "yield", 2, yield_every=every, wide=True)
    assert yielded["capture.prospective_capture_task_v1"] == expected["capture.prospective_capture_task_v1"]
    key = "outcomes.outcome_observation_v1"
    assert yielded[key] == expected[key]


@pytest.mark.parametrize("pause", ["discovery", "ready"])
def test_yield_preserves_the_ready_batch_order_and_cycle_quotas(tmp_path, pause):
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:3], decisions=4)
    config = replace(_config(decision, fused, max_decisions=2 if pause == "discovery" else 4,
                             max_observations=3), dataset_builds_enabled=False)
    lanes = []
    for lane in ("plain", "yield"):
        with ProspectiveEvidenceCaptureV1(root=tmp_path / lane, config=config, allow_test_root=True) as capture:
            boundary = _at(421)
            if lane == "yield":
                def should_yield():
                    if pause == "discovery":
                        return capture.state.cursor_sequence == 1
                    return capture.outcomes.observation_head == 2

                assert capture.cycle(boundary_utc=boundary, should_yield=should_yield) == {"deadline_reached": True}
            first = capture.cycle(boundary_utc=boundary)
            discovered = capture.state.cursor_sequence
            capture.cycle(boundary_utc=_at(422))
            lanes.append((discovered, first["outcomes_recorded_total"], capture.outcomes.observations()))
    assert lanes[0] == lanes[1]
    assert lanes[0][:2] == ((2, 2) if pause == "discovery" else (4, 3))
    assert len(lanes[0][2]) == 4


def test_outcome_telemetry_counts_durable_outcomes_before_and_after_yield(tmp_path):
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:3], decisions=4)
    config = replace(_config(decision, fused, max_observations=3), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        boundary = _at(421)
        deferred = capture.cycle(
            boundary_utc=boundary,
            should_yield=lambda: capture.outcomes.observation_head == 2,
        )
        assert deferred["deadline_reached"]
        assert capture.outcomes.observation_head == 2
        finished = capture.cycle(boundary_utc=boundary)
        assert finished["outcomes_recorded_this_cycle"] == capture.outcomes.observation_head == 3
        assert capture.cycle(boundary_utc=_at(422))["outcomes_recorded_this_cycle"] == 1


def test_state_change_telemetry_includes_waiting_transitions_before_yield(tmp_path):
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:3], decisions=4)
    config = replace(_config(decision, fused, max_observations=3), dataset_builds_enabled=False)
    totals = []
    for lane in ("plain", "yielded"):
        with ProspectiveEvidenceCaptureV1(root=tmp_path / lane, config=config, allow_test_root=True) as capture:
            if lane == "yielded":
                deferred = capture.cycle(boundary_utc=_at(421),
                                         should_yield=lambda: capture.outcomes.observation_head == 2)
                assert deferred["deadline_reached"]
            totals.append(capture.cycle(boundary_utc=_at(421))["state_changes_this_cycle"])
    assert totals == [4, 4]


def test_capture_restart_reassigns_remaining_outcomes_without_losing_or_duplicating_rows(tmp_path):
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:3], decisions=4)
    config = replace(_config(decision, fused, max_observations=3), dataset_builds_enabled=False)
    root = tmp_path / "capture"
    capture = ProspectiveEvidenceCaptureV1(root=root, config=config, allow_test_root=True)
    capture.start()
    try:
        assert capture.cycle(boundary_utc=_at(421),
                             should_yield=lambda: capture.outcomes.observation_head == 2)["deadline_reached"]
        prefix = capture.outcomes.observations()
    finally:
        capture.close(clean_shutdown=False, verify_sources=False)
    with ProspectiveEvidenceCaptureV1(root=root, config=config, allow_test_root=True) as restarted:
        result = restarted.cycle(boundary_utc=_at(422))
        rows = restarted.outcomes.observations()
    assert rows[:2] == prefix
    assert len(rows) == len({row.observation_id for row in rows}) == 4
    assert [row.recorded_at_utc for row in rows] == [_at(421)] * 2 + [_at(422)] * 2
    assert result["outcomes_recorded_this_cycle"] == 2


def test_ready_tasks_with_the_same_target_use_ledger_sequence(tmp_path):
    decision, _, fused, entries = _sources(tmp_path, decisions=6)
    config = replace(_config(decision, fused), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        capture.cycle(boundary_utc=_at(421))
        assert [row.ledger_entry_id for row in capture.outcomes.observations()] == [
            entry.content.ledger_entry_id for entry in entries
        ]


def test_missing_retry_rearms_at_window_end_after_a_backward_boundary(tmp_path):
    decision, _, fused, _ = _sources(tmp_path)
    config = replace(_config(decision, fused, immutable=False, horizons=(300,)), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        capture.cycle(boundary_utc=_at(421))
        task, = capture.state.tasks()
        assert task.state.value == "MISSING_INPUT"
        capture.cycle(boundary_utc=_at(400))
        assert capture.state.retry_tasks(_at(419), missing=True) == ()
        assert capture.state.retry_tasks(_at(420), missing=True) == (task,)


def test_fused_retry_scan_stops_on_the_page_that_reaches_its_head(tmp_path, monkeypatch):
    decision, _, fused, _ = _sources(tmp_path)
    _snapshot(fused, token=TOKENS[0], seconds=0, price=10)
    config = replace(_config(decision, fused, immutable=False, horizons=(300,)), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        original = capture.evidence.snapshot_changes_after
        calls = []

        def page(cursor, head, *, limit):
            calls.append((cursor, head))
            return original(cursor, head, limit=limit)

        monkeypatch.setattr(capture.evidence, "snapshot_changes_after", page)
        capture.cycle(boundary_utc=_at(0))
        assert calls == [(0, capture.evidence.snapshot_head)]
        assert calls[0][1] > 0


@pytest.mark.parametrize("lane", ["old", "new"])
@pytest.mark.parametrize("reference_offset", [119.999999, 120, 120.000001])
@pytest.mark.parametrize("target_offset", [119.999999, 120, 120.000001])
def test_late_evidence_on_the_inclusive_tolerance_edge_reactivates_exactly_when_the_oracle_does(
    tmp_path, old_class, lane, reference_offset, target_offset,
):
    cls = old_class if lane == "old" else ProspectiveEvidenceCaptureV1
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:1], decisions=1)
    config = replace(_config(decision, fused, immutable=False, horizons=(300,)), dataset_builds_enabled=False)
    policy = config.outcome_policy
    with cls(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        capture.cycle(boundary_utc=_at(0))
        capture.cycle(boundary_utc=_at(720))
        capture.cycle(boundary_utc=_at(721))
        _snapshot(fused, token=TOKENS[0], seconds=reference_offset, price=10)
        _snapshot(fused, token=TOKENS[0], seconds=300 + target_offset, price=20)
        payload = capture.cycle(boundary_utc=_at(722))
        # SQLite julianday() resolves milliseconds, so 120.000001 s is still inside the inclusive 120 s window in
        # the base as well; the oracle works at the same resolution.
        expected = int(round(reference_offset, 3) <= policy.reference_tolerance_seconds
                       and round(target_offset, 3) <= policy.target_tolerance_seconds)
        assert payload["late_outcomes_requeued_this_cycle"] == expected
        again = capture.cycle(boundary_utc=_at(723))
        assert again["late_outcomes_requeued_this_cycle"] == 0


# ----------------------------------------------------------------------------- pending counter

def _insert(db, number, acquisition, component, availability, source):
    db.execute(
        """INSERT OR IGNORE INTO feature_evidence_snapshot_v1(snapshot_id,acquisition_id,component_name,chain,network,
           token_address,evaluated_at_utc,observed_at_utc,materialized_at_utc,source_cutoff_utc,source,provider,
           source_identity,availability,quality,payload_json,schema_version) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (f"s{number}", acquisition, component, "solana", "mainnet", "T", "x", "x", "x", "x", "s", "p", source,
         availability, 0.5, "{}", "v"),
    )


def _random_rows(rng, count):
    return [(f"a{rng.randint(0, 4)}", rng.choice(["activity", "security", "market"]),
             rng.choice(["PENDING", "PENDING", "AVAILABLE", "PARTIAL", "UNAVAILABLE"]), f"i{rng.randint(0, 3)}")
            for _ in range(count)]


@pytest.mark.parametrize("seed", range(8))
def test_pending_counter_tracks_the_anti_join_through_rollbacks_and_existing_stores(tmp_path, seed):
    rng, counter = random.Random(seed), [0]
    path = tmp_path / "legacy.sqlite3"
    db = sqlite3.connect(path, isolation_level=None)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA_SQL)
    for row in _random_rows(rng, rng.randint(0, 40)):  # a store that already holds history
        counter[0] += 1
        _insert(db, counter[0], *row)
    expected = db.execute(UNRESOLVED_PENDING_SQL).fetchone()[0]
    db.close()
    with FeatureEvidenceStoreV1(path):
        pass
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        stored = lambda: db.execute("SELECT unresolved FROM feature_evidence_pending_count_v1").fetchone()[0]
        assert stored() == expected
        for step in range(120):
            db.execute("BEGIN")
            for row in _random_rows(rng, rng.randint(1, 3)):
                counter[0] += 1
                _insert(db, counter[0], *row)
            db.execute("ROLLBACK" if rng.random() < 0.3 else "COMMIT")
            assert stored() == db.execute(UNRESOLVED_PENDING_SQL).fetchone()[0], step
    assert _unresolved_pending_snapshots(path, False) == _unresolved_pending_snapshots(path, True)


def test_pending_counter_reader_fails_closed_and_full_audit_ignores_a_drifted_counter(tmp_path):
    path = tmp_path / "feature.sqlite3"
    db = sqlite3.connect(path, isolation_level=None)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA_SQL)
    _insert(db, 1, "a1", "activity", "PENDING", "i0")
    db.close()
    with FeatureEvidenceStoreV1(path):
        pass
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("UPDATE feature_evidence_pending_count_v1 SET unresolved=-1")
    assert _unresolved_pending_snapshots(path, False) == "UNKNOWN"
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("UPDATE feature_evidence_pending_count_v1 SET unresolved=0")
    assert _unresolved_pending_snapshots(path, False) == 0  # documented trust in the counter
    assert _unresolved_pending_snapshots(path, True) == 1  # the close gate recounts


# ----------------------------------------------------------------------------- integrity rotation

def _faulty_campaign(tmp_path, fault):
    paths = _campaign_with_contract(tmp_path)
    path = paths.developer_memory_db
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("CREATE TABLE test(x,y); INSERT INTO test VALUES(1,2); CREATE INDEX probe ON test(x);")
        if fault == "index_mismatch":
            db.executescript("PRAGMA writable_schema=ON; UPDATE sqlite_schema SET sql="
                             "'CREATE INDEX probe ON test(y)' WHERE name='probe'; PRAGMA schema_version=100;")
        page = db.execute("SELECT rootpage FROM sqlite_schema WHERE name='test'").fetchone()[0]
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
    if fault == "corrupt_page":
        with path.open("r+b") as handle:
            handle.seek((page - 1) * page_size)
            handle.write(b"\xff")
    return paths, path


def _found(report, path):
    row = report["sqlite_integrity"].get(path.resolve().as_posix(), {})
    return "error" in row or any(row.get(key) not in (None, "ok") for key in ("quick_check", "integrity_check"))


def _save_history(paths, *, report=None, archive=False, replace_archive=False, **fields):
    payload = {
        "schema_version": campaign_module.CHECKPOINT_SCHEMA,
        "campaign_id": paths.campaign_id,
        "checkpoint_id": "seed",
        "recorded_at_utc": T0,
        **(report or {}),
        **fields,
    }
    payload.pop("checkpoint_digest", None)
    payload["checkpoint_digest"] = campaign_module.canonical_digest(payload)
    archived = paths.checkpoint_dir / f"{payload['checkpoint_id']}.json"
    if archive or replace_archive:
        campaign_module._atomic_json(archived, payload)
    if not archive or replace_archive:
        campaign_module._atomic_json(paths.checkpoint_latest, payload)
    return payload


def _new_manager(paths, policy=None):
    if not paths.contract.exists():
        campaign_module.create_campaign_v1(
            paths.campaign_id, policy or CampaignPolicyV1(),
            repository_root=paths.repository_root, code_head=HEAD, created_at_utc=T0,
        )
    return ProspectiveCalibrationCampaignV1(paths, policy)


def _seed_quick_failure(paths, path):
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    _save_history(paths, report=campaign_module._optional_json(paths.checkpoint_latest),
                  replace_archive=paths.checkpoint_latest.exists(), sqlite_integrity_rotation_next=stores.index(path))
    failed = _new_manager(paths)._checkpoint()
    assert _found(failed, path)
    return failed


@pytest.mark.parametrize("fault,bound", [("corrupt_page", 16), ("index_mismatch", 32)])
def test_synchronous_rotation_detects_fault_within_checkpoint_bound(tmp_path, monkeypatch, fault, bound):
    paths, path = _faulty_campaign(tmp_path, fault)
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    assert len(stores) == 16
    # Start just after the last slot that could have detected the fault.
    start = (stores.index(path) + (len(stores) if fault == "index_mismatch" else 0) + 1) % (2 * len(stores))
    _save_history(paths, sqlite_integrity_rotation_next=start)
    real_check = campaign_module._sqlite_integrity
    calls = []

    def slow_check(selected, full_check):
        calls.append((tuple(selected), full_check))
        time.sleep(0.005)
        return real_check(selected, full_check)

    monkeypatch.setattr(campaign_module, "_sqlite_integrity", slow_check)
    for step in range(bound):
        slot = (start + step) % (2 * len(stores))
        report = build_checkpoint_v1(paths, started_at_utc=T0)
        assert len(calls) == step + 1
        assert calls[-1] == ((stores[slot % len(stores)],), slot >= len(stores))
        assert report["sqlite_integrity_rotation_next"] == (slot + 1) % (2 * len(stores))
        if _found(report, path):
            assert report["sqlite_integrity_status"] == "FAILED"
            break
        assert report["sqlite_integrity_status"] == "COMPLETE"
    else:
        pytest.fail(f"fault not detected within {bound} checkpoints")
    assert step + 1 == bound
    if fault == "index_mismatch":
        assert report["sqlite_integrity_failures"][0]["check"] == "integrity"


@pytest.mark.parametrize("stored", [-1, 10 ** 6, True, "3", 2.0, None])
def test_rotation_cursor_that_is_not_a_valid_ordinal_restarts_at_the_first_store(tmp_path, stored):
    paths = _campaign_with_contract(tmp_path)
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    selected, full, current, upcoming = _checkpoint_integrity_plan(
        paths, False, {"sqlite_integrity_rotation_next": stored},
    )
    assert (selected, full, current, upcoming) == ((stores[0],), False, 0, 1)
    for valid in (0, len(stores) - 1, len(stores), 2 * len(stores) - 1):  # edges of the accepted range
        selected, full, current, upcoming = _checkpoint_integrity_plan(
            paths, False, {"sqlite_integrity_rotation_next": valid},
        )
        assert (current, full, selected) == (valid, valid >= len(stores), (stores[valid % len(stores)],))
        assert upcoming == (valid + 1) % (2 * len(stores))


def test_a_damaged_store_is_reported_as_an_error_row_never_as_an_empty_result(tmp_path):
    path = tmp_path / "damaged.sqlite3"
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("CREATE TABLE t(x); INSERT INTO t VALUES(1);")
        page = db.execute("SELECT rootpage FROM sqlite_schema WHERE name='t'").fetchone()[0]
        size = db.execute("PRAGMA page_size").fetchone()[0]
    with path.open("r+b") as handle:
        handle.seek((page - 1) * size)
        handle.write(b"\xff" * 16)
    for full in (False, True):
        result = campaign_module._sqlite_integrity((path,), full)
        row = result[path.resolve().as_posix()]
        row.pop("elapsed_seconds", None)
        assert result == {path.resolve().as_posix(): {"error": "DatabaseError"}}


def test_full_audit_checks_every_store_synchronously(tmp_path):
    paths, damaged = _faulty_campaign(tmp_path, "corrupt_page")
    stores = {
        _checkpoint_integrity_plan(paths, False, {"sqlite_integrity_rotation_next": slot})[0][0]
        for slot in range(16)
    }
    assert len(stores) == 16
    for path in stores:
        if path != damaged:
            path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("CREATE TABLE check_fixture(x)")
    report = build_checkpoint_v1(paths, started_at_utc=T0, full_audit=True)
    assert report["sqlite_integrity_status"] == "FAILED" and report["sqlite_integrity_rotation_next"] is None
    assert set(report["sqlite_integrity"]) == {path.resolve().as_posix() for path in stores}
    assert _found(report, damaged)
    for path in stores:
        if path != damaged:
            row = report["sqlite_integrity"][path.resolve().as_posix()]
            assert row["quick_check"] == row["integrity_check"] == "ok"


def test_clean_close_keeps_final_sqlite_integrity_failure(tmp_path, monkeypatch):
    paths, path = _faulty_campaign(tmp_path, "index_mismatch")
    manager = object.__new__(ProspectiveCalibrationCampaignV1)
    manager.paths = paths
    manager.capture_workers = {}
    monkeypatch.setattr(manager, "_measure_open_writers", lambda _: {"count": 0})
    monkeypatch.setattr(manager, "_measure_orphan_processes", lambda: {"processes": []})
    with pytest.raises(RuntimeError, match="^FINAL_SQLITE_INTEGRITY_FAILED$"):
        manager._final_sqlite_cleanup()
    cleanup = json.loads((paths.root / "reports/final-cleanup.json").read_text(encoding="utf-8"))
    assert cleanup["databases"][str(path.resolve())]["integrity_check"] != "ok"


def test_failed_periodic_integrity_check_blocks_readiness(tmp_path, monkeypatch):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    slot = stores.index(path)
    _save_history(paths, sqlite_integrity_rotation_next=slot)

    manager = object.__new__(ProspectiveCalibrationCampaignV1)
    manager.paths = paths
    manager.policy = CampaignPolicyV1()
    manager.contract = {"created_at_utc": T0}
    transitions = []
    monkeypatch.setattr(campaign_module, "_transition", lambda _, state, **detail: transitions.append((state, detail)))

    failed = manager._checkpoint()
    key = path.resolve().as_posix()
    assert _found(failed, path) and failed["sqlite_integrity_status"] == "FAILED"
    # Depending on its version, SQLite reports this damage as a result row or raises.
    row = failed["sqlite_integrity"][key]
    detail = {"last_error": row["error"]} if "error" in row else {"last_result": row["quick_check"]}
    initial_failure = {
        "path": key, "check": "quick",
        "first_checkpoint_id": failed["checkpoint_id"], "last_checkpoint_id": failed["checkpoint_id"],
        **detail,
    }
    assert failed["sqlite_integrity_failures"] == [initial_failure]
    assert failed["sqlite_integrity_clearances"] == []
    blocker = "SQLITE_INTEGRITY_FAILED"
    assert blocker in failed["readiness"]["blockers"]
    assert transitions[-1][0] == "DEGRADED" and blocker in transitions[-1][1]["reason_codes"]

    following = manager._checkpoint()
    assert following["sqlite_integrity_status"] == "COMPLETE"
    assert key not in following["sqlite_integrity"]
    assert following["sqlite_integrity_failures"] == [initial_failure]
    assert blocker in following["readiness"]["blockers"]
    assert transitions[-1][0] == "DEGRADED" and blocker in transitions[-1][1]["reason_codes"]

    def choose_slot(report):
        _save_history(paths, report=report, replace_archive=True, sqlite_integrity_rotation_next=slot)

    choose_slot(following)
    repeated = manager._checkpoint()
    latest_failure = {**initial_failure, "last_checkpoint_id": repeated["checkpoint_id"]}
    assert repeated["sqlite_integrity_failures"] == [latest_failure]
    assert repeated["checkpoint_id"] != failed["checkpoint_id"]

    # An absent store and a subsequently healthy periodic check both retain the entry.
    path.unlink()
    missing = manager._checkpoint(full_audit=True)
    assert missing["sqlite_integrity_failures"] == [latest_failure] and missing["sqlite_integrity_clearances"] == []
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE repaired(x)")
    choose_slot(missing)
    repaired = manager._checkpoint()
    assert repaired["sqlite_integrity_status"] == "COMPLETE"
    assert repaired["sqlite_integrity"][key]["quick_check"] == "ok"
    assert repaired["sqlite_integrity_failures"] == [latest_failure]
    assert blocker in repaired["readiness"]["blockers"]

    cleared = manager._checkpoint(full_audit=True)
    assert cleared["sqlite_integrity_status"] == "COMPLETE"
    assert cleared["sqlite_integrity_failures"] == []
    clearance = {**latest_failure, "cleared_checkpoint_id": cleared["checkpoint_id"]}
    assert cleared["sqlite_integrity_clearances"] == [clearance]
    archived = paths.checkpoint_dir / f'{cleared["checkpoint_id"]}.json'
    assert json.loads(archived.read_text(encoding="utf-8"))["sqlite_integrity_clearances"] == [clearance]
    assert blocker not in cleared["readiness"]["blockers"]
    assert blocker not in transitions[-1][1]["reason_codes"]


@pytest.mark.parametrize("exception", [OSError, RuntimeError])
def test_integrity_store_exception_is_published_and_other_stores_are_checked(tmp_path, monkeypatch, exception):
    paths, broken = _faulty_campaign(tmp_path, "healthy")
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    healthy = stores[stores.index(broken) + 1]
    with FeatureEvidenceStoreV1(healthy):
        pass

    real_resolve = Path.resolve

    def resolve(path, *args, **kwargs):
        if path == broken:
            raise exception("injected path resolution error")
        return real_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    _save_history(paths, sqlite_integrity_rotation_next=stores.index(broken))
    periodic = build_checkpoint_v1(paths, started_at_utc=T0)
    assert periodic["sqlite_integrity_status"] == "FAILED"
    assert periodic["sqlite_integrity"][broken.as_posix()] == {"error": exception.__name__}
    assert periodic["sqlite_integrity_failures"][0]["last_error"] == exception.__name__
    assert periodic["sqlite_integrity_rotation_next"] == stores.index(healthy)
    audit = build_checkpoint_v1(paths, started_at_utc=T0, full_audit=True)
    assert audit["sqlite_integrity"][healthy.as_posix()]["integrity_check"] == "ok"
    assert audit["sqlite_integrity_status"] == "FAILED"
    assert {entry["check"] for entry in audit["sqlite_integrity_failures"]} == {"quick", "integrity"}


@pytest.mark.parametrize("damage", ["delete", "invalid_json", "invalid_digest", "archive_only"])
def test_manager_restart_recovers_failure_and_cursor_from_archive(tmp_path, damage):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    if damage == "archive_only":
        _new_manager(paths)._checkpoint()
    failed = _seed_quick_failure(paths, path)
    if damage in ("delete", "archive_only"):
        paths.checkpoint_latest.unlink()
    elif damage == "invalid_json":
        paths.checkpoint_latest.write_text("{", encoding="utf-8")
    else:
        campaign_module._atomic_json(paths.checkpoint_latest, {**failed, "sqlite_integrity_failures": []})
    if damage == "archive_only":
        (paths.checkpoint_dir / "unreadable.json").write_text("{", encoding="utf-8")

    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_rotation_next"] == failed["sqlite_integrity_rotation_next"] + 1
    assert restarted["sqlite_integrity_failures"] == failed["sqlite_integrity_failures"]
    assert "SQLITE_INTEGRITY_FAILED" in restarted["readiness"]["blockers"]
    assert "SQLITE_INTEGRITY_FAILED" in campaign_module._read_json(paths.lifecycle)["reason_codes"]


def test_recovery_prefers_newer_archived_failure_and_cursor_over_fresh_mtime(tmp_path):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    stores = campaign_module._checkpoint_stores(paths)
    _save_history(paths, sqlite_integrity_rotation_next=stores.index(path) - 1)
    before = _new_manager(paths)._checkpoint()
    failed = _new_manager(paths)._checkpoint()
    assert _found(failed, path)
    _save_history(paths, report=before)
    future = time.time() + 3600
    os.utime(paths.checkpoint_latest, (future, future))

    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_failures"] == failed["sqlite_integrity_failures"]
    assert restarted["sqlite_integrity_rotation_next"] == failed["sqlite_integrity_rotation_next"] + 1
    assert "SQLITE_INTEGRITY_FAILED" in restarted["readiness"]["blockers"]


def test_recovery_blocks_readiness_when_only_pre_failure_archive_survives(tmp_path):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    before = _new_manager(paths)._checkpoint()
    failed = _seed_quick_failure(paths, path)
    assert failed["checkpoint_id"] != before["checkpoint_id"]
    (paths.checkpoint_dir / f"{failed['checkpoint_id']}.json").unlink()
    paths.checkpoint_latest.unlink()

    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_status"] == "FAILED"
    assert any(row.get("last_error") == "CHECKPOINT_INTEGRITY_HISTORY_REGRESSED"
               for row in restarted["sqlite_integrity_failures"])
    assert "SQLITE_INTEGRITY_FAILED" in restarted["readiness"]["blockers"]
    assert "SQLITE_INTEGRITY_FAILED" in campaign_module._read_json(paths.lifecycle)["reason_codes"]


def test_recovery_keeps_active_failures_when_checkpoint_times_tie(tmp_path):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, path)
    _save_history(paths, report=failed, checkpoint_id="same-time-other-copy", sqlite_integrity_failures=[])
    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_failures"][:-1] == failed["sqlite_integrity_failures"]
    assert restarted["sqlite_integrity_failures"][-1]["last_error"] == "CHECKPOINT_INTEGRITY_HISTORY_AMBIGUOUS"
    assert restarted["sqlite_integrity_rotation_next"] == failed["sqlite_integrity_rotation_next"] + 1
    assert "SQLITE_INTEGRITY_FAILED" in restarted["readiness"]["blockers"]


@pytest.mark.parametrize("target", ["latest", "archive"])
def test_recovery_skips_deeply_nested_checkpoint_json(tmp_path, target):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, path)
    bad = paths.checkpoint_latest if target == "latest" else paths.checkpoint_dir / "nested.json"
    bad.write_text('{"nested":' + "[" * 10000 + "0" + "]" * 10000 + "}", encoding="utf-8")
    if target == "archive":
        paths.checkpoint_latest.unlink()
    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_failures"] == failed["sqlite_integrity_failures"]
    assert restarted["sqlite_integrity_rotation_next"] == failed["sqlite_integrity_rotation_next"] + 1


def test_checkpoint_identity_advances_when_wall_clock_repeats(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    first = _new_manager(paths)._checkpoint()
    second = _new_manager(paths)._checkpoint()
    assert second["recorded_at_utc"] > first["recorded_at_utc"]
    assert second["checkpoint_id"] != first["checkpoint_id"]
    assert second["sqlite_integrity_rotation_next"] == first["sqlite_integrity_rotation_next"] + 1


def test_backward_clock_checkpoint_still_advances(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    initial_time = campaign_module.parse_utc(T0)
    monkeypatch.setattr(campaign_module, "utc_now", lambda: initial_time.isoformat())
    first = _new_manager(paths)._checkpoint()
    monkeypatch.setattr(campaign_module, "utc_now", lambda: (initial_time - timedelta(hours=1)).isoformat())
    second = _new_manager(paths)._checkpoint()
    assert campaign_module.parse_utc(second["recorded_at_utc"]) > initial_time
    assert second["publication_seq"] == first["publication_seq"] + 1
    assert second["sqlite_integrity_rotation_next"] == first["sqlite_integrity_rotation_next"] + 1


def test_legacy_clock_rollback_across_processes_retains_cursor_and_failure(tmp_path):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    manager = _new_manager(paths)
    slot = campaign_module._checkpoint_stores(paths).index(database)
    _save_history(paths, sqlite_integrity_rotation_next=slot - 1)
    legacy = subprocess.run([
        "git", "show", "7665298:src/m3m3/campaign/prospective_calibration_campaign_v1.py",
    ], cwd=REPO, capture_output=True)
    if legacy.returncode:
        # Only the missing historical object is skipped; any other Git error fails.
        assert b"7665298" in legacy.stderr, legacy.stderr
        pytest.skip("legacy revision is not part of this repository")
    legacy_source = legacy.stdout
    child = """
import json, sys
from pathlib import Path
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
exec(compile(sys.stdin.buffer.read(), campaign.__file__, "exec"), campaign.__dict__)
campaign.utc_now = lambda: sys.argv[2]
paths = campaign.CampaignPathsV1.create("campaign-1", Path(sys.argv[1]))
print(json.dumps(campaign.ProspectiveCalibrationCampaignV1(paths, campaign.CampaignPolicyV1())._checkpoint()))
"""
    reports = [
        json.loads(subprocess.check_output([sys.executable, "-c", child, str(tmp_path), clock],
                                          input=legacy_source, cwd=REPO))
        for clock in ("2026-11-16T13:00:00Z", "2026-11-16T12:00:00Z")
    ]
    first, failed = reports
    assert first["sqlite_integrity_rotation_next"] == slot
    assert failed["sqlite_integrity_rotation_next"] == slot + 1 and _found(failed, database)
    recovered = manager._checkpoint()
    assert recovered["sqlite_integrity_rotation_next"] == slot + 2
    assert all(row in recovered["sqlite_integrity_failures"] for row in failed["sqlite_integrity_failures"])
    assert "SQLITE_INTEGRITY_FAILED" in recovered["readiness"]["blockers"]
    assert recovered["publication_seq"] == 1


def test_recovery_prefers_publication_sequence_over_timestamp(tmp_path):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, database)
    later_wall_time = (campaign_module.parse_utc(failed["recorded_at_utc"]) + timedelta(hours=1)).isoformat()
    _save_history(paths, checkpoint_id=failed["checkpoint_id"], publication_seq=1, stores_seen={},
                  recorded_at_utc=later_wall_time, sqlite_integrity_rotation_next=2, replace_archive=True)
    failed = _save_history(paths, report=failed, checkpoint_id="00000000000000000002-later",
                           publication_seq=2, archive=True)
    # The valid latest still points to publication 1, with a later wall clock.
    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_rotation_next"] == failed["sqlite_integrity_rotation_next"] + 1
    assert restarted["sqlite_integrity_failures"][:1] == failed["sqlite_integrity_failures"]
    assert restarted["publication_seq"] == 3
    assert campaign_module.parse_utc(restarted["recorded_at_utc"]) > campaign_module.parse_utc(later_wall_time)


@pytest.mark.parametrize("case", ["numbered_healthy_copy", "numbered_disjoint_failures", "legacy"])
def test_same_checkpoint_id_with_conflicting_digests_retains_both_failures(tmp_path, case):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, database)
    if case == "legacy":
        report = {key: value for key, value in failed.items() if key not in {"publication_seq", "stores_seen"}}
        (paths.checkpoint_dir / f"{failed['checkpoint_id']}.json").unlink()
        failed = _save_history(paths, report=report, checkpoint_id="legacy", archive=True)
        campaign_module._transition(paths, "DEGRADED", last_checkpoint_id="legacy")
    second_failure = {
        **failed["sqlite_integrity_failures"][0],
        "path": paths.market_db.as_posix(), "check": "read",
    }
    disjoint = case == "numbered_disjoint_failures"
    latest = _save_history(paths, report=failed, sqlite_integrity_failures=[second_failure] if disjoint else [])
    restarted = _new_manager(paths)._checkpoint()
    assert all(row in restarted["sqlite_integrity_failures"] for row in failed["sqlite_integrity_failures"])
    if disjoint:
        assert second_failure in restarted["sqlite_integrity_failures"]
    assert restarted["sqlite_integrity_failures"][-1]["last_error"] == "CHECKPOINT_INTEGRITY_HISTORY_AMBIGUOUS"
    assert "SQLITE_INTEGRITY_FAILED" in restarted["readiness"]["blockers"]
    assert "SQLITE_INTEGRITY_FAILED" in campaign_module._read_json(paths.lifecycle)["reason_codes"]
    preserved = [campaign_module._load_checkpoint(paths, path) for path in paths.checkpoint_dir.glob("*.json")]
    assert latest in preserved


def test_archive_index_is_verified_and_rebuilt_without_trusting_its_digest(tmp_path):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, database)
    paths.checkpoint_latest.unlink()
    index = campaign_module._read_json(paths.checkpoint_index)
    index.pop("index_digest")
    index["entries"][0]["digest"] = "0" * 64
    index["index_digest"] = campaign_module.canonical_digest(index)
    campaign_module._atomic_json(paths.checkpoint_index, index)
    recovered = campaign_module._CheckpointHistory(paths)
    assert recovered.predecessor == failed
    assert campaign_module._read_json(paths.checkpoint_index)["entries"][0]["digest"] == failed["checkpoint_digest"]


def test_index_rebuilds_when_lifecycle_head_is_newer(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _new_manager(paths)
    old = manager._checkpoint()
    stamp = paths.checkpoint_dir.stat()
    failure = {
        "path": paths.developer_memory_db.as_posix(), "check": "quick",
        "first_checkpoint_id": "failure", "last_checkpoint_id": "failure", "last_result": "corrupt",
    }
    failed = _save_history(paths, report=old, archive=True, checkpoint_id="00000000000000000002-failed",
                           publication_seq=2, sqlite_integrity_rotation_next=7,
                           sqlite_integrity_failures=[failure])
    os.utime(paths.checkpoint_dir, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    campaign_module._transition(paths, "DEGRADED", last_checkpoint_id=failed["checkpoint_id"])
    assert campaign_module._read_json(paths.checkpoint_index)["entries"][0]["seq"] == 1
    successor = manager._checkpoint()
    assert successor["publication_seq"] == 3
    assert successor["sqlite_integrity_rotation_next"] == 8
    assert failure in successor["sqlite_integrity_failures"]


def test_interrupted_archive_write_invalidates_index_even_with_unchanged_stamp(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _new_manager(paths)
    first = manager._checkpoint()
    stamp = paths.checkpoint_dir.stat()
    atomic = campaign_module._atomic_json
    failure = {
        "path": paths.developer_memory_db.as_posix(), "check": "quick",
        "first_checkpoint_id": "failure", "last_checkpoint_id": "failure", "last_result": "corrupt",
    }

    def interrupt_index_write(target, report):
        if target == paths.checkpoint_index:
            os.utime(paths.checkpoint_dir, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
            raise OSError("injected interruption before index replacement")
        atomic(target, report)

    failed = dict(first, checkpoint_id="00000000000000000002-failed", publication_seq=2,
                  sqlite_integrity_failures=[failure])
    failed.pop("checkpoint_digest")
    failed["checkpoint_digest"] = campaign_module.canonical_digest(failed)
    history = campaign_module._CheckpointHistory(paths)
    with monkeypatch.context() as patch:
        patch.setattr(campaign_module, "_atomic_json", interrupt_index_write)
        with pytest.raises(OSError, match="before index replacement"):
            history.publish(failed)
    recovered = campaign_module._CheckpointHistory(paths).predecessor
    assert recovered["publication_seq"] == 2
    assert recovered["sqlite_integrity_failures"] == [failure]


def test_index_loss_and_corrupt_head_preserve_all_verified_archive_failures(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _new_manager(paths)
    first = manager._checkpoint()
    older_failure = {
        "path": paths.market_db.as_posix(), "check": "quick",
        "first_checkpoint_id": first["checkpoint_id"], "last_checkpoint_id": first["checkpoint_id"],
        "last_result": "older failure",
    }
    newer_failure = {**older_failure, "path": paths.developer_memory_db.as_posix(), "last_result": "newer failure"}
    _save_history(paths, report=first, replace_archive=True, sqlite_integrity_failures=[older_failure])
    _save_history(paths, report=first, archive=True, checkpoint_id="00000000000000000002-verified",
                  publication_seq=2, sqlite_integrity_rotation_next=7, sqlite_integrity_failures=[newer_failure])
    for sequence in range(3, 11):
        (paths.checkpoint_dir / f"{sequence:020d}-corrupt.json").write_text("{", encoding="utf-8")
    paths.checkpoint_index.unlink()
    paths.checkpoint_latest.unlink()

    successor = manager._checkpoint()
    assert successor["publication_seq"] == 11
    assert successor["sqlite_integrity_rotation_next"] == 8
    assert older_failure in successor["sqlite_integrity_failures"]
    assert newer_failure in successor["sqlite_integrity_failures"]
    assert "SQLITE_INTEGRITY_FAILED" in successor["readiness"]["blockers"]
    later = manager._checkpoint()
    assert later["publication_seq"] == 12
    assert older_failure in later["sqlite_integrity_failures"]


def test_lifecycle_confirmed_downgrade_blocks_until_full_audit(tmp_path):
    paths, database = _faulty_campaign(tmp_path, "healthy")
    with FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3"):
        pass
    manager = _new_manager(paths)
    first = manager._checkpoint()
    legacy = {key: value for key, value in first.items() if key not in {"publication_seq", "stores_seen"}}
    failure = {
        "path": database.as_posix(), "check": "quick",
        "first_checkpoint_id": "downgraded", "last_checkpoint_id": "downgraded", "last_result": "corrupt",
    }
    _save_history(paths, report=legacy, archive=True, checkpoint_id="downgraded",
                  recorded_at_utc="2026-01-01T00:00:00Z", sqlite_integrity_failures=[failure])
    campaign_module._transition(paths, "DEGRADED", last_checkpoint_id="downgraded")
    successor = manager._checkpoint()
    assert successor["publication_seq"] == 2
    assert failure in successor["sqlite_integrity_failures"]
    assert any(row.get("last_error") == "CHECKPOINT_INTEGRITY_HISTORY_MIXED_VERSION"
               for row in successor["sqlite_integrity_failures"])
    assert "SQLITE_INTEGRITY_FAILED" in successor["readiness"]["blockers"]
    assert manager._checkpoint()["sqlite_integrity_failures"] == successor["sqlite_integrity_failures"]
    audited = manager._checkpoint(full_audit=True)
    assert audited["sqlite_integrity_failures"] == []
    assert "SQLITE_INTEGRITY_FAILED" not in audited["readiness"]["blockers"]


def test_archive_index_limits_numbered_recovery_and_steady_state_lookups(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    for sequence in range(1, 14):
        _save_history(paths, checkpoint_id=f"{sequence:020d}-test", publication_seq=sequence,
                      stores_seen={}, archive=True)
    load = campaign_module._load_checkpoint
    lookups = []

    def count_lookup(paths, source, **kwargs):
        lookups.append(source)
        return load(paths, source, **kwargs)

    monkeypatch.setattr(campaign_module, "_load_checkpoint", count_lookup)
    assert campaign_module._CheckpointHistory(paths).predecessor["publication_seq"] == 13
    assert len([source for source in lookups if source.parent == paths.checkpoint_dir]) == 8
    real_scandir = os.scandir

    def fail_archive_scan(path):
        assert Path(path) != paths.checkpoint_dir
        return real_scandir(path)

    monkeypatch.setattr(os, "scandir", fail_archive_scan)
    lookups.clear()
    assert _new_manager(paths)._checkpoint()["publication_seq"] == 14
    assert len([source for source in lookups if source.parent == paths.checkpoint_dir]) == 1


@pytest.mark.parametrize("failure", ["degraded", "blocker", "deeply_nested"])
def test_cli_status_reports_unhealthy_campaign_with_nonzero_exit(tmp_path, monkeypatch, capsys, failure):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    state = "DEGRADED" if failure == "degraded" else "RUNNING"
    campaign_module._transition(paths, state)
    if failure == "blocker":
        _save_history(paths, readiness={"blockers": ["SQLITE_INTEGRITY_FAILED"]})
    if failure == "deeply_nested":
        paths.checkpoint_latest.parent.mkdir(parents=True)
        paths.checkpoint_latest.write_text('{"nested":' + "[" * 10000 + "0" + "]" * 10000 + "}", encoding="utf-8")

    assert campaign_module.main(["status", "--campaign-id", paths.campaign_id]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["state"] == state
    if failure == "blocker":
        assert report["readiness_blockers"] == ["SQLITE_INTEGRITY_FAILED"]
    if failure == "deeply_nested":
        assert report["checkpoint"] is None
        assert "CHECKPOINT_INVALID" in report["reason_codes"]


@pytest.mark.parametrize("sidecar", [False, True], ids=["no_sidecar", "sidecar"])
def test_cli_status_rejects_live_lifecycle_with_missing_checkpoint(tmp_path, monkeypatch, capsys, sidecar):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    campaign_module._atomic_json(paths.manager_pid, {"pid": os.getpid()})
    campaign_module._transition(
        paths, "RUNNING", last_checkpoint_id="00000000000000000001-missing",
        last_durable_evidence_at_utc=campaign_module.utc_now(),
    )
    if sidecar:
        campaign_module._atomic_json(paths.readiness_root / "campaign-readiness.json", {"blockers": []})
    assert campaign_module.main(["status", "--campaign-id", paths.campaign_id]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["live"] and report["checkpoint"] is None
    assert "LIFECYCLE_CHECKPOINT_MISSING" in report["reason_codes"]


def test_cli_checkpoint_exit_zero_acknowledges_verified_report_with_blockers(tmp_path, monkeypatch, capsys):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    atomic = campaign_module._atomic_json

    def deliver(source, payload):
        atomic(source, payload)
        if source == paths.checkpoint_request:
            _save_history(paths, readiness={"blockers": ["SQLITE_INTEGRITY_FAILED"]})

    monkeypatch.setattr(campaign_module, "_atomic_json", deliver)
    assert campaign_module.main(["checkpoint", "--campaign-id", paths.campaign_id]) == 0
    assert json.loads(capsys.readouterr().out)["readiness"]["blockers"] == ["SQLITE_INTEGRITY_FAILED"]


def test_manager_restart_fails_closed_when_no_checkpoint_history_is_readable(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    first = manager._checkpoint()
    archive = paths.checkpoint_dir / f"{first['checkpoint_id']}.json"
    archive.write_text("{", encoding="utf-8")
    paths.checkpoint_latest.unlink()
    reason = "CHECKPOINT_PUBLICATION_SEQUENCE_UNAVAILABLE"
    with pytest.raises(RuntimeError, match=reason):
        manager._checkpoint()
    assert manager.run() == 1
    assert set(paths.checkpoint_dir.glob("*.json")) == {archive}
    assert not paths.checkpoint_latest.exists()
    assert reason in campaign_module.campaign_status_v1(paths)["readiness_blockers"]
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"


def test_manager_restart_recovers_archive_written_before_latest_publication(tmp_path, monkeypatch):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    _save_history(paths, sqlite_integrity_rotation_next=stores.index(path))
    real_write = campaign_module._atomic_json

    def interrupted_publish(target, payload):
        if target == paths.checkpoint_latest:
            raise OSError("injected interruption after archiving")
        return real_write(target, payload)

    with monkeypatch.context() as patch:
        patch.setattr(campaign_module, "_atomic_json", interrupted_publish)
        with pytest.raises(OSError, match="after archiving"):
            _new_manager(paths)._checkpoint()
    archived, = [path for path in paths.checkpoint_dir.glob("*.json") if path.stem != "seed"]
    failed = campaign_module._read_json(archived)
    restarted = _new_manager(paths)._checkpoint()
    assert restarted["sqlite_integrity_rotation_next"] == failed["sqlite_integrity_rotation_next"] + 1
    assert restarted["sqlite_integrity_failures"] == failed["sqlite_integrity_failures"]


@pytest.mark.parametrize("row", [None, 42, {"path": [], "check": {}}, {"path": "store", "check": "quick", "last_result": []}])
def test_manager_restart_preserves_malformed_failure_rows(tmp_path, row):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, path)
    _save_history(paths, report=failed, replace_archive=True,
                  sqlite_integrity_failures=[*failed["sqlite_integrity_failures"], row])
    report = _new_manager(paths)._checkpoint()
    entries = report["sqlite_integrity_failures"]
    assert entries[:-1] == failed["sqlite_integrity_failures"]
    assert entries[-1]["malformed"] is True
    assert json.loads(entries[-1]["original_row_json"]) == row
    assert "SQLITE_INTEGRITY_FAILED" in report["readiness"]["blockers"]
    audit = _new_manager(paths)._checkpoint(full_audit=True)
    assert entries[-1] in audit["sqlite_integrity_failures"]
    assert audit["sqlite_integrity_clearances"] == []


def test_full_audit_requires_both_checks_ok_before_clearing_either_failure(tmp_path):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, path)
    path.unlink()
    _faulty_campaign(tmp_path, "index_mismatch")
    report = _new_manager(paths)._checkpoint(full_audit=True)
    row = report["sqlite_integrity"][path.as_posix()]
    assert row["quick_check"] == "ok" and row["integrity_check"] != "ok"
    assert report["sqlite_integrity_failures"][0] == failed["sqlite_integrity_failures"][0]
    assert {item["check"] for item in report["sqlite_integrity_failures"]} == {"quick", "integrity"}
    assert report["sqlite_integrity_clearances"] == []
    path.unlink()
    _faulty_campaign(tmp_path, "healthy")
    cleared = _new_manager(paths)._checkpoint(full_audit=True)
    assert cleared["sqlite_integrity_failures"] == []
    assert {item["check"] for item in cleared["sqlite_integrity_clearances"]} == {"quick", "integrity"}


def _prepare_isolated_finalization(paths, monkeypatch):
    with FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3"):
        pass
    manager = _new_manager(paths)
    for operation in ("_drain_pipeline", "_refresh_full_evidence_report"):
        monkeypatch.setattr(manager, operation, lambda **_: None)
    monkeypatch.setattr(manager, "_freeze_replay_tails", lambda: ({}, {}))
    monkeypatch.setattr(manager, "_replay", lambda *_, **__: {})
    monkeypatch.setattr(manager, "_measure_open_writers", lambda _: {"count": 0})
    monkeypatch.setattr(manager, "_measure_orphan_processes", lambda: {"processes": []})
    return manager


def _prepare_run_through_stop(paths, monkeypatch):
    manager = _prepare_isolated_finalization(paths, monkeypatch)
    for operation in ("_start_market", "_wait_market_store", "_open_pipeline", "_stop_market", "_write_heartbeat"):
        monkeypatch.setattr(manager, operation, lambda: None)
    campaign_module._atomic_json(paths.stop_request, {})
    return manager


def test_unsampled_store_file_presence_survives_deletion(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _new_manager(paths)
    database = paths.feature_root / "extra.sqlite3"
    database.parent.mkdir(parents=True, exist_ok=True)
    database.touch()
    first = manager._checkpoint()
    assert database.as_posix() not in first["sqlite_integrity"]
    database.unlink()
    successor = manager._checkpoint()
    assert [sequence for name, sequence in successor["stores_seen"].items() if Path(name) == database] == [
        first["publication_seq"],
    ]


@pytest.mark.skipif(os.name != "nt", reason="Windows store identity")
@pytest.mark.parametrize("evidence", ["legacy_presence", "legacy_failure", "unsampled_file"])
def test_windows_store_case_and_separators_cannot_hide_missing_store(tmp_path, monkeypatch, evidence):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    database = paths.developer_memory_db.with_name("Developer-Memory.sqlite3")
    first = manager._checkpoint()
    if evidence == "unsampled_file":
        database = database.with_suffix(".SQLite3")
        database.touch()
        observed = manager._checkpoint()
        assert database.as_posix() not in observed["sqlite_integrity"]
        database.unlink()
        assert observed["stores_seen"][paths.developer_memory_db.as_posix().lower()] == observed["publication_seq"]
    elif evidence == "legacy_presence":
        _save_history(paths, report=first, replace_archive=True, stores_seen={database.as_posix(): 1})
    else:
        failure = {
            "path": str(database), "check": "quick", "first_checkpoint_id": first["checkpoint_id"],
            "last_checkpoint_id": first["checkpoint_id"], "last_result": "corrupt",
        }
        _save_history(paths, report=first, replace_archive=True, sqlite_integrity_failures=[failure])
    assert manager.run() == 1
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    expected = "MISSING_STORE_WITH_ACTIVE_FAILURE" if evidence == "legacy_failure" else "MISSING_PREVIOUSLY_PRESENT_STORE"
    assert cleanup["databases"][str(paths.developer_memory_db)]["error"] == expected
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"


def test_checkpoint_readiness_blocks_when_pending_singleton_is_missing(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    database = paths.feature_root / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(database):
        pass
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("DELETE FROM feature_evidence_pending_count_v1")
    checkpoint = _new_manager(paths)._checkpoint()
    assert checkpoint["durable_counts"]["feature_snapshots_pending"] == "UNKNOWN"
    assert "PENDING_EVIDENCE_UNMEASURABLE" in checkpoint["readiness"]["blockers"]


@pytest.mark.parametrize("history", ["stale_latest", "older_presence_only"])
def test_run_fails_when_missing_store_was_present_in_archive(tmp_path, monkeypatch, history):
    paths, path = _faulty_campaign(tmp_path, "healthy")
    manager = _prepare_run_through_stop(paths, monkeypatch)
    older = manager._checkpoint(full_audit=True)
    assert path.as_posix() in older["sqlite_integrity"]
    if history == "stale_latest":
        path.unlink()
        _faulty_campaign(tmp_path, "corrupt_page")
        _seed_quick_failure(paths, path)
        _save_history(paths, report=older)
    path.unlink()
    if history == "older_presence_only":
        assert not manager._checkpoint()["sqlite_integrity_failures"]
    assert manager.run() == 1

    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup["reason"] == "FINAL_SQLITE_INTEGRITY_FAILED"
    expected = "MISSING_STORE_WITH_ACTIVE_FAILURE" if history == "stale_latest" else "MISSING_PREVIOUSLY_PRESENT_STORE"
    assert cleanup["databases"][str(path)]["error"] == expected
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"
    assert not (paths.root / "reports/final-report.json").exists()


@pytest.mark.parametrize("legacy", [False, True])
def test_run_fails_when_market_snapshot_was_the_only_archived_presence(tmp_path, monkeypatch, legacy):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    _snapshot(paths.market_db, token=TOKENS[0], seconds=0, price=10)
    report = manager._checkpoint()
    market = paths.market_db.as_posix()
    assert report["durable_counts"]["market_fused_snapshots"] == 1
    assert market not in report["sqlite_integrity"]
    if legacy:
        (paths.checkpoint_dir / f"{report['checkpoint_id']}.json").unlink()
        payload = {key: value for key, value in report.items() if key not in {"publication_seq", "stores_seen"}}
        _save_history(paths, report=payload, checkpoint_id="legacy-market", replace_archive=True)
        campaign_module._transition(paths, "DEGRADED", last_checkpoint_id="legacy-market")
        paths.market_db.unlink()
    else:
        monkeypatch.setattr(manager, "_stop_market", lambda: paths.market_db.unlink(missing_ok=True))

    assert manager.run() == 1
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup["databases"][str(paths.market_db)] == {"error": "MISSING_PREVIOUSLY_PRESENT_STORE"}
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"


def test_run_preserves_latest_before_replacing_it_and_repairs_truncated_archive(tmp_path, monkeypatch):
    paths, database = _faulty_campaign(tmp_path, "healthy")
    manager = _prepare_run_through_stop(paths, monkeypatch)
    report = manager._checkpoint(full_audit=True)
    archive = paths.checkpoint_dir / f"{report['checkpoint_id']}.json"
    archive.write_text("{", encoding="utf-8")
    database.unlink()
    real_write = campaign_module._atomic_json

    def check_preservation(source, payload):
        if source == paths.checkpoint_latest:
            assert campaign_module._load_checkpoint(paths, archive) == report
        return real_write(source, payload)

    monkeypatch.setattr(campaign_module, "_atomic_json", check_preservation)
    assert manager.run() == 1
    assert campaign_module._load_checkpoint(paths, archive) == report
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup["databases"][str(database)] == {"error": "MISSING_PREVIOUSLY_PRESENT_STORE"}
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"


def test_active_integrity_failure_stops_run_before_replay(tmp_path, monkeypatch):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    manager = _prepare_run_through_stop(paths, monkeypatch)
    assert manager._checkpoint(full_audit=True)["sqlite_integrity_failures"]
    database.unlink()
    replay_calls = []
    monkeypatch.setattr(manager, "_replay", lambda *_, **__: replay_calls.append(True) or {})
    assert manager.run() == 1
    assert replay_calls == []
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"


@pytest.mark.parametrize("unknown", ["open_writers", "orphan_processes"])
def test_run_never_closes_with_unknown_process_diagnostics(tmp_path, monkeypatch, unknown):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    if unknown == "open_writers":
        monkeypatch.setattr(manager, "_measure_open_writers", lambda _: {"count": "UNKNOWN"})
    else:
        monkeypatch.setattr(manager, "_measure_orphan_processes", lambda: {"processes": "UNKNOWN"})
    assert manager.run() == 1
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup[unknown] == "UNKNOWN"
    assert cleanup["reason"] == "FINAL_PROCESS_DIAGNOSTICS_UNAVAILABLE"
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"
    assert not (paths.root / "reports/final-report.json").exists()


@pytest.mark.parametrize("finding", ["open_writers", "orphan_processes"])
def test_run_never_closes_with_positive_process_findings(tmp_path, monkeypatch, finding):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    if finding == "open_writers":
        monkeypatch.setattr(manager, "_measure_open_writers", lambda _: {"count": 1})
    else:
        monkeypatch.setattr(manager, "_measure_orphan_processes", lambda: {"processes": [{"pid": 4242}]})
    assert manager.run() == 1
    reason = "FINAL_PROCESSES_STILL_ACTIVE"
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup[finding] and cleanup["reason"] == reason
    assert reason in campaign_module.campaign_status_v1(paths)["readiness_blockers"]
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"
    assert not (paths.root / "reports/final-report.json").exists()
    (paths.readiness_root / "campaign-readiness.json").unlink()
    assert reason in campaign_module.campaign_checkpoint_readiness_blockers_v1(paths)


def test_run_with_attached_supervisor_fails_closed_even_after_stop(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    running = True

    def market_status(config):
        return {"supervisor": {"state": "RUNNING" if running else "STOPPED"}}

    def stop_market():
        nonlocal running
        running = False

    monkeypatch.setattr(campaign_module, "campaign_status", market_status)
    for method in ("_start_market", "_measure_open_writers", "_measure_orphan_processes"):
        monkeypatch.setattr(manager, method, getattr(type(manager), method).__get__(manager))
    monkeypatch.setattr(manager, "_stop_market", stop_market)
    assert manager.run() == 1
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    for audit in cleanup["process_audit"].values():
        assert audit["reason"] == "MARKET_SUPERVISOR_NOT_OWNED_BY_THIS_MANAGER"
    assert "FINAL_PROCESS_DIAGNOSTICS_UNAVAILABLE" in campaign_module.campaign_status_v1(paths)["readiness_blockers"]
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"


def test_run_reports_cleanup_failure_when_sqlite_raises_in_final_drain(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)

    class Bridge:
        def freeze_existing_publication_frontier(self, **_):
            raise sqlite3.OperationalError("injected final drain read error")

    manager.bridges = dict.fromkeys(campaign_module.CHAINS, Bridge())
    monkeypatch.setattr(manager, "_drain_pipeline", type(manager)._drain_pipeline.__get__(manager))
    monkeypatch.setattr(manager, "_close_pipeline", lambda **_: None)
    assert manager.run() == 1

    reports = paths.root / "reports"
    cleanup = campaign_module._read_json(reports / "final-cleanup.json")
    assert cleanup["reason"] == "FINAL_DRAIN_SQLITE_FAILED"
    assert cleanup["sqlite_diagnostic_errors"] == {"final_drain": "OperationalError"}
    assert cleanup["error"]["message"] == "injected final drain read error"
    failure = campaign_module._read_json(reports / "finalization-failure.json")
    assert (failure["phase"], failure["exception_type"]) == ("DRAIN_STARTED", "OperationalError")
    assert campaign_module._read_json(paths.lifecycle)["state"] == "FAILED"
    assert not (reports / "final-report.json").exists()


def test_final_cleanup_reports_missing_failed_store(tmp_path, monkeypatch):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    _seed_quick_failure(paths, path)
    path.unlink()
    manager = _prepare_isolated_finalization(paths, monkeypatch)
    with pytest.raises(RuntimeError, match="^FINAL_SQLITE_INTEGRITY_FAILED$"):
        manager._run_finalization([])
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup["reason"] == "FINAL_SQLITE_INTEGRITY_FAILED"
    assert cleanup["databases"][str(path)]["error"] == "MISSING_STORE_WITH_ACTIVE_FAILURE"
    assert not (paths.root / "reports/final-report.json").exists()


def test_finalization_blocks_active_history_even_when_cleanup_checks_pass(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    manager = _prepare_isolated_finalization(paths, monkeypatch)
    manager._checkpoint()
    (paths.checkpoint_dir / "00000000000000000002-corrupt.json").write_text("{", encoding="utf-8")
    paths.checkpoint_latest.write_text("{", encoding="utf-8")
    with pytest.raises(RuntimeError, match="^FINAL_SQLITE_INTEGRITY_FAILED$"):
        manager._run_finalization([])
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup["reason"] == "FINAL_SQLITE_INTEGRITY_FAILED"
    assert cleanup["sqlite_integrity_failures"][0]["last_error"] == "CHECKPOINT_INTEGRITY_HISTORY_UNREADABLE"
    assert all(row.get("status") == "ABSENT" or row["integrity_check"] == "ok" for row in cleanup["databases"].values())
    assert not (paths.root / "reports/final-report.json").exists()


def test_final_audit_allows_close_after_failed_store_is_restored(tmp_path, monkeypatch):
    paths, path = _faulty_campaign(tmp_path, "corrupt_page")
    failed = _seed_quick_failure(paths, path)
    path.unlink()
    missing = _new_manager(paths)._checkpoint(full_audit=True)
    assert missing["sqlite_integrity_failures"] == failed["sqlite_integrity_failures"]
    _faulty_campaign(tmp_path, "healthy")
    manager = _prepare_isolated_finalization(paths, monkeypatch)
    final = manager._run_finalization([])
    assert final["sqlite_integrity_failures"] == []
    assert final["sqlite_integrity_clearances"] == [{
        **failed["sqlite_integrity_failures"][0], "cleared_checkpoint_id": final["checkpoint_id"],
    }]
    cleanup = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert cleanup["reason"] is None
    assert cleanup["databases"][str(path)]["integrity_check"] == "ok"
    assert cleanup["databases"][str(paths.market_db)]["status"] == "ABSENT"
    assert not paths.market_db.exists()
    assert (paths.root / "reports/final-report.json").is_file()


@pytest.mark.parametrize("phase", ["diagnostics", "database"])
def test_final_cleanup_writes_report_before_raising_sqlite_exception(tmp_path, monkeypatch, phase):
    paths, path = _faulty_campaign(tmp_path, "healthy")
    manager = _prepare_isolated_finalization(paths, monkeypatch)

    def fail(*_, **__):
        raise sqlite3.OperationalError("injected cleanup error")

    if phase == "database":
        real_connect = sqlite3.connect

        def connect(database, *args, **kwargs):
            if str(database) in (str(path), f"{path.as_uri()}?mode=rw"):
                fail()
            return real_connect(database, *args, **kwargs)

        monkeypatch.setattr(sqlite3, "connect", connect)
    else:
        monkeypatch.setattr(campaign_module, "_table_count", fail)
    with pytest.raises(RuntimeError, match="^FINAL_SQLITE_INTEGRITY_FAILED$"):
        manager._final_sqlite_cleanup()
    report = campaign_module._read_json(paths.root / "reports/final-cleanup.json")
    assert report["reason"] == "FINAL_SQLITE_INTEGRITY_FAILED"
    if phase == "database":
        assert report["databases"][str(path)]["error"] == "OperationalError"
    else:
        assert report["sqlite_diagnostic_errors"] == {"pending_durable_work": "OperationalError"}


@pytest.mark.parametrize("failure", [OSError, sqlite3.OperationalError])
def test_checkpoint_publishes_early_store_read_error_and_blocks_readiness(tmp_path, monkeypatch, failure):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    if failure is sqlite3.OperationalError:
        paths.market_db.parent.mkdir(parents=True)
        with closing(sqlite3.connect(paths.market_db)):
            pass
    real_count = campaign_module._table_count
    real_readonly = campaign_module._readonly

    def count(path, *args, **kwargs):
        if path == paths.market_db:
            raise failure("injected early read failure")
        return real_count(path, *args, **kwargs)

    def readonly(path):
        if path == paths.market_db:
            raise failure("injected SQLite open error")
        return real_readonly(path)

    if failure is OSError:
        monkeypatch.setattr(campaign_module, "_table_count", count)
    else:
        monkeypatch.setattr(campaign_module, "_readonly", readonly)
    report = _new_manager(paths)._checkpoint()
    assert report["durable_counts"]["market_fused_snapshots"] == "UNKNOWN"
    assert report["sqlite_integrity_status"] == "FAILED"
    error, = report["sqlite_integrity_failures"]
    assert (error["path"], error["check"], error["last_error"]) == (paths.market_db.as_posix(), "read", failure.__name__)
    assert "SQLITE_INTEGRITY_FAILED" in report["readiness"]["blockers"]
    assert "SQLITE_INTEGRITY_FAILED" in campaign_module._read_json(paths.lifecycle)["reason_codes"]
    assert campaign_module._read_json(paths.checkpoint_latest) == report


def test_checkpoint_does_not_catch_keyboard_interrupt_during_store_read(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)

    def interrupted(*_, **__):
        raise KeyboardInterrupt

    monkeypatch.setattr(campaign_module, "_table_count", interrupted)
    with pytest.raises(KeyboardInterrupt):
        _new_manager(paths)._checkpoint()
    assert not paths.checkpoint_latest.exists()


def test_checkpoint_marks_missing_market_table_unknown_and_blocks_readiness(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.market_db.parent.mkdir(parents=True)
    with closing(sqlite3.connect(paths.market_db)) as db:
        db.executescript("CREATE TABLE fused_v1_snapshots(id); ALTER TABLE fused_v1_snapshots RENAME TO renamed;")
    report = _new_manager(paths)._checkpoint()
    assert report["durable_counts"]["market_fused_snapshots"] == "UNKNOWN"
    assert report["market_health"] == {"status": "UNKNOWN"}
    assert report["sqlite_integrity_status"] == "FAILED"
    assert {(row["path"], row["check"]) for row in report["sqlite_integrity_failures"]} == {
        (paths.market_db.as_posix(), "read"),
    }
    assert "SQLITE_INTEGRITY_FAILED" in report["readiness"]["blockers"]


def test_checkpoint_marks_missing_identity_table_unknown_and_blocks_readiness(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    runtime = paths.runtime_root("solana") / "state/runtime.sqlite3"
    runtime.parent.mkdir(parents=True)
    with closing(sqlite3.connect(runtime)) as db:
        db.executescript("CREATE TABLE shadow_decision_trigger_v1(trigger_id);"
                         "ALTER TABLE shadow_decision_trigger_v1 RENAME TO renamed;"
                         "CREATE TABLE shadow_decision_runtime_item_v1(evaluation_id, state);")
    report = _new_manager(paths)._checkpoint()
    assert report["identity_audit"]["failures"] == "UNKNOWN"
    assert report["sqlite_integrity_status"] == "FAILED"
    assert {(row["path"], row["check"]) for row in report["sqlite_integrity_failures"]} == {
        (runtime.as_posix(), "read"),
    }
    assert "SQLITE_INTEGRITY_FAILED" in report["readiness"]["blockers"]


def test_slow_integrity_check_records_elapsed_and_degrades(tmp_path, monkeypatch):
    paths, path = _faulty_campaign(tmp_path, "healthy")
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    _save_history(paths, sqlite_integrity_rotation_next=stores.index(path))
    real_readonly = campaign_module._readonly
    clock = [10.0]

    def open_store(path_):
        if path_ == path:
            clock[0] += 61
        return real_readonly(path_)

    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(campaign_module, "_readonly", open_store)
    report = _new_manager(paths)._checkpoint()
    assert report["sqlite_integrity_elapsed_seconds"] == {path.as_posix(): 61.0}
    assert report["sqlite_integrity_status"] == "COMPLETE"
    lifecycle = campaign_module._read_json(paths.lifecycle)
    assert lifecycle["state"] == "DEGRADED"
    assert "SQLITE_INTEGRITY_CHECK_SLOW" in lifecycle["reason_codes"]


def test_checkpoint_reports_remaining_rotation_work_through_first_full_sweep(tmp_path):
    paths = _campaign_with_contract(tmp_path)
    stores, _, _, _ = _checkpoint_integrity_plan(paths, True)
    key = "sqlite_integrity_full_sweep_checkpoints_remaining"
    for remaining in reversed(range(2 * len(stores))):
        assert _new_manager(paths)._checkpoint()[key] == remaining
    assert _new_manager(paths)._checkpoint()[key] == 0
    other = CampaignPathsV1.create("campaign-2", tmp_path)
    assert _new_manager(other)._checkpoint(full_audit=True)[key] == 0


# ----------------------------------------------------------------------------- signal health tail

def _append(root, index, score):
    from scripts.benchmark_prospective_evidence_capture_v1 import _entry
    with ShadowDecisionLedgerStoreV1(root / "ledger/shadow-decisions.sqlite3") as ledger:
        entry = _entry(index, TOKENS[index % 2])
        ledger.append(replace(entry.content, aggregate_score=score, decision_confidence=(index % 9 + 1) / 10),
                      created_at_utc=_at(index))


def _same(a, b):
    for name in ("decisions", "risk_decisions", "unique_tokens"):
        assert a[name] == b[name]
    for name in ("aggregate_score", "confidence", "probability"):
        for metric in ("count", "min", "max"):
            assert a[name][metric] == b[name][metric]
        for metric in ("mean", "variance"):
            assert b[name][metric] == (None if a[name][metric] is None else pytest.approx(a[name][metric], rel=1e-12, abs=1e-15))


def test_signal_tail_after_restart_equals_full_scan_and_survives_same_name_file_replacement(tmp_path):
    root = tmp_path / "a"
    for index in range(12):
        _append(root, index, index / 10 if index % 3 else None)
    first = _SignalHealthTail()
    _same(_signal_health([root]), first.refresh([root]))
    _append(root, 12, 0.77)
    restarted = _SignalHealthTail()  # a new manager rebuilds from the ledger
    _same(_signal_health([root]), restarted.refresh([root]))
    _same(_signal_health([root]), first.refresh([root]))
    # replace the ledger by a different file with the same name (new inode, other content, longer history)
    ledger = root / "ledger/shadow-decisions.sqlite3"
    other = tmp_path / "b"
    for index in range(40, 60):
        _append(other, index, 0.5 + index / 1000)
    for suffix in ("-wal", "-shm"):
        Path(str(ledger) + suffix).unlink(missing_ok=True)
    ledger.unlink()
    (other / "ledger/shadow-decisions.sqlite3").replace(ledger)
    _same(_signal_health([root]), first.refresh([root]))


def test_signal_tail_detects_a_rewritten_history_at_the_anchor(tmp_path):
    root = tmp_path / "a"
    for index in range(8):
        _append(root, index, index / 10)
    tail = _SignalHealthTail()
    before = tail.refresh([root])
    ledger = root / "ledger/shadow-decisions.sqlite3"
    with closing(sqlite3.connect(ledger)) as db:
        for name in [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='trigger'")]:
            db.execute(f"DROP TRIGGER {name}")
        sequence = tail.anchors[ledger][0]
        # the history behind the anchor really changes (so a stale tail would be visibly wrong), and the anchor hash differs
        db.execute("UPDATE shadow_decision_ledger_v1 SET content_json=json_set(content_json,'$.meta.aggregate_score',0.999)")
        db.execute("UPDATE shadow_decision_ledger_v1 SET entry_hash='forged' WHERE sequence=?", (sequence,))
        db.commit()
    assert _signal_health([root])["aggregate_score"]["max"] == 0.999 != before["aggregate_score"]["max"]
    _same(_signal_health([root]), tail.refresh([root]))


# ----------------------------------------------------------------------------- indexes

def _explain(db, sql, params=()):
    return " | ".join(row[-1] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params))


def test_hot_queries_use_the_new_indexes(tmp_path):
    from m3m3.storage.shadow_decision_runtime_state_v1 import LEDGER_PENDING_ITEMS_SQL, LEDGER_PENDING_INDEX_SQL
    decision, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:1], decisions=1)
    config = replace(_config(decision, fused, immutable=False, horizons=(300,)), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        db = capture.state._connection
        assert "pce_task_oldest_due" in _explain(db, """SELECT target_at_utc FROM prospective_capture_task_v1
            WHERE state NOT IN ('DATASET_RECORDED','FAILED') ORDER BY target_at_utc LIMIT 1""")
        for column, index in (("decision_evaluated_at_utc", "pce_task_reference_window"), ("target_at_utc", "pce_task_target_window")):
            detail = _explain(db, f"""SELECT task_id FROM prospective_capture_task_v1 WHERE token_address=? AND state IN
                ('DISCOVERED','MISSING_INPUT') AND chain IN (?,?) AND julianday({column}) BETWEEN ? AND ?
                AND julianday({column},?)>=?""", ("t", "solana", "sol", 1.0, 2.0, "+120 seconds", 1.5))
            assert index in detail, detail
        assert "pce_task_deadline_julian" in _explain(db, """SELECT horizon_seconds,COUNT(*) FROM prospective_capture_task_v1
            WHERE julianday(target_at_utc)<=julianday(?) AND julianday(target_at_utc)>julianday(?) GROUP BY horizon_seconds""",
                                                  ("2026-10-15T12:00:00Z", "2026-10-15T11:00:00Z"))
        evidence = capture.evidence._connection
        detail = _explain(evidence, """SELECT snapshot_id FROM fused_v1_snapshots WHERE chain IN (?,?) AND address=?
            AND julianday(fused_at_utc)>=julianday(?) AND julianday(fused_at_utc)<=julianday(?)
            ORDER BY julianday(fused_at_utc),snapshot_id LIMIT 1""", ("sol", "SOL", "t", "2026-10-15T12:00:00Z", "2026-10-15T12:02:00Z"))
        # a range SEARCH on the julianday expression, not merely a (chain,address) prefix scan
        assert "idx_fused_v1_snapshots_outcome_window (chain=? AND address=? AND <expr>>? AND <expr><?)" in detail, detail
    path = tmp_path / "feature.sqlite3"
    with FeatureEvidenceStoreV1(path):
        pass
    with closing(sqlite3.connect(path)) as db:
        assert ("SEARCH f USING COVERING INDEX fes_acquisition_component_availability "
                "(acquisition_id=? AND component_name=?)") in _explain(db, UNRESOLVED_PENDING_SQL)
    runtime = tmp_path / "runtime.sqlite3"
    with closing(sqlite3.connect(runtime)) as db:
        from m3m3.storage.shadow_decision_runtime_state_v1 import SCHEMA_SQL as RUNTIME_SCHEMA
        db.executescript(RUNTIME_SCHEMA)
        assert "sdrt_item_ledger_pending" in _explain(db, LEDGER_PENDING_ITEMS_SQL)


# ----------------------------------------------------------------------------- cooperative yielding at every layer

def test_worker_does_not_count_a_yielded_cycle_as_completed():
    from tests.unit.test_capture_worker_v1 import FakeCapture, _worker

    class Yielding(FakeCapture):
        def cycle(self, *, boundary_utc, force_dataset=False, should_abort=None, should_yield=None):
            payload = super().cycle(boundary_utc=boundary_utc, force_dataset=force_dataset, should_abort=should_abort)
            return {**payload, "deadline_reached": True} if len(self.cycles) == 1 else payload

    worker = _worker(Yielding())
    worker.start(timeout_seconds=5)
    worker.hold(timeout_seconds=5)
    try:
        assert worker.sync(_at(500), timeout_seconds=5, deadline_monotonic=time.monotonic() + 60)["deadline_reached"]
        assert worker.cycles_completed == 0 and worker._last_payload is None
        worker.sync(_at(500), timeout_seconds=5, deadline_monotonic=time.monotonic() + 60)
        assert worker.cycles_completed == 1
    finally:
        worker.stop(clean=True, timeout_seconds=5)


def test_runtime_process_cycle_yields_before_touching_any_item_and_loses_nothing(tmp_path):
    from tests.unit import test_shadow_decision_runtime_v1 as rt

    policy = rt.ShadowDecisionRuntimePolicyV1(max_pending_global=8, max_pending_per_token=4, max_evaluations_per_cycle=8)
    def run(n):
        calls = [0]

        def probe():
            calls[0] += 1
            return calls[0] == n
        with rt.SignalSourceHistoryStoreV1(tmp_path / f"history{n}.sqlite3") as history:
            rt._populate(history, rt.TOKEN_A)
            with rt._runtime(tmp_path / f"runtime{n}", history, runtime_policy=policy) as runtime:
                for index in range(3):
                    runtime.admit(rt._trigger(rt.TOKEN_A, order=index, identity=f"yield-{index}"))
                first = runtime.process_cycle(now_utc=rt.T3, should_yield=probe)
                committed_when_yielded = runtime.ledger.entries_total
                for _ in range(8):
                    if runtime.process_cycle(now_utc=rt.T3)["pending"] == 0:
                        break
                return first, calls[0], committed_when_yielded, runtime.ledger.entries_total

    _, total, _, _ = run(10 ** 9)
    assert total >= 6, total  # measured: 3 items give 6 checks (one per item plus three of the cycle)
    for n in range(1, total + 1):
        first, used, committed, final = run(n)
        assert first.get("deadline_reached") is True and used == n, n
        assert committed <= 3 and final == 3, n  # a yield never loses nor duplicates a committed decision
        assert n > 1 or committed == 0


def _stable(rows):
    return sorted(json.dumps({k: v for k, v in json.loads(row).items() if k not in ("durable_order", "trigger_id")},
                             sort_keys=True) for row in rows)


def test_bridge_yields_at_every_check_including_each_candidate_and_resumes_cleanly(tmp_path):
    from tests.unit import test_durable_decision_intake_bridge_v1 as bt

    def run(n):
        paths = bt._create_sources(tmp_path / f"s{n}", event_count=3)
        calls = [0]

        def probe():
            calls[0] += 1
            return calls[0] == n
        with bt._bridge(tmp_path / f"b{n}", paths, risk_seed=bt._risk_seed()) as bridge:
            first = bridge.process_cycle(evaluated_at_utc=bt.T3, should_yield=probe)
            second = None if first.get("deadline_reached") else first
            if second is None:
                second = bridge.process_cycle(evaluated_at_utc=bt.T3)
            rows = bridge.paths.trigger_jsonl.read_text().splitlines()
        return first, calls[0], second, rows

    reference, total, _, reference_rows = run(10 ** 9)
    assert not reference.get("deadline_reached")
    assert total >= 26, total  # measured: 22 checks for one event, 26 for three; each candidate adds one check
    for n in range(1, total + 1):
        first, used, second, rows = run(n)
        assert first.get("deadline_reached") is True and used == n, n
        assert not second.get("deadline_reached")
        # measured: one trigger kind carries a per-run random order/id even without yielding, so those two keys are dropped
        assert _stable(rows) == _stable(reference_rows), n  # no loss, no duplicate trigger after resuming


def test_checkpoint_drain_defers_when_the_capture_worker_reports_its_deadline(tmp_path, monkeypatch):
    from tests.unit.test_prospective_calibration_campaign_v1 import FakeCaptureWorkerV1

    audit_calls = []

    class Idle:
        def process_cycle(self, **_):
            return {}

        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

    class Capture:
        def __init__(self):
            self.calls = 0

        def cycle(self, **_):
            self.calls += 1
            return {"deadline_reached": True} if self.calls == 1 else {}

    chains = ("solana", "robinhood")
    instance = object.__new__(campaign_module.ProspectiveCalibrationCampaignV1)
    instance.paths = campaign_module.CampaignPathsV1.create("campaign-1", tmp_path)
    instance.bridges = {chain: Idle() for chain in chains}
    instance.runtimes = {chain: Idle() for chain in chains}
    captures = {chain: Capture() for chain in chains}
    instance.capture_workers = {chain: FakeCaptureWorkerV1(captures[chain]) for chain in chains}
    monkeypatch.setattr(campaign_module, "_identity_audit",
                        lambda *_a, **_k: audit_calls.append(True) or {"failures": 0})
    deferred = instance._drain_checkpoint(timeout_seconds=10)
    assert deferred["status"] == "DEFERRED" and deferred["stage"] == "drain.capture.solana"
    assert audit_calls == []
    stages = []
    for _ in range(3):  # each chain's capture reports its deadline once, then completes
        result = instance._drain_checkpoint(timeout_seconds=10)
        if result.get("status") != "DEFERRED":
            break
        stages.append(result["stage"])
    assert stages == ["drain.capture.robinhood"] and result["identity"]["failures"] == 0


def test_manager_resumes_deferred_capture_before_fresh_boundary(tmp_path, monkeypatch):
    from m3m3.campaign.capture_worker_v1 import CaptureWorkerV1
    from tests.unit.test_capture_worker_v1 import _wait_for

    class Idle:
        def process_cycle(self, **_):
            return {}

        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

    def run_lane(root, inject_yield):
        root.mkdir()
        decision, ledger_path, fused, _ = _sources(root, decisions=0)
        config = replace(_config(decision, fused, immutable=False, max_decisions=4, max_observations=3),
                         dataset_builds_enabled=False)
        paths = CampaignPathsV1.create("campaign-1", root)
        manager = _new_manager(paths, CampaignPolicyV1(cycle_interval_seconds=0.1))
        boundary = _at(421)
        monkeypatch.setattr(campaign_module, "utc_now", lambda: boundary)
        tick = [time.monotonic()]
        offered_boundaries = iter([_at(0), _at(422), _at(422)])
        requests = []

        def clock():
            requested = next(offered_boundaries)
            requests.append(requested)
            return requested

        class Capture(ProspectiveEvidenceCaptureV1):
            def cycle(self, **kwargs):
                deadline = kwargs.get("should_yield")
                if inject_yield and deadline is not None:
                    kwargs["should_yield"] = lambda: self.outcomes.observation_head == 2 or deadline()
                return super().cycle(**kwargs)

        worker = CaptureWorkerV1(
            "solana", lambda: Capture(root=root / "capture", config=config, allow_test_root=True),
            interval_seconds=1, clock=clock, monotonic=lambda: tick[0],
        )
        second_boundaries = []

        class SecondCapture:
            def start(self):
                pass

            def cycle(self, *, boundary_utc, **_):
                second_boundaries.append(boundary_utc)
                return {}

            def close(self, **_):
                pass

        second_clock = iter([_at(0), _at(422), _at(422)])
        second = CaptureWorkerV1(
            "robinhood", SecondCapture, interval_seconds=1,
            clock=lambda: next(second_clock), monotonic=lambda: tick[0],
        )
        manager.capture_workers = {"solana": worker, "robinhood": second}
        manager.bridges = {chain: Idle() for chain in campaign_module.CHAINS}
        manager.runtimes = {chain: Idle() for chain in campaign_module.CHAINS}
        stages = []
        actual_drain = manager._drain_checkpoint

        def drain(**kwargs):
            result = actual_drain(**kwargs)
            stages.append(result.get("stage"))
            return result

        def open_pipeline():
            for capture_worker in (worker, second):
                capture_worker.start(timeout_seconds=5)
                assert _wait_for(lambda: capture_worker.cycles_completed == 1)

        iterations = 0

        def pipeline_cycle():
            nonlocal iterations
            iterations += 1
            if iterations == 1:
                with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
                    for i in range(4):
                        ledger.append(_content(i + 1, token=TOKENS[i % 3]), created_at_utc=_at(i))
                campaign_module._atomic_json(paths.checkpoint_request, {"full_audit": False})
                return
            # Resume is issued by the real manager between loop iterations.
            target = 2 if inject_yield else 3
            assert _wait_for(lambda: worker.cycles_completed == second.cycles_completed == target)
            if inject_yield:
                tick[0] += 1
                assert _wait_for(lambda: worker.cycles_completed == second.cycles_completed == 3)
            campaign_module._atomic_json(paths.stop_request, {})

        def finish(_):
            for capture_worker in (worker, second):
                capture_worker.stop(clean=True, timeout_seconds=5)
            return {"recorded_at_utc": boundary, "checkpoint_id": "test"}

        for name in ("_start_market", "_wait_market_store", "_stop_market", "_write_heartbeat",
                     "_refresh_full_evidence_report", "_close_pipeline"):
            monkeypatch.setattr(manager, name, lambda **_: None)
        monkeypatch.setattr(manager, "_open_pipeline", open_pipeline)
        monkeypatch.setattr(manager, "_pipeline_cycle", pipeline_cycle)
        monkeypatch.setattr(manager, "_drain_checkpoint", drain)
        monkeypatch.setattr(manager, "_rolling_replay", lambda: tick.__setitem__(0, tick[0] + 1))
        monkeypatch.setattr(manager, "_run_finalization", finish)
        try:
            assert manager.run() == 0
        finally:
            for capture_worker in (worker, second):
                if capture_worker.is_thread_alive():
                    capture_worker.stop(clean=False, timeout_seconds=5)
        with ProspectiveEvidenceCaptureV1(root=root / "capture", config=config, allow_test_root=True) as capture:
            payloads = capture.state.telemetry(limit=10)
            outcomes = _dump(capture)["outcomes.outcome_observation_v1"]
        assert requests[1] == _at(422)
        assert stages == (["drain.capture.solana"] if inject_yield else [None])
        assert second_boundaries == [_at(0), _at(421), _at(422)]
        quotas = [
            (item["recorded_at_utc"], item["decisions_discovered_this_cycle"], item["outcomes_recorded_this_cycle"])
            for item in payloads if item["recorded_at_utc"] != _at(0)
        ]
        return outcomes, sorted(quotas)

    plain = run_lane(tmp_path / "plain", False)
    yielded = run_lane(tmp_path / "yield", True)
    assert yielded == plain
    assert plain[1] == [(_at(421), 4, 3), (_at(422), 0, 1)]


# ----------------------------------------------------------------------------- reconciliation paging

def test_reconcile_examines_every_orphaned_observation_across_pages(tmp_path, monkeypatch):
    """Outcomes committed but never copied into the capture state (crash window) are all reconciled, page by page."""
    from tests.unit.test_prospective_evidence_capture_v1 import _complete_series

    tokens = TOKENS[:3]
    decision, _, fused, _ = _sources(tmp_path, tokens=tokens, decisions=3)
    for token in tokens:
        _complete_series(fused, token)
    config = replace(_config(decision, fused, immutable=False, horizons=(300,)), dataset_builds_enabled=False)
    with ProspectiveEvidenceCaptureV1(root=tmp_path / "capture", config=config, allow_test_root=True) as capture:
        capture.cycle(boundary_utc=_at(10))
        real = capture.state.set_state

        def lossy(task_id, state, **kwargs):
            if kwargs.get("observation_id") is not None and kwargs.get("reason_code") != "COMMITTED_OUTCOME_RECONCILED":
                return 0  # the outcome store committed, the capture state transition is lost
            return real(task_id, state, **kwargs)

        monkeypatch.setattr(capture.state, "set_state", lossy)
        capture.cycle(boundary_utc=_at(400))
        monkeypatch.setattr(capture.state, "set_state", real)
        assert len(capture.outcomes.observations()) == 3
        assert all(task.observation_id is None for task in capture.state.tasks())
        original = capture.outcomes.observation_headers_after
        monkeypatch.setattr(capture.outcomes, "observation_headers_after",
                            lambda cursor, head, limit=1024: original(cursor, head, limit=1))
        capture.cycle(boundary_utc=_at(401))
        rows = capture.state._connection.execute(
            "SELECT reason_code FROM prospective_capture_transition_v1 WHERE reason_code='COMMITTED_OUTCOME_RECONCILED'").fetchall()
        assert len(rows) == 3
        assert len(capture.outcomes.observations()) == 3  # reconciliation never duplicates an observation
        # the cursor is exactly the head it has examined: one past it would skip the next orphaned observations
        assert capture.state.observation_cursor == capture.outcomes.observation_head == 3
        assert all(task.observation_id is not None for task in capture.state.tasks())
