from __future__ import annotations

from dataclasses import replace

from m3m3.campaign.shadow_decision_runtime_v1 import (
    replay_shadow_decision_runtime_v1, snapshot_shadow_decision_segment_for_replay_v1,
)
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1

from test_shadow_decision_runtime_v1 import (
    T1, T2, T3, TOKEN_A, TOKEN_B, _close_runtime_frontier, _populate, _strict_runtime, _trigger,
)


def _source(tmp_path, history):
    triggers = (
        _trigger(TOKEN_A, order=1, at=T1, identity="a-t1"),
        _trigger(TOKEN_B, order=1, at=T1, identity="b-t1"),
        _trigger(TOKEN_A, order=2, at=T2, identity="a-t2"),
        _trigger(TOKEN_B, order=2, at=T2, identity="b-t2"),
        _trigger(TOKEN_A, order=3, at=T2, identity="a-t3"),
    )
    runtime = _strict_runtime(tmp_path / "source", history)
    for trigger in triggers:
        runtime.admit(trigger)
    _close_runtime_frontier(runtime, triggers)
    for _ in range(5):
        if runtime.process_cycle(now_utc=T3)["pending"] == 0:
            break
    assert runtime.ledger.entries_total == len(triggers)
    return runtime


def test_segmented_replay_matches_the_full_replay(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        with _source(tmp_path, history) as source:
            full = replay_shadow_decision_runtime_v1(source, replay_root=tmp_path / "full", allow_test_root=True)
            assert full["status"] == "MATCH"
            verified, results = 0, []
            for limit in (2, 2, 10):
                snapshot, last = snapshot_shadow_decision_segment_for_replay_v1(source, after_sequence=verified, limit=limit)
                result = replay_shadow_decision_runtime_v1(
                    replay_root=tmp_path / "rolling", snapshot=snapshot, allow_test_root=True, incremental=True,
                )
                assert result["status"] == "MATCH", result
                assert result["start_sequence"] == verified and result["head_sequence"] == last
                verified = last
                results.append(result)
            assert [row["actual_count"] for row in results] == [2, 2, 1]
            head = source.ledger.entries()[-1]
            assert results[-1]["head_entry_hash"] == head.entry_hash == full["head_entry_hash"]
            empty, unchanged = snapshot_shadow_decision_segment_for_replay_v1(source, after_sequence=verified)
            assert unchanged == verified and empty.triggers == ()


def test_segment_with_tampered_expectation_diverges(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        with _source(tmp_path, history) as source:
            snapshot, _ = snapshot_shadow_decision_segment_for_replay_v1(source, after_sequence=0, limit=3)
            rows = list(snapshot.expected_rows)
            rows[1] = (*rows[1][:4], "0" * 64, *rows[1][5:])
            result = replay_shadow_decision_runtime_v1(
                replay_root=tmp_path / "rolling", snapshot=replace(snapshot, expected_rows=tuple(rows)),
                allow_test_root=True, incremental=True,
            )
            assert result["status"] == "DIVERGED" and not result["decision_digest_match"]
