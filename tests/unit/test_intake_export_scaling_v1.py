"""Intake exports: same bytes as before, no per-cycle O(rows) work in long runs.

``triggers.jsonl`` and ``risk-contexts.json`` used to be rewritten from the
full SQLite state on every bridge cycle (measured ~0.12 ms per row per cycle,
so 50k rows cost ~6 s per cycle and 134 MB of risk JSON).  The files are
compatibility exports; every in-process reader uses SQLite.  These tests pin
(1) byte-identical output for the same state, (2) identical report/telemetry
aggregates, (3) the publication schedule, and (4) that a throttled bridge
does no per-row export work per cycle as the state grows.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import time
from pathlib import Path

import pytest

import m3m3.campaign.durable_decision_intake_bridge_v1 as bridge_module
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    RISK_CONTEXT_EXPORT_SCHEMA_V1,
    _risk_context_document_chunks,
    _risk_export_item,
)
from m3m3.decision.intake_bridge_contract_v1 import ShadowRiskSeedV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionTriggerV1

from test_durable_decision_intake_bridge_v1 import (
    T3, _bridge, _create_sources, _risk_seed,
)


def _legacy_files(state) -> tuple[bytes, bytes]:
    """The pre-change publication, reimplemented from the stored state."""
    triggers = state.ordered_triggers()
    trigger_bytes = "".join(
        json.dumps(row.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
        for row in triggers
    ).encode("utf-8")
    complete, incomplete = [], []
    for row in state.risk_records(complete_only=False):
        if row["complete"]:
            complete.append({
                "context_id": row["context_id"], "trigger_id": row["trigger_id"],
                "chain": row["chain"], "network": row["network"],
                "token_address": row["token_address"],
                "available_at_utc": row["available_at_utc"], **row["payload"],
            })
        else:
            item = {key: row[key] for key in (
                "context_id", "trigger_id", "chain", "network", "token_address",
                "available_at_utc", "missing_fields")}
            payload = row.get("payload") or {}
            item.update({
                "source_version": RISK_CONTEXT_EXPORT_SCHEMA_V1,
                "known_fields": payload.get("known_fields", {}),
                "provenance": payload.get("provenance", {}),
            })
            incomplete.append(item)
    # The previous writer was Path.write_text: platform line endings.
    risk_path = Path(tempfile.mkdtemp(prefix="legacy-risk-")) / "risk.json"
    risk_path.write_text(json.dumps({
        "schema_version": RISK_CONTEXT_EXPORT_SCHEMA_V1,
        "shadow_only": True, "execution_enabled": False,
        "records": complete, "incomplete_records": incomplete,
    }, sort_keys=True, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    risk_bytes = risk_path.read_bytes()
    shutil.rmtree(risk_path.parent, ignore_errors=True)
    return trigger_bytes, risk_bytes


def _legacy_aggregates(state) -> dict:
    triggers = state.ordered_triggers()
    risks = state.risk_records(complete_only=False)
    frequency: dict[str, int] = {}
    for row in risks:
        for field in row["missing_fields"]:
            frequency[field] = frequency.get(field, 0) + 1
    return {
        "tokens": sorted({t.token_address for t in triggers}),
        "source_types": sorted({t.trigger_kind.value for t in triggers}),
        "first": None if not triggers else triggers[0].evaluated_at_utc,
        "last": None if not triggers else triggers[-1].evaluated_at_utc,
        "expected_defer_reasons": sorted({f for r in risks for f in r["missing_fields"]}),
        "frequency": dict(sorted(frequency.items())),
    }


def _add_rows(bridge, start: int, stop: int, *, complete: bool) -> None:
    """Insert valid synthetic triggers + risk contexts like record_source does."""
    state = bridge.state
    template = state.risk_records(complete_only=complete)[0]
    payload = json.dumps(template["payload"], sort_keys=True, separators=(",", ":"))
    missing = json.dumps(template["missing_fields"])
    triggers, risks = [], []
    for i in range(start, stop):
        trigger = ShadowDecisionTriggerV1.create(
            chain="solana", network="mainnet", token_address=f"Tok{i % 97:040d}",
            trigger_kind="MARKET_SNAPSHOT" if i % 3 else "SOURCE_UPDATE",
            trigger_identity=f"synthetic:{i}",
            evaluated_at_utc=f"2026-10-16T{(i // 3600) % 24:02d}:{(i // 60) % 60:02d}:{i % 60:02d}Z",
            durable_order=1000 + i, source_digest=hashlib.sha256(f"s{i}".encode()).hexdigest(),
        )
        triggers.append((trigger.trigger_id, trigger.evaluated_at_utc, 1000 + i,
                         state._trigger_json(trigger)))
        risks.append((hashlib.sha256(f"c{i}".encode()).hexdigest(), trigger.trigger_id,
                      "solana", "mainnet", trigger.token_address, trigger.evaluated_at_utc,
                      1 if complete else 0, missing, payload))
    state._connection.executemany(
        "INSERT INTO decision_intake_trigger_v1 VALUES(?,?,?,?)", triggers)
    state._connection.executemany(
        "INSERT INTO decision_intake_risk_context_v1 VALUES(?,?,?,?,?,?,?,?,?)", risks)
    state._connection.commit()


@pytest.mark.parametrize("seed_kind", ["complete", "incomplete"])
def test_exports_are_byte_identical_to_the_previous_publication(tmp_path, seed_kind):
    paths = _create_sources(tmp_path / "sources")
    seed = _risk_seed() if seed_kind == "complete" else ShadowRiskSeedV1()
    with _bridge(tmp_path / "bridge", paths, risk_seed=seed) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        _add_rows(bridge, 0, 40, complete=(seed_kind == "complete"))
        bridge.publish_exports(evaluated_at_utc=T3)
        expected_triggers, expected_risk = _legacy_files(bridge.state)
        assert bridge.paths.trigger_jsonl.read_bytes() == expected_triggers
        assert bridge.paths.risk_context_json.read_bytes() == expected_risk


def test_risk_file_keeps_the_platform_line_ending_of_the_previous_writer(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        risk = bridge.paths.risk_context_json.read_bytes()
        triggers = bridge.paths.trigger_jsonl.read_bytes()
    assert risk.count(b"\n") == risk.count(os.linesep.encode())
    # triggers.jsonl always used "\n" (_atomic_jsonl newline="\n")
    assert b"\r" not in triggers


def test_risk_document_chunks_match_json_dumps_for_edge_cases():
    def doc(complete, incomplete):
        return (json.dumps({
            "schema_version": RISK_CONTEXT_EXPORT_SCHEMA_V1, "shadow_only": True,
            "execution_enabled": False, "records": complete,
            "incomplete_records": incomplete,
        }, sort_keys=True, indent=2, allow_nan=False) + "\n")

    nested = {"b": [1, 2.5, {"z": None, "a": "café \"quoted\" \\ \n"}], "a": {}, "c": []}
    for complete, incomplete in (
        ([], []), ([nested], []), ([], [nested]), ([nested, {"k": 1}], [{"x": [[]]}, nested]),
    ):
        assert "".join(_risk_context_document_chunks(complete, incomplete)) == doc(complete, incomplete)


def test_sql_aggregates_equal_the_previous_python_computation(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=ShadowRiskSeedV1()) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        _add_rows(bridge, 0, 25, complete=False)
        legacy = _legacy_aggregates(bridge.state)
        summary = bridge.state.report_aggregates()
        assert summary["tokens"] == legacy["tokens"]
        assert summary["source_types"] == legacy["source_types"]
        assert (summary["first"], summary["last"]) == (legacy["first"], legacy["last"])
        assert summary["expected_defer_reasons"] == legacy["expected_defer_reasons"]
        assert bridge.state.missing_field_frequency() == legacy["frequency"]
        assert legacy["frequency"], "fixture must exercise missing fields"
        report = bridge.write_report(evaluated_at_utc=T3)
        assert report["date_range"] == {"first": legacy["first"], "last": legacy["last"]}
        assert report["trigger_count"] == len(bridge.state.ordered_triggers())


def test_recent_telemetry_backlogs_match_the_previous_slice(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        for cycle in range(1, 8):
            bridge.state.append_telemetry(cycle, T3, {"backlog": cycle * 2})
        full = [int(row.get("backlog", 0)) for row in bridge.state.telemetry()]
        for count in (1, 2, 5, 7, 20):
            assert bridge.state.recent_telemetry_backlogs(count) == full[-count:]
        assert bridge.state.recent_telemetry_backlogs(0) == []


def _published_count(bridge, monkeypatch) -> list[int]:
    calls: list[int] = []
    real = bridge._export

    def counting(**kwargs):
        calls.append(kwargs["cycle"])
        return real(**kwargs)

    monkeypatch.setattr(bridge, "_export", counting)
    return calls


def test_default_interval_publishes_every_cycle(tmp_path, monkeypatch):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        calls = _published_count(bridge, monkeypatch)
        for _ in range(3):
            bridge.process_cycle(evaluated_at_utc=T3)
        assert len(calls) == 3


def test_interval_none_publishes_first_cycle_then_only_on_request(tmp_path, monkeypatch):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as bridge:
        calls = _published_count(bridge, monkeypatch)
        first = bridge.process_cycle(evaluated_at_utc=T3)
        assert len(calls) == 1 and bridge.paths.risk_context_json.is_file()
        assert first["triggers"] == 7
        before = bridge.paths.risk_context_json.read_bytes()
        _add_rows(bridge, 0, 5, complete=True)
        second = bridge.process_cycle(evaluated_at_utc=T3)
        assert len(calls) == 1, "throttled cycle must not republish"
        assert second["triggers"] == 12 and second["risk_complete"] == 12
        assert second["trigger_publication_retries"] == 0
        assert bridge.paths.risk_context_json.read_bytes() == before
        assert bridge.exports_stale() is True
        result = bridge.publish_exports(evaluated_at_utc=T3)
        assert result["published"] is True and result["triggers"] == 12
        assert bridge.exports_stale() is False
        assert bridge.publish_exports(evaluated_at_utc=T3) == {"published": False}
        expected_triggers, expected_risk = _legacy_files(bridge.state)
        assert bridge.paths.trigger_jsonl.read_bytes() == expected_triggers
        assert bridge.paths.risk_context_json.read_bytes() == expected_risk


def test_positive_interval_publishes_when_enough_cycle_time_has_passed(tmp_path, monkeypatch):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=300) as bridge:
        calls = _published_count(bridge, monkeypatch)
        bridge.process_cycle(evaluated_at_utc="2026-10-16T00:00:00Z")
        bridge.process_cycle(evaluated_at_utc="2026-10-16T00:04:59Z")
        assert len(calls) == 1
        bridge.process_cycle(evaluated_at_utc="2026-10-16T00:05:00Z")
        assert len(calls) == 2
        bridge.process_cycle(evaluated_at_utc="2026-10-16T00:07:00Z")
        assert len(calls) == 2


@pytest.mark.parametrize("bad", [-1, float("inf"), float("nan"), True, "5"])
def test_invalid_export_interval_is_rejected(tmp_path, bad):
    paths = _create_sources(tmp_path / "sources")
    with pytest.raises(ValueError, match="export interval"):
        _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(), export_interval_seconds=bad)


def test_throttled_cycle_does_no_per_row_export_work_as_state_grows(tmp_path, monkeypatch):
    """Deterministic scale check: rows decoded/streamed per throttled cycle."""
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        touched = {"risk": 0, "trigger": 0}
        real_risk, real_trigger = bridge.state.iter_risk_records, bridge.state.iter_trigger_json

        def counted_risk(**kwargs):
            for row in real_risk(**kwargs):
                touched["risk"] += 1
                yield row

        def counted_trigger():
            for row in real_trigger():
                touched["trigger"] += 1
                yield row

        monkeypatch.setattr(bridge.state, "iter_risk_records", counted_risk)
        monkeypatch.setattr(bridge.state, "iter_trigger_json", counted_trigger)
        per_size = {}
        for size in (200, 2000, 8000):
            _add_rows(bridge, 0 if size == 200 else per_size["last"], size, complete=True)
            per_size["last"] = size
            touched["risk"] = touched["trigger"] = 0
            for _ in range(3):
                bridge.process_cycle(evaluated_at_utc=T3)
            per_size[size] = dict(touched)
        assert all(value == {"risk": 0, "trigger": 0}
                   for key, value in per_size.items() if key != "last"), per_size


def test_throttled_publication_step_time_does_not_grow_with_rows(tmp_path):
    """Soft timing guard (generous ratio): 40x the rows, well under 6x the time.

    Times the publication step of a cycle (decision + counts), not the whole
    cycle: the publication-frontier digest is a separate O(rows) cost that
    this change deliberately leaves alone.
    """
    paths = _create_sources(tmp_path / "sources")

    def median_cycle(bridge) -> float:
        samples = []
        for _ in range(7):
            started = time.perf_counter()
            bridge._maybe_export(cycle=bridge.state.current_cycle(), recorded_at_utc=T3)
            samples.append(time.perf_counter() - started)
        return sorted(samples)[len(samples) // 2]

    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        _add_rows(bridge, 0, 250, complete=True)
        small = median_cycle(bridge)
        _add_rows(bridge, 250, 10_000, complete=True)
        large = median_cycle(bridge)
    assert large < max(small * 6, 0.1), (small, large)


def test_publish_exports_refreshes_the_report_even_when_rows_are_unchanged(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        bridge.paths.report.unlink()
        assert bridge.publish_exports(evaluated_at_utc=T3) == {"published": False}
        assert json.loads(bridge.paths.report.read_text(encoding="utf-8"))["trigger_count"] == 7


def test_close_failure_to_publish_is_not_swallowed(tmp_path, monkeypatch):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as bridge:
        bridge.process_cycle(evaluated_at_utc=T3)
        _add_rows(bridge, 0, 3, complete=True)

        def boom(*args, **kwargs):
            raise PermissionError(13, "Access denied")

        monkeypatch.setattr(bridge_module, "_atomic_stream", boom)
        with pytest.raises(PermissionError):
            bridge.publish_exports(evaluated_at_utc=T3)
        assert bridge.exports_stale() is True


def test_restart_with_existing_exports_skips_first_cycle_export(tmp_path, monkeypatch):
    """E2 item 1: a restart does not pay the linear first-cycle export."""
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as first:
        first.process_cycle(evaluated_at_utc=T3)
        assert first.publish_exports(evaluated_at_utc=T3) == {"published": False}
        triggers_before = first.paths.trigger_jsonl.read_bytes()
        risk_before = first.paths.risk_context_json.read_bytes()
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as restarted:
        calls = _published_count(restarted, monkeypatch)
        restarted.process_cycle(evaluated_at_utc=T3)
        restarted.process_cycle(evaluated_at_utc=T3)
        assert calls == [], "restart with both exports present must not export"
        assert restarted.paths.trigger_jsonl.read_bytes() == triggers_before
        assert restarted.paths.risk_context_json.read_bytes() == risk_before
        # Clean close still refreshes the exports to the final SQLite state.
        _add_rows(restarted, 0, 4, complete=True)
        assert restarted.exports_stale() is True
        result = restarted.publish_exports(evaluated_at_utc=T3)
        assert result["published"] is True and result["triggers"] == 11
        expected_triggers, expected_risk = _legacy_files(restarted.state)
        assert restarted.paths.trigger_jsonl.read_bytes() == expected_triggers
        assert restarted.paths.risk_context_json.read_bytes() == expected_risk


@pytest.mark.parametrize("missing", ["trigger_jsonl", "risk_context_json"])
def test_restart_with_a_missing_export_file_still_exports(tmp_path, monkeypatch, missing):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as first:
        first.process_cycle(evaluated_at_utc=T3)
        getattr(first.paths, missing).unlink()
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed(),
                 export_interval_seconds=None) as restarted:
        calls = _published_count(restarted, monkeypatch)
        restarted.process_cycle(evaluated_at_utc=T3)
        assert len(calls) == 1 and getattr(restarted.paths, missing).is_file()


def test_default_interval_restart_still_exports_every_cycle(tmp_path, monkeypatch):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as first:
        first.process_cycle(evaluated_at_utc=T3)
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as restarted:
        calls = _published_count(restarted, monkeypatch)
        restarted.process_cycle(evaluated_at_utc=T3)
        assert len(calls) == 1
