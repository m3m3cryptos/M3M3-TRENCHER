"""Build monolithic SQL load copies from the failed-24h rehearsal input."""

from __future__ import annotations

import argparse
from contextlib import closing
import json
import shutil
import time
from types import SimpleNamespace

from close_load_rehearsal import (
    CAMPAIGN, CONNECT, LAB, inventory, lab_path, open_sealed_runtime, relocated_manager, store_rows,
)
from m3m3.campaign import prospective_calibration_campaign_v1 as close
from m3m3.campaign.campaign_evidence_proof_v1 import verify_prefix_v1
from m3m3.storage.decision_intake_admission_v1 import latest_snapshot_admission_v1
from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureStateStoreV1


# Keep grouping and status fields stable. Namespace data identities while
# preserving their joins, and move integer keys into disjoint ranges. JSON
# payloads stay the same size, with the provenance expression-index exception.
TEXT_KEYS = frozenset("""
    acquisition_id address anchor_observation anchor_raw_hash base_token_address build_id context_id
    creator digest entry_hash evaluation_id event_id expected_ledger_entry_id identity identity_digest
    last_observation_id ledger_entry_id observation_id origin_id pool pool_address pool_id
    previous previous_entry_hash raw_hash read_id record_id reference_evidence_id
    snapshot_id source_identity source_key source_observation_id source_row_id status_digest
    target_evidence_id task_id token token_address trigger_id warning_id
""".split())
INTEGER_KEYS = frozenset("""
    build_number cancellation_frontier closed_position cohort_frontier cycle dev_id
    dev_token_id durable_order event_sequence id ledger_sequence observation_count
    observation_highwater request_id rowid sequence slot_id snapshot_position source_highwater
    source_generation source_rowid token_id transition_sequence warning_sequence zero_request_id
""".split())
MUTABLE = frozenset("""
    admission_cursor admitted_watch_chain_pacing_v1 cooldown cursors discard_sample_policy discard_sample_state ep_v1_state
    feature_evidence_pending_count_v1 market_provider_health_v1 shadow_decision_ledger_head_v1
    shadow_decision_runtime_queue_counts_v1 decision_intake_counter_v1 decision_intake_watermark_v1
""".split())
OFFSET = 10_000_000


def ident(value):
    return '"' + value.replace('"', '""') + '"'


def append_cohort(db, cohort):
    tables = db.execute("""
        SELECT name FROM original.sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'
    """).fetchall()
    for (table,) in tables:
        name = ident(table)
        columns = list(db.execute(f"PRAGMA original.table_info({name})"))
        keys = {col for _, col, _, _, _, key in columns if key}
        if table in MUTABLE or "singleton" in keys:
            continue
        expressions = []
        for _, col, kind, _, _, _ in columns:
            quoted = ident(col)
            if col in TEXT_KEYS and "TEXT" in kind:
                expression = f"{quoted} || '-lab-{cohort}'"
            elif col in INTEGER_KEYS and "INT" in kind:
                expression = f"{quoted} + {cohort * OFFSET}"
            elif table == "ep_v1_entry" and col == "body":
                expression = ("CASE WHEN kind='receipt' AND json_extract(body, '$.copy.id') IS NOT NULL "
                              f"THEN json_set(body, '$.copy.id', json_extract(body, '$.copy.id') || '-lab-{cohort}') "
                              "ELSE body END")
            elif table == "mint_supply_probe" and col == "started_at":
                expression = (f"date(substr({quoted},1,10), '+{cohort} days') "
                              f"|| substr({quoted},11)")
            else:
                expression = quoted
            expressions.append(expression)
        db.execute(f"INSERT INTO main.{name} SELECT {', '.join(expressions)} FROM original.{name}")


def build_copy(source, target, cohort, *, rebuild=False):
    target.parent.mkdir(parents=True, exist_ok=True)
    with closing(CONNECT(target.as_uri(), uri=True)) as db:
        if cohort == 1 or rebuild:
            with closing(CONNECT(source.as_uri() + "?mode=ro", uri=True)) as original:
                original.backup(db)
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA synchronous=OFF")
        db.execute("PRAGMA cache_size=-262144")
        db.execute("ATTACH DATABASE ? AS original", (source.as_uri() + "?mode=ro",))
        db.execute("PRAGMA original.cache_size=-131072")
        triggers = db.execute("SELECT name,sql FROM main.sqlite_schema WHERE type='trigger'").fetchall()
        # No canonical signature or hash-chain claim is made for this SQL load proxy.
        # Derived rows are copied too. Replaying insert triggers would duplicate
        # those rows or recalculate pacing and counters for synthetic identities.
        with db:
            db.execute("BEGIN")
            for name, _ in triggers:
                db.execute(f"DROP TRIGGER main.{ident(name)}")
            for number in range(1 if rebuild else cohort, 2 * cohort):
                append_cohort(db, number)
            for _, definition in triggers:
                db.execute(definition)
        db.execute("DETACH DATABASE original")
        db.execute("PRAGMA journal_mode=WAL")


def timed(name, work):
    wall, cpu = time.perf_counter(), time.process_time()
    result = work()
    seconds = {"wall": time.perf_counter() - wall, "cpu": time.process_time() - cpu}
    print(name, json.dumps(seconds), flush=True)
    return {**seconds, "result": result}


def integrity(path):
    with closing(CONNECT(path.as_uri() + "?mode=rw", uri=True)) as db:
        started = time.perf_counter()
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
        checkpoint_wall = time.perf_counter() - started
        results = db.execute("PRAGMA integrity_check").fetchall()
        if results != [("ok",)]:
            raise RuntimeError(f"{path}: {results}")
    return {"integrity_check": "ok", "checkpoint_wall": checkpoint_wall}


def sql_phases(root, cutoff):
    paths = close.CampaignPathsV1.create(CAMPAIGN, root)
    feature = paths.feature_root / "feature-evidence.sqlite3"
    bridge = paths.intake_root("solana") / "bridge-state.sqlite3"
    capture = paths.prospective_root("solana") / "capture-state.sqlite3"
    outcomes = paths.prospective_root("solana") / "outcomes/state/outcomes.sqlite3"

    def drain():
        with closing(close._readonly(capture)) as db:
            state = ProspectiveCaptureStateStoreV1.__new__(ProspectiveCaptureStateStoreV1)
            state._connection = db
            counts = state.close_task_counts(cutoff)
        counts["runtime"] = close._runtime_blocking_work(paths.runtime_root("solana") / "state/runtime.sqlite3")
        return counts

    def capture_scan():
        with closing(close._readonly(capture)) as db:
            tasks = sum(1 for _ in db.execute("SELECT * FROM prospective_capture_task_v1 ORDER BY rowid"))
        with closing(close._readonly(outcomes)) as db:
            observations = sum(bool(json.loads(row[0])) for row in db.execute(
                "SELECT content_json FROM outcome_observation_v1 ORDER BY sequence",
            ))
        return {"tasks": tasks, "decoded_outcomes": observations}

    def reconcile():
        return {"unresolved_pending": close._unresolved_pending_snapshots(feature, True),
                "temporal": close._temporal_audit(feature), "duplicates": close._duplicate_final_snapshots(feature),
                "outcomes": close._outcome_health(paths)}

    def admission_join():
        with closing(close._readonly(bridge)) as db:
            rows = db.execute("""
                SELECT a.*,p.source_digest,p.metadata_json,p.source_event_at_utc,p.available_at_utc AS processed_at
                FROM decision_intake_admission_v1 a LEFT JOIN decision_intake_processed_source_v1 p
                    USING(source_name,source_row_id) ORDER BY a.sequence
            """)
            count = 0
            for row in rows:
                assert row["source_digest"] is not None
                json.loads(row["payload_json"])
                latest_snapshot_admission_v1(db, row["token_address"], row["event_at_utc"], row["source_row_id"],
                                             row["available_at_utc"], before_sequence=row["sequence"])
                count += 1
        return count

    def prefix_hash():
        with closing(close._readonly(paths.market_db)) as db:
            result = verify_prefix_v1(db, "market", lambda _: True, budget=None)
        assert result["status"] == "MATCH", result["cursor"]["failure"]
        return result["rows"]

    return {key: timed(key, work) for key, work in (
        ("drain_sql", drain), ("capture_sql_json", capture_scan), ("outcome_reconcile_sql", reconcile),
        ("freeze_admission_sql_json", admission_join), ("market_prefix_scan_hash", prefix_hash),
    )}


def replay_cohorts(source):
    """Replay real tails with independent digest namespaces and seeded workspaces."""
    source_paths = close.CampaignPathsV1.create(CAMPAIGN, source)
    target = LAB / "replay-cohorts"
    target.mkdir(exist_ok=False)
    paths = close.CampaignPathsV1.create(CAMPAIGN, target)
    paths.root.mkdir(parents=True)
    shutil.copyfile(source_paths.contract, paths.contract)
    shutil.copytree(source_paths.runtime_root("solana"), paths.runtime_root("solana"))
    shutil.copytree(source_paths.intake_root("solana"), paths.intake_root("solana"))
    seal = close._read_json(source_paths.stop_seal)
    original_manager = relocated_manager(source_paths)
    rolling = original_manager._rolling_state()
    record = rolling["chains"]["solana"]
    seed = original_manager._rolling_root("solana")
    manager = relocated_manager(paths)
    open_sealed_runtime(manager, seal)
    try:
        snapshot, _ = manager._rolling_snapshot(manager.runtimes["solana"], record)
    finally:
        manager._close_pipeline(clean=False)
    assert snapshot.signal_boundary.start_sequence == record["verified_sequence"]
    results = {"triggers_per_cohort": len(snapshot.triggers), "ledger_entries_per_cohort": len(snapshot.expected_rows),
               "prefix_sequence": record["verified_sequence"], "cohorts": {}}
    for cohort in range(1, 5):
        def replay():
            workspace = paths.replay_root / f"cohort-{cohort}"
            shutil.copytree(seed, workspace)
            result = close.replay_shadow_decision_runtime_v1(
                replay_root=workspace, snapshot=snapshot, allow_test_root=True,
                timeout_seconds=1800, no_progress_seconds=60, incremental=True,
            )
            assert result["status"] == "MATCH", result
            assert (result["head_sequence"], result["head_entry_hash"]) == tuple(seal["ledger_anchors"]["solana"])
            return {"head_sequence": result["head_sequence"], "status": result["status"],
                    "workspace_bytes": sum(inventory(workspace).values())}

        results["cohorts"][cohort] = timed(f"replay-cohort-{cohort}", replay)
        close._atomic_json(target / "replay.json", results)


def capture_sufficiency(source, factor):
    source_paths = close.CampaignPathsV1.create(CAMPAIGN, source)
    seal = close._read_json(source_paths.stop_seal)
    policy = close._policy_from_contract(close._read_campaign_contract(source_paths.contract))
    root = source if factor == 1 else lab_path("scaled")
    paths = close.CampaignPathsV1.create(CAMPAIGN, root)
    capture = paths.prospective_root("solana") / "capture-state.sqlite3"
    outcomes = paths.prospective_root("solana") / "outcomes/state/outcomes.sqlite3"
    if factor != 1:
        measured = close._read_json(root / f"{factor}x.json")["stores"]
        assert all(path.relative_to(root).as_posix() in measured for path in (capture, outcomes))

    def scan():
        with closing(close._readonly(capture)) as task_db, closing(close._readonly(outcomes)) as outcome_db:
            state = ProspectiveCaptureStateStoreV1.__new__(ProspectiveCaptureStateStoreV1)
            state._connection = task_db

            def observations():
                for row in outcome_db.execute("SELECT * FROM outcome_observation_v1 ORDER BY sequence"):
                    canonical = dict(row)
                    for column in ("observation_id", "ledger_entry_id", "evaluation_id", "token_address"):
                        canonical[column] = row[column].rsplit("-lab-", 1)[0]
                    value = OutcomeObservationStoreV1._observation(canonical)
                    yield SimpleNamespace(observation_id=row["observation_id"], status=value.status, value=value)

            probe = close.ProspectiveEvidenceCaptureV1.__new__(close.ProspectiveEvidenceCaptureV1)
            probe._state = state
            probe._outcomes = SimpleNamespace(observations=observations)
            probe._profiler, probe._phase_seconds = None, {}
            probe.config = SimpleNamespace(capture_policy=policy.capture_policy)
            horizons, totals = probe._full_sufficiency_counts(seal["cutoff_utc"])
            assert totals["unique_decisions"] == factor * seal["ledger_anchors"]["solana"][0]
            return {"by_horizon": horizons, "totals": totals}

    close._atomic_json(LAB / f"capture-sufficiency-{factor}x.json", timed(f"capture-sufficiency-{factor}x", scan))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--replay-cohorts", action="store_true", help="repeat the real tail in separate workspaces")
    mode.add_argument("--capture-codec", type=int, choices=(1, 2, 4), help="time typed sufficiency on an existing copy")
    parser.add_argument("--resume", action="store_true", help="reuse completed synthetic stores in the lab")
    args = parser.parse_args()
    source = lab_path("scale-source")
    if args.replay_cohorts:
        replay_cohorts(source)
        return
    if args.capture_codec is not None:
        capture_sufficiency(source, args.capture_codec)
        return
    target = LAB / "scaled"
    target.mkdir(exist_ok=args.resume)
    target = lab_path(target.name)
    seal = close._read_json(close.CampaignPathsV1.create(CAMPAIGN, source).stop_seal)
    paths = sorted(source.rglob("*.sqlite3"))
    cutoff = seal["cutoff_utc"]
    if not (target / "1x.json").exists():
        close._atomic_json(target / "1x.json", {"sql_phases": sql_phases(source, cutoff)})
    for factor in (2, 4):
        output = target / f"{factor}x.json"
        results = close._optional_json(output) or {"factor": factor, "stores": {}}
        if "sql_phases" in results:
            continue
        for path in paths:
            name = path.relative_to(source).as_posix()
            db = target / name
            if name in results["stores"]:
                continue
            print(f"{factor}x {name}", flush=True)
            rebuild = results.get("building_store") == name
            results["building_store"] = name
            close._atomic_json(output, results)
            build_copy(path, db, factor // 2, rebuild=rebuild)
            results["stores"][name] = timed("checkpoint_and_integrity_check", lambda: integrity(db))
            del results["building_store"]
            close._atomic_json(output, results)
        sizes = inventory(target)
        results["input_stores"] = store_rows(target, sizes)
        results["copy_bytes"] = sum(sizes.values())
        results["volume_free_bytes"] = shutil.disk_usage(target).free
        close._atomic_json(output, results)
        results["sql_phases"] = sql_phases(target, cutoff)
        close._atomic_json(output, results)


if __name__ == "__main__":
    main()
