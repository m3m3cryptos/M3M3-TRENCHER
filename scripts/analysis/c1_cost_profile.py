"""Profile baseline and incremental SQL on an offline, sealed shadow copy."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from statistics import median
import sys
import tempfile
from time import perf_counter

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "src"))

from scripts.analysis.c1_cost_sql import Statement, inventory
from m3m3.storage.fused_v1 import FUSED_AVAILABLE_SQL, FUSED_PRICE_TIME_SQL

LIVE_ROOT = Path(__file__).resolve().parents[2]
CHAINS = ("solana", "robinhood")
PREFIXES = ("2h", "4h", "8h", "end", "full")
REPETITIONS = 3
RUN_SECONDS = 1680
STATEMENT_SECONDS = 8


def refuse_live(path):
    # Reject the spelled path before resolving it. Resolve aliases and junctions
    # as well, before opening a file or creating an output directory.
    if Path(os.path.abspath(path)).is_relative_to(LIVE_ROOT.absolute()):
        raise ValueError(f"refusing live root: {path}")
    resolved = path.resolve()
    if resolved.is_relative_to(LIVE_ROOT.absolute()):
        raise ValueError(f"refusing live root: {path}")
    return resolved


def safe_paths(data_root, output):
    data = refuse_live(data_root) if data_root is not None else None
    out = refuse_live(output)
    if data is not None and LIVE_ROOT.absolute().is_relative_to(data):
        raise ValueError("refusing input that contains the live root")
    if data is not None and out.is_relative_to(data):
        raise ValueError("refusing output inside the input data root")
    return data, out


def readonly(path):
    if path.with_name(path.name + "-wal").exists():
        raise ValueError(f"refusing SQLite WAL: {path.name}-wal")
    return sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)


def utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def stamp(value):
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def read_json(path):
    if path.is_file():
        return json.loads(path.read_text(encoding="utf-8-sig"))
    return {}


def read_jsonl(path, warnings):
    if not path.is_file():
        return
    with path.open(encoding="utf-8-sig") as stream:
        for line, raw in enumerate(stream, 1):
            if raw.strip():
                try:
                    yield json.loads(raw)
                except json.JSONDecodeError:
                    warnings.append(f"{path.name}:{line}: incomplete or invalid JSON")


def locate(root, campaign_id):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", campaign_id):
        raise ValueError("invalid campaign ID")
    files = []
    def fail(error):
        raise error
    for folder, dirs, names in os.walk(root, onerror=fail):
        for name in sorted(dirs + names):
            item = Path(folder) / name
            info = item.lstat()
            if (stat.S_ISLNK(info.st_mode)
                    or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
                raise ValueError(f"refusing link in input: {item.relative_to(root)}")
        for name in sorted(names):
            path = Path(folder) / name
            if name.lower().endswith("-wal"):
                raise ValueError(f"refusing SQLite WAL: {path.relative_to(root)}")
            files.append(path)
    contracts = [p for p in files if p.name == "contract.json"
                 and p.parent.name == campaign_id and "calibration_campaign" in p.parts]
    if len(contracts) != 1:
        raise ValueError(f"expected one campaign contract for {campaign_id}, found {len(contracts)}")
    stores = {}
    roles = {
        "shadow.sqlite3": "market", "feature-evidence.sqlite3": "feature",
        "developer-memory.sqlite3": "developer", "bridge-state.sqlite3": "bridge",
        "runtime.sqlite3": "runtime", "shadow-decisions.sqlite3": "ledger",
        "capture-state.sqlite3": "capture", "outcomes.sqlite3": "outcomes",
    }
    for path in sorted(files):
        parts = path.relative_to(root).parts
        if campaign_id not in parts and f"{campaign_id}-robinhood" not in parts:
            continue
        role = roles.get(path.name)
        if path.name == "source-history.sqlite3":
            role = "acquired_history" if "feature_evidence" in parts else "intake_history"
        if role is None or "checkpoints" in parts:
            continue
        if "replay" in parts or "rolling-replay" in parts:
            if ("rolling" in parts and role in {"ledger", "runtime"}
                    and parts[parts.index("rolling") + 1] in CHAINS):
                key = (f"rolling_{role}", parts[parts.index("rolling") + 1])
                if key in stores:
                    raise ValueError(f"ambiguous {key[0]} store for {key[1]}: {path}")
                stores[key] = path
            continue
        chain = "" if role in {"market", "feature", "developer", "acquired_history"} else (
            "robinhood" if f"{campaign_id}-robinhood" in parts else "solana")
        key = (role, chain)
        if key in stores:
            raise ValueError(f"ambiguous {role} store for {chain}: {path}")
        stores[key] = path
    if not stores:
        raise ValueError("no campaign SQLite stores found")
    return contracts[0].parent, stores


def timeline(campaign, contract):
    start = utc(contract["created_at_utc"])
    warnings = []
    fields = defaultdict(lambda: defaultdict(list))
    stage_rows = []
    timestamps = [start]
    checkpoint_rows = []
    final_rounds = []
    capture_views = defaultdict(list)
    last_cycle = {}

    def add(when, label, seconds):
        if when and isinstance(seconds, (float, int)):
            hour = max(0, int((utc(when) - start).total_seconds() // 3600))
            fields[hour][label].append(seconds)

    for row in read_jsonl(campaign / "reports/cycle-profile.jsonl", warnings):
        t0, t1 = row.get("t0"), row.get("t1")
        if t1 or t0:
            timestamps.append(utc(t1 or t0))
        stages = row.get("stages") or {}
        if row.get("kind") == "checkpoint":
            event = {"start_utc": t0, "end_utc": t1, "seconds": row.get("mono_s"),
                     "drain_seconds": stages.get("drain"), "outcome": row.get("outcome"),
                     "stages_seconds": stages}
            checkpoint_rows.append(event)
            add(t0, "checkpoint", event["seconds"])
            add(t0, "checkpoint_drain", event["drain_seconds"])
            stage_rows.append(stages)
        if row.get("kind") == "cycle":
            for chain in CHAINS:
                add(t0, f"capture.{chain}.manager_wall", stages.get(f"capture.{chain}"))
                view = ((row.get("detail") or {}).get("chains") or {}).get(chain) or {}
                latency = (view.get("capture") or {}).get("cycle_latency_ms")
                cycle = (view.get("worker") or {}).get("cycles_completed")
                worker_key = (row.get("pid"), cycle)
                if latency is not None and (cycle is None or last_cycle.get(chain) != worker_key):
                    capture_views[chain].append((t0, latency / 1000))
                    last_cycle[chain] = worker_key
    for chain in CHAINS:
        run = contract["campaign_id"] + ("-robinhood" if chain == "robinhood" else "")
        shadow = campaign.parents[2]
        worker_samples = 0
        for telemetry in sorted((shadow / "prospective_evidence").glob(f"*/{run}/telemetry/snapshots.jsonl")):
            for row in read_jsonl(telemetry, warnings):
                at = row.get("recorded_at_utc")
                elapsed = row.get("cycle_latency_ms")
                if at:
                    timestamps.append(utc(at))
                if elapsed is not None:
                    add(at, f"capture.{chain}.worker_cycle", elapsed / 1000)
                    worker_samples += 1
                for phase, milliseconds in (row.get("phase_latency_ms") or {}).items():
                    add(at, f"capture.{chain}.phase.{phase}", milliseconds / 1000)
        if not worker_samples:
            for when, seconds in capture_views[chain]:
                add(when, f"capture.{chain}.profile_detail", seconds)
    for row in read_jsonl(campaign / "reports/drain-progress.jsonl", warnings):
        when, seconds = row.get("timestamp_utc"), row.get("iteration_duration_seconds")
        if when:
            timestamps.append(utc(when))
        add(when, "final_drain_iteration", seconds)
        final_rounds.append({"recorded_at_utc": when, "iteration": row.get("iteration"), "seconds": seconds})
    failure = read_json(campaign / "reports/checkpoint-drain-failure.json")
    add(failure.get("recorded_at_utc"), "failed_checkpoint_bridge", failure.get("bridge_seconds"))
    if failure.get("recorded_at_utc"):
        timestamps.append(utc(failure["recorded_at_utc"]))
    final_budget = read_json(campaign / "reports/finalization-budget.json")
    drain_phases = [phase for phase in final_budget.get("phases", ()) if phase["phase"] == "DRAIN"]
    for phase in drain_phases:
        add(phase.get("started_at_utc"), "final_drain", phase.get("elapsed_seconds"))
    checkpoints = {}
    for path in (campaign / "lifecycle.json", campaign / "reports/finalization.json",
                 campaign / "checkpoints/latest.json", *sorted((campaign / "checkpoints/history").glob("*.json"))):
        row = read_json(path)
        for key in ("updated_at_utc", "closed_at_utc", "recorded_at_utc"):
            if row.get(key):
                timestamps.append(utc(row[key]))
        if checkpoint_id := row.get("checkpoint_id"):
            checkpoints[checkpoint_id] = {
                "id": checkpoint_id, "recorded_at_utc": row.get("recorded_at_utc"),
                "duration_seconds": row.get("duration_seconds"), "drain_seconds": row.get("drain_seconds"),
            }
    if not checkpoint_rows:
        for row in checkpoints.values():
            add(row["recorded_at_utc"], "checkpoint", row["duration_seconds"])
            add(row["recorded_at_utc"], "checkpoint_drain", row["drain_seconds"])
    hourly = [{
        "hour": hour,
        **{key: {"count": len(values), "median_seconds": median(values),
                 "total_seconds": sum(values), "max_seconds": max(values)}
           for key, values in sorted(series.items())},
    } for hour, series in sorted(fields.items())]
    recorded_growth = []
    for name in sorted({name for stages in stage_rows for name in stages}):
        values = [stages[name] for stages in stage_rows if name in stages]
        recorded_growth.append({"stage": name, "samples": len(values), "first_seconds": values[0],
                                "last_seconds": values[-1], "delta_seconds": values[-1] - values[0]})
    return start, max(timestamps), {
        "hourly": hourly, "checkpoints": checkpoint_rows,
        "checkpoint_reports": sorted(checkpoints.values(), key=lambda row: row["recorded_at_utc"] or ""),
        "checkpoint_drain_failure": failure or None,
        "final_drain_iterations": final_rounds, "final_drain_phases": drain_phases, "warnings": warnings,
        "recorded_checkpoint_stage_growth": sorted(recorded_growth, key=lambda row: -row["delta_seconds"]),
    }


def ident(name):
    return '"' + name.replace('"', '""') + '"'


DATE_OVERRIDES = {
    "feature_evidence_snapshot_v1": "materialized_at_utc",
    "shadow_decision_trigger_v1": "first_seen_at_utc",
    "decision_intake_trigger_v1": "evaluated_at_utc",
    "shadow_decision_runtime_warning_v1": "recorded_at_utc",
    "decision_intake_processed_source_v1": "available_at_utc",
    "decision_intake_risk_context_v1": "available_at_utc",
    "decision_intake_snapshot_baseline_v1": "snapshot_at_utc",
    "gecko_shadow_v1_observations": "observed_at_utc",
    "shadow_v1_observations": "ingested_at_utc",
    "tokens": "first_seen",
    "dev_entities": "first_seen",
    "dev_tokens": "first_seen",
}
PARENT_FILTERS = {
    "fused_v1_feature_values": ("snapshot_id", "fused_v1_snapshots"),
    "fused_v1_contributors": ("snapshot_id", "fused_v1_snapshots"),
    "shadow_v1_feature_values": ("observation_id", "shadow_v1_observations"),
    "shadow_v1_raw_evidence": ("raw_hash", "shadow_v1_observations"),
    "gecko_shadow_v1_raw_evidence": ("raw_hash", "gecko_shadow_v1_observations"),
    "decision_intake_source_trigger_v1": ("trigger_id", "decision_intake_trigger_v1"),
    "decision_intake_publication_closed_trigger_v1": ("trigger_id", "decision_intake_trigger_v1"),
    "shadow_decision_publication_closed_trigger_v1": ("trigger_id", "shadow_decision_trigger_v1"),
}


def bounded_copy(source, path, cutoff, deadline):
    """Rebuild live pages so integrity checks see the prefix, including its indexes."""
    with closing(sqlite3.connect(path, uri=True, isolation_level=None)) as db:
        db.set_progress_handler(lambda: perf_counter() >= deadline, 10_000)
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA synchronous=OFF")
        db.execute("PRAGMA temp_store=FILE")
        if source.with_name(source.name + "-wal").exists():
            raise ValueError(f"refusing SQLite WAL: {source.name}-wal")
        db.execute("ATTACH DATABASE ? AS original", (source.as_uri() + "?mode=ro&immutable=1",))
        schema = db.execute("""
            SELECT type,name,sql FROM original.sqlite_schema
            WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'
            ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 ELSE 2 END,rowid
        """).fetchall()
        metadata_only = []
        db.execute("BEGIN")
        tables = [(table, ddl) for kind, table, ddl in schema if kind == "table"]
        for _, ddl in tables:
            db.execute(ddl)
        for table, _ in sorted(tables, key=lambda item: item[0] in PARENT_FILTERS):
            cols = {row[1] for row in db.execute(f"PRAGMA main.table_info({ident(table)})")}
            at = DATE_OVERRIDES.get(table)
            if at not in cols:
                at = next((name for name in (
                    "created_at_utc", "persisted_at_utc", "recorded_at_utc", "transitioned_at_utc",
                    "emitted_at_utc", "fused_at_utc", "observed_at_utc", "updated_at_utc",
                ) if name in cols), None)
            select = f"INSERT INTO main.{ident(table)} SELECT * FROM original.{ident(table)}"
            if at:
                db.execute(select + f" WHERE julianday({ident(at)}) < julianday(?)", (cutoff,))
            elif table in PARENT_FILTERS:
                col, parent = PARENT_FILTERS[table]
                db.execute(select + f" WHERE {ident(col)} IN (SELECT {ident(col)} FROM main.{ident(parent)})")
            else:
                db.execute(select)
                metadata_only.append(table)
        restore_capture_prefix(db)
        restore_outcome_prefix(db, cutoff)
        for kind, _, ddl in schema:
            if kind != "table":
                db.execute(ddl)
        if db.execute("SELECT 1 FROM original.sqlite_schema WHERE name='sqlite_stat1'").fetchone():
            db.execute("ANALYZE main")
        db.commit()
    return metadata_only


def restore_capture_prefix(db):
    if db.execute("SELECT 1 FROM main.sqlite_schema WHERE name='prospective_capture_task_v1'").fetchone() is None:
        return
    db.executescript("""
        CREATE TEMP TABLE last_transition AS
        SELECT task_id,MAX(transition_sequence) AS transition_sequence
          FROM prospective_capture_transition_v1 GROUP BY task_id;
        CREATE UNIQUE INDEX temp.last_transition_task ON last_transition(task_id);
        UPDATE prospective_capture_task_v1 AS t
           SET (state,observation_id,dataset_build_id,updated_at_utc,last_error_code) = (
               SELECT p.to_state,p.observation_id,p.dataset_build_id,p.transitioned_at_utc,
                      CASE WHEN p.to_state=t.state THEN t.last_error_code END
                 FROM last_transition l JOIN prospective_capture_transition_v1 p USING(transition_sequence)
                WHERE l.task_id=t.task_id)
         WHERE EXISTS (SELECT 1 FROM last_transition l WHERE l.task_id=t.task_id);
        UPDATE prospective_capture_meta_v1
           SET cursor_sequence=COALESCE((SELECT MAX(ledger_sequence) FROM prospective_capture_task_v1),0),
               cursor_entry_id=(SELECT ledger_entry_id FROM prospective_capture_task_v1
                                 ORDER BY ledger_sequence DESC LIMIT 1),
               cycle=COALESCE((SELECT MAX(cycle) FROM prospective_capture_telemetry_v1),0);
    """)


def restore_outcome_prefix(db, cutoff):
    if db.execute("SELECT 1 FROM main.sqlite_schema WHERE name='outcome_observation_task_v1'").fetchone() is None:
        return
    db.execute("""
        CREATE TEMP TABLE last_observation AS
        SELECT ledger_entry_id,horizon_seconds,MAX(sequence) AS sequence
          FROM outcome_observation_v1 GROUP BY ledger_entry_id,horizon_seconds
    """)
    db.execute("CREATE UNIQUE INDEX temp.last_outcome_task ON last_observation(ledger_entry_id,horizon_seconds)")
    db.execute("""
        UPDATE outcome_observation_task_v1 AS t
           SET (last_observation_id,state,updated_at_utc,last_error_code) = (
               SELECT o.observation_id,CASE o.status WHEN 'MISSING_INPUT' THEN 'MISSING_INPUT'
                        WHEN 'INVALID' THEN 'FAILED' ELSE 'RECORDED' END,o.recorded_at_utc,
                      CASE WHEN o.observation_id=t.last_observation_id THEN t.last_error_code END
                 FROM last_observation l JOIN outcome_observation_v1 o USING(sequence)
                WHERE l.ledger_entry_id=t.ledger_entry_id AND l.horizon_seconds=t.horizon_seconds)
         WHERE julianday(t.updated_at_utc)>=julianday(?)
           AND EXISTS (SELECT 1 FROM last_observation l
                        WHERE l.ledger_entry_id=t.ledger_entry_id AND l.horizon_seconds=t.horizon_seconds)
    """, (cutoff,))
    db.execute("""
        UPDATE outcome_observation_task_v1
           SET last_observation_id=NULL,last_error_code=NULL,attempt_count=0,updated_at_utc=created_at_utc,
               state=CASE WHEN julianday(target_at_utc)<=julianday(created_at_utc)
                          THEN 'OBSERVABLE' ELSE 'WAITING_HORIZON' END
         WHERE julianday(updated_at_utc)>=julianday(?)
    """, (cutoff,))


RECONCILE = ("DISCOVERED", "WAITING_REFERENCE", "WAITING_HORIZON", "OBSERVABLE", "OUTCOME_RECORDED")
NAMESPACES = {
    "solana": ("SOL", "sol", "solana", "solana:mainnet"),
    "robinhood": ("ROBINHOOD", "robinhood", "robinhood:mainnet"),
}
TABLE = re.compile(r"\b(?:FROM|UPDATE|INTO|JOIN)\s+[\x22`\[]?(\w+_v1\w*|\w*sqlite_\w+|tokens|dev_entities|dev_tokens)\b", re.I)


def first_row(db, table, where="", params=()):
    try:
        result = db.execute(f"SELECT * FROM {ident(table)} {where} LIMIT 1", params).fetchone()
    except sqlite3.OperationalError as error:
        if "no such" not in str(error):
            raise
        return {}
    return dict(result) if result is not None else {}


def samples(paths):
    result = {}
    for chain in CHAINS:
        path = paths.get(("capture", chain))
        if not path:
            continue
        with closing(readonly(path)) as db:
            db.row_factory = sqlite3.Row
            table = "prospective_capture_task_v1"
            counts = dict(db.execute(f"SELECT state,COUNT(*) FROM {table} GROUP BY state"))
            result[chain] = {
                "counts": counts,
                "cursor": first_row(db, "prospective_capture_meta_v1").get("cursor_sequence", 0),
                "missing": first_row(db, table, "WHERE state='MISSING_INPUT'"),
                "waiting": first_row(db, table, "WHERE state IN (?,?,?)", RECONCILE[:3]),
                "ready": (first_row(db, table, "WHERE state='OBSERVABLE'")
                          or first_row(db, table, "WHERE state='OUTCOME_RECORDED'")),
                "any": first_row(db, table),
            }
    return result


def parameters(statement, db, chain, boundary, workload, dep, contract):
    kind = statement.binds
    if kind == "chain":
        return (chain,)
    if kind == "ledger_page":
        limit = dep.get("capture_policy", {}).get("max_decisions_discovered_per_cycle", 100)
        return (workload.get(chain, {}).get("cursor", 0), limit)
    if kind == "reconcile_states":
        return RECONCILE
    if kind == "waiting_states":
        return RECONCILE[:3]
    if kind == "missing_state":
        return ("MISSING_INPUT",)
    if kind.startswith("chunk:"):
        col = kind.split(":")[1]
        table = TABLE.search(statement.sql)[1]
        size = statement.sql.count("?")
        values = [row[0] for row in db.execute(
            f"SELECT {ident(col)} FROM {ident(table)} ORDER BY {ident(col)} LIMIT ?", (size,),
        )]
        return tuple(values + [values[-1] if values else 0] * (size - len(values)))
    if kind == "rowid_tail":
        table = TABLE.search(statement.sql)[1]
        head = db.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {ident(table)}").fetchone()[0]
        tail = (max(0, head - 128), head)
        placeholders = statement.sql.count("?")
        if placeholders == 4:
            return (chain, "mainnet", *tail)
        return tail[:1] if placeholders == 1 else tail
    if kind == "ledger_tail":
        head = db.execute("SELECT COALESCE(MAX(sequence),0) FROM shadow_decision_ledger_v1").fetchone()[0]
        return (max(0, head - 128),)
    if kind.startswith("bridge_fused:"):
        return (*((chain, "SOL") if chain == "solana" else (chain, "ROBINHOOD")),
                (workload.get(chain, {}).get("any") or {}).get("token_address", "c1-no-token"), boundary)
    if kind.startswith(("solana:", "robinhood:")):
        scope, task_kind = kind.split(":")
        state, point = task_kind.split("_")
        tasks = workload.get(scope, {})
        task = tasks.get(state) or tasks.get("any") or {}
        col = "target_at_utc" if point == "target" else "decision_evaluated_at_utc"
        lower = task.get(col, boundary)
        policy = dep.get("capture_policy", {})
        tolerance = policy.get(("target" if point == "target" else "reference") + "_tolerance_seconds", 120)
        target = task.get("target_at_utc", boundary)
        address = task.get("token_address", "c1-no-token")
        if point == "series":
            # The runtime's series spans the selected reference and target,
            # which can be later than their requested window start.
            points = []
            for name, at in (("reference", lower), ("target", target)):
                upper = min(utc(at) + timedelta(seconds=policy.get(name + "_tolerance_seconds", 120)), utc(boundary))
                markers = ",".join("?" * len(NAMESPACES[scope]))
                found = db.execute(f"""
                    SELECT {FUSED_PRICE_TIME_SQL} AS price_at FROM fused_v1_snapshots
                    WHERE chain IN ({markers}) AND address=?
                    AND julianday({FUSED_PRICE_TIME_SQL}) BETWEEN julianday(?) AND julianday(?)
                    AND julianday({FUSED_AVAILABLE_SQL})<=julianday(?)
                    ORDER BY julianday(price_at),{FUSED_AVAILABLE_SQL},snapshot_id LIMIT 1
                """, (*NAMESPACES[scope], address, at, stamp(upper), boundary)).fetchone()
                points.append(found[0] if found else at)
            return (*NAMESPACES[scope], address, *points, boundary, boundary)
        end = utc(lower) + timedelta(seconds=tolerance)
        return (*NAMESPACES[scope], address, lower, stamp(end), boundary, boundary)
    sql = statement.sql
    if "?" not in sql:
        return ()
    return sampled_parameters(statement, db, chain, boundary, dep, contract)


def sampled_parameters(statement, db, chain, boundary, dep, contract):
    sql = statement.sql
    tables = TABLE.findall(sql)
    row = {}
    for table in reversed(tables):
        pred = ""
        if table == "outcome_observation_task_v1" and statement.id == "capture.late_write":
            pred = "WHERE state='MISSING_INPUT'"
        if table == "outcome_observation_task_v1" and statement.id == "capture.attempt":
            pred = "WHERE state='OBSERVABLE'"
        row.update(first_row(db, table, pred) or first_row(db, table))
    insertion = re.search(r"\bINTO\s+\w+\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)", sql, re.I | re.S)
    columns = []
    if insertion:
        columns = [col.strip() for col, token in zip(insertion[1].split(","), insertion[2].split(","))
                   if token.strip() == "?"]
    if len(columns) != sql.count("?"):
        columns = []
        for index, match in enumerate(re.finditer(r"\?", sql)):
            left, right = sql[:match.start()], sql[match.end():]
            expr = re.search(r'([\w.]+)["`]?\s*(?:=|<=|>=|<>|!=|<|>)\s*$', left)
            time_expr = re.search(r"julianday\((\w+)\)\s*(?:=|<=|>=|<|>)\s*julianday\($", left)
            if time_expr:
                col = "boundary"
            elif expr:
                col = expr[1].split(".")[-1]
            elif re.search(r"\bLIMIT\s*$", left, re.I):
                col = "limit"
            elif re.search(r"\bOFFSET\s*$", left, re.I):
                col = "offset"
            elif re.search(r"attempt_count\s*\+\s*$", left):
                col = "attempt_count"
            elif (expr := re.search(r"([\w.]+)\s+(?:NOT\s+)?IN\s*\(\s*[?,\s]*$", left, re.I)):
                col = expr[1].split(".")[-1]
            else:
                col = f"parameter_{index + 1}"
            columns.append(col)
    insert = re.match(r"\s*(INSERT|REPLACE)", sql, re.I)
    schema = {
        "prospective_capture_task_v1": "m3m3-prospective-evidence-capture-task/v1",
        "outcome_observation_task_v1": "m3m3-outcome-observation-task/v1",
        "outcome_observation_v1": "m3m3-outcome-observation/v1",
    }
    defaults = {
        "boundary": boundary, "chain": chain or "solana", "network": "mainnet",
        "state": "OBSERVABLE", "code": "CAPTURE_NO_PROGRESS", "reason_code": "OUTCOME_APPENDED",
        "schema_version": schema.get(tables[0], "v1") if tables else "v1",
        "horizon_seconds": 300, "limit": 128, "offset": 0, "attempt_count": 1,
        "cycle": 1, "build_number": 1, "count": 1, "generation": 1, "row_count": 1,
        "observation_count": 1, "last_dataset_observation_count": 1, "dataset_build_number": 1,
        "run_id": contract["campaign_id"], "payload_json": "{}", "detail_json": "{}",
    }
    values = []
    for col in columns:
        if col in ("last_error_code", "error_code"):
            value = row.get(col)
        elif col == "boundary" or (col.endswith("_utc") and not insert
                                   and ("UPDATE" in sql.upper() or col in {"recorded_at_utc", "available_at_utc"})):
            value = boundary
        elif insert and col in {"observation_id", "snapshot_id", "evaluation_id", "ledger_entry_id",
                                "trigger_id", "record_id", "build_id", "cycle", "build_number",
                                "context_id", "source_row_id", "source_identity", "entry_hash"}:
            current = row.get(col, defaults.get(col))
            value = current + 1_000_000 if isinstance(current, int) else f"c1-scratch-{col}"
        elif insert and col == "sequence":
            value = db.execute(f"SELECT COALESCE(MAX(sequence),0)+1 FROM {ident(tables[0])}").fetchone()[0]
        elif insert and statement.id.startswith("capture.discover_write") and col == "task_id":
            value = "c1-scratch-task"
        elif col == "attempt_count":
            value = 1
        elif col == "rowid":
            value = db.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {ident(tables[0])}").fetchone()[0]
        else:
            value = row.get(col)
            if value is None:
                value = defaults.get(col, boundary if col.endswith("_utc") else f"c1-probe-{col}")
        values.append(value)
    return tuple(values)


def decode_row(kind, row, chain):
    if kind == "capture_task":
        from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureStateStoreV1
        ProspectiveCaptureStateStoreV1._task(row)
    elif kind == "outcome":
        from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1
        OutcomeObservationStoreV1._observation(row)
    elif kind == "feature":
        from m3m3.events.feature_evidence_v1 import FeatureEvidenceSnapshotV1
        FeatureEvidenceSnapshotV1.from_dict(json.loads(row[0]))
    elif kind == "fused":
        from m3m3.decision.outcome_observation_v1 import FusedMarketEvidenceReaderV1
        payload = json.loads(row["snapshot_json"])
        reader = object.__new__(FusedMarketEvidenceReaderV1)
        reader._point(row, chain=chain, network="mainnet", token_address=payload["identity"]["address"])
    elif kind == "temporal":
        from m3m3.decision.signal_contract_v1 import parse_utc
        set(json.loads(row["payload_json"]).get("reason_codes", ()))
        max(parse_utc(row["observed_at_utc"]), parse_utc(row["source_cutoff_utc"])) > parse_utc(row["evaluated_at_utc"])
    elif kind == "signal":
        json.loads(row["content_json"]).get("meta", {})
    elif kind == "market_health":
        json.loads(row["snapshot_json"]).get("features", {})
    elif kind == "plan":
        json.loads(row["plan_json"])
    elif kind == "payload":
        json.loads(row[-1])
    elif kind == "ledger":
        from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
        ShadowDecisionLedgerReaderV1._entry(row)
    elif kind == "trigger":
        from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionTriggerV1
        payload = row["trigger_json"] if "trigger_json" in row.keys() else row[0]
        ShadowDecisionTriggerV1.from_dict(json.loads(payload))


def mutates(sql):
    return re.match(r"\s*(INSERT|UPDATE|DELETE|REPLACE|CREATE|DROP|ALTER|BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE"
                    r"|PRAGMA\s+(?:journal_mode\s*=|wal_checkpoint\s*\())",
                    sql, re.I) is not None


def measure(statement, reader, params, writer, repetitions, deadline, chain):
    sql = statement.sql
    result = {"plan": [], "median_ms": None, "with_decode_ms": None, "rows": None,
              "attempts": 0, "status": "ok", "parameters": list(params)}
    if perf_counter() >= deadline:
        return {**result, "status": "run_budget"}
    db = writer if mutates(sql) else reader
    if db is None:
        return {**result, "status": "no_working_copy"}
    try:
        result["plan"] = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)]
    except sqlite3.Error as error:
        return {**result, "status": "unavailable", "detail": str(error)}
    if re.match(r"\s*PRAGMA (?:quick_check|integrity_check)", sql, re.I):
        result["plan"] = ["PRAGMA traversal (EXPLAIN QUERY PLAN has no row-level plan)"]
    action = sql.strip().upper()
    transaction = action.split()[0] in {"BEGIN", "COMMIT", "ROLLBACK"}
    pragma = action.startswith("PRAGMA")
    should_decode = (lambda row: decode_row(statement.decode, row, chain))
    for decode in (False, True) if statement.decode else (False,):
        elapsed = []
        for _ in range(repetitions):
            started = perf_counter()
            stop = min(started + STATEMENT_SECONDS, deadline)
            db.set_progress_handler(lambda: perf_counter() >= stop, 1000)
            try:
                if db is writer:
                    if transaction:
                        if action in {"COMMIT", "ROLLBACK"}:
                            db.execute("BEGIN IMMEDIATE")
                    elif not pragma:
                        db.execute("SAVEPOINT c1_probe")
                        if statement.id == "checkpoint.rolling_runtime.__init__.8":
                            db.execute("DELETE FROM shadow_decision_runtime_meta_v1 WHERE singleton=1")
                started = perf_counter()
                cursor = db.execute(sql, params)
                count = 0
                for row in cursor:
                    count += 1
                    if decode:
                        should_decode(row)
                        if perf_counter() >= stop:
                            raise TimeoutError("decode deadline")
                elapsed.append((perf_counter() - started) * 1000)
                result["rows"] = count if cursor.description else cursor.rowcount
            except (sqlite3.Error, TimeoutError, ValueError, KeyError, TypeError) as error:
                if isinstance(error, TimeoutError) or str(error) == "interrupted":
                    result["status"] = "censored"
                    result["lower_bound_ms"] = round((perf_counter() - started) * 1000, 3)
                    result["censored_pass"] = "with_decode" if decode else "sql"
                else:
                    result.update(status="decode_error" if decode else "unavailable", detail=str(error))
                break
            finally:
                db.set_progress_handler(None, 0)
                if db is writer and db.in_transaction:
                    db.rollback()
        if not decode:
            result["attempts"] = len(elapsed)
        if len(elapsed) == repetitions:
            result["with_decode_ms" if decode else "median_ms"] = round(median(elapsed), 6)
        else:
            break
    return result


def applies(statement, key):
    role, chain = key
    if statement.database not in (role, "all"):
        return False
    if statement.binds == "chain" and not chain:
        return False
    return True


def backup(source, destination, deadline):
    def progress(_status, _left, _total):
        if perf_counter() >= deadline:
            raise TimeoutError("copy budget exhausted")
    with closing(readonly(source)) as src, closing(sqlite3.connect(destination)) as dst:
        src.backup(dst, pages=1024, progress=progress)


def bindings_for(statement, key):
    role, chain = key
    if (statement.binds == "chain" and role == "acquired_history") or (
        statement.binds == "rowid_tail" and role == "acquired_history"
    ):
        return CHAINS
    if statement.binds.startswith(("solana:", "robinhood:", "bridge_fused:")):
        return tuple(part for part in statement.binds.split(":") if part in CHAINS)
    return (chain,)


def instruments(stores):
    for statement in inventory():
        for key in sorted(stores):
            if key[0].startswith("rolling_"):
                continue
            if applies(statement, key) or (statement.binds == "chain" and key[0] == "acquired_history"):
                probe_store = key
                if statement.id.startswith(("checkpoint.rolling_schema", "checkpoint.rolling_runtime",
                                             "checkpoint.rolling_ledger", "checkpoint.rolling_workspace")):
                    rolling = (f"rolling_{key[0]}", key[1])
                    if rolling in stores:
                        probe_store = rolling
                for chain in bindings_for(statement, key):
                    yield statement, probe_store, chain


def incremental_probes(paths, scratch, deadline, repetitions, rebuild_prefix):
    from m3m3.storage.feature_evidence_v1 import UNRESOLVED_PENDING_SQL, migrate_pending_count_v1
    from m3m3.storage.shadow_decision_runtime_state_v1 import LEDGER_PENDING_INDEX_SQL, LEDGER_PENDING_ITEMS_SQL

    results = {}

    def probe(label, db, sql, params=()):
        statement = Statement(label, "incremental", "", "", "", 0, sql, "", "")
        results[label] = {"sql": sql, **measure(statement, db, params, None, repetitions, deadline, "")}

    if feature := paths.get(("feature", "")):
        scratch_feature = scratch / "incremental-feature.sqlite3"
        started = perf_counter()
        migration_deadline = min(deadline, started + 60)
        try:
            backup(feature, scratch_feature, migration_deadline)
            with closing(sqlite3.connect(scratch_feature)) as db:
                db.set_progress_handler(lambda: perf_counter() >= migration_deadline, 1024)
                if rebuild_prefix:
                    db.executescript("""DROP TRIGGER IF EXISTS fes_pending_insert;
                        DROP TRIGGER IF EXISTS fes_pending_update;
                        DROP TRIGGER IF EXISTS fes_pending_delete;
                        DROP TABLE IF EXISTS feature_evidence_pending_group_v1;
                        DROP TABLE IF EXISTS feature_evidence_pending_count_v1;""")
                migrate_pending_count_v1(db)
            with closing(readonly(scratch_feature)) as db:
                probe("checkpoint.pending_count", db,
                      "SELECT unresolved FROM feature_evidence_pending_count_v1 WHERE singleton=1")
                probe("checkpoint.indexed_pending_antijoin", db, UNRESOLVED_PENDING_SQL)
        except (TimeoutError, sqlite3.Error) as exc:
            results["checkpoint.pending_migration"] = {"status": "unavailable", "detail": str(exc)}
        finally:
            scratch_feature.unlink(missing_ok=True)

    for chain in CHAINS:
        if runtime := paths.get(("runtime", chain)):
            target = scratch / f"incremental-runtime-{chain}.sqlite3"
            migration_deadline = min(deadline, perf_counter() + 60)
            try:
                backup(runtime, target, migration_deadline)
                with closing(sqlite3.connect(target)) as db:
                    db.set_progress_handler(lambda: perf_counter() >= migration_deadline, 1024)
                    db.execute("DROP INDEX IF EXISTS sdrt_item_ledger_pending")
                    probe(f"drain.{chain}.ledger_pending_before", db, LEDGER_PENDING_ITEMS_SQL)
                    db.set_progress_handler(lambda: perf_counter() >= migration_deadline, 1024)
                    db.execute(LEDGER_PENDING_INDEX_SQL)
                    probe(f"drain.{chain}.ledger_pending_indexed", db, LEDGER_PENDING_ITEMS_SQL)
            except (TimeoutError, sqlite3.Error) as exc:
                results[f"drain.{chain}.ledger_pending_migration"] = {"status": "unavailable", "detail": str(exc)}
            finally:
                target.unlink(missing_ok=True)
        for role, table, sequence, columns in (
            ("capture", "prospective_capture_transition_v1", "transition_sequence",
             "transition_sequence,task_id,from_state,to_state,observation_id"),
            ("outcomes", "outcome_observation_v1", "sequence",
             "sequence,ledger_entry_id,horizon_seconds,observation_id,status"),
        ):
            if source := paths.get((role, chain)):
                with closing(readonly(source)) as db:
                    head = db.execute(f"SELECT COALESCE(MAX({sequence}),0) FROM {table}").fetchone()[0]
                    probe(f"capture.{chain}.{role}_tail", db, f"SELECT {columns} FROM {table} "
                          f"WHERE {sequence}>? AND {sequence}<=? ORDER BY {sequence} LIMIT ?",
                          (max(0, head - 128), head, 1024))
    if market := paths.get(("market", "")):
        with closing(readonly(market)) as db:
            head = db.execute("SELECT COALESCE(MAX(rowid),0) FROM fused_v1_snapshots").fetchone()[0]
            probe("capture.fused_tail", db, "SELECT rowid,address,chain,julianday(fused_at_utc) FROM "
                  "fused_v1_snapshots WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?",
                  (max(0, head - 128), head, 1024))
    return results


def probe_prefix(stores, scratch, cutoff, is_end, deadline, repetitions, templates, settings, contract):
    paths = dict(stores)
    metadata = {}
    if cutoff is not None:
        for i, (key, source) in enumerate(sorted(stores.items())):
            target = scratch / f"prefix-{i}.sqlite3"
            print(f"  copy {'.'.join(filter(None, key))}", flush=True)
            if is_end:
                backup(source, target, deadline)
            else:
                metadata[".".join(filter(None, key))] = bounded_copy(source, target, cutoff, deadline)
            paths[key] = target
    incremental = incremental_probes(paths, scratch, deadline, repetitions, cutoff is not None and not is_end)
    workload = samples(paths)
    output = {}
    by_store = defaultdict(list)
    for statement, key, chain in templates:
        by_store[key].append((statement, chain))
    for i, (key, statements) in enumerate(sorted(by_store.items())):
        if perf_counter() >= deadline:
            break
        role, database_chain = key
        print(f"  {role}{'.' + database_chain if database_chain else ''} ({len(statements)} probes)", flush=True)
        source = paths[key]
        writes = any(mutates(statement.sql) for statement, _ in statements)
        writable = source if cutoff is not None else scratch / f"write-{i}.sqlite3"
        if writes and cutoff is None:
            try:
                backup(source, writable, deadline)
            except TimeoutError:
                break
        with closing(readonly(source)) as reader:
            reader.row_factory = sqlite3.Row
            writer = sqlite3.connect(writable, isolation_level=None, timeout=1) if writes else None
            try:
                for statement, chain in statements:
                    if perf_counter() >= deadline:
                        break
                    dep = settings.get(chain, {})
                    boundary = cutoff or contract["measurement_end_utc"]
                    params = parameters(statement, reader, chain, boundary, workload, dep, contract)
                    output[(statement.id, key, chain)] = measure(
                        statement, reader, params, writer, repetitions, deadline, chain,
                    )
            finally:
                if writer is not None:
                    writer.close()
        if writes and cutoff is None:
            writable.unlink()
    return output, {chain: item["counts"] for chain, item in workload.items()}, metadata, incremental


def multiplicity(statement, chain, states):
    """Estimate selected steady-state call counts, using each prefix's task mix."""
    count = states.get(chain, {})
    label = statement.id
    if ".missing_" in label:
        return count.get("MISSING_INPUT", 0)
    if ".waiting_" in label or label in {"capture.set_state.1", "capture.set_state.2", "capture.set_state.3"}:
        return sum(count.get(state, 0) for state in RECONCILE[:3])
    if label.startswith(("capture.outcome_schedule", "capture.outcome_latest")):
        return sum(count.get(state, 0) for state in RECONCILE)
    if "ready_" in label or label == "capture.attempt" or label.startswith("capture.record"):
        return None
    if any(word in statement.frequency.lower() for word in ("per discovered", "per decision",
          "conditional", "per missing", "per processed", "per eligible", "per attempted",
          "per selected", "per entry", "per newly", "per recovered", "per retryable",
          "per terminal", "on compatibility", "completed dataset")):
        return None
    return 1


def rank(rows, growth_prefix):
    rankings = {"capture": [], "checkpoint": [], "drain": []}
    for row in rows:
        full = row["measurements"]["full"]
        early = row["measurements"][growth_prefix]
        late_cost = full["weighted_ms"]
        early_cost = early["weighted_ms"]
        if late_cost is None:
            continue
        censored = full["status"] == "censored" or early["status"] == "censored"
        delta = None if early_cost is None or early["status"] == "censored" else late_cost - early_cost
        rankings[row["stage"]].append({
            "id": row["id"], "store": row["store"], "chain": row["chain"],
            "weighted_full_seconds": late_cost / 1000,
            "weighted_growth_seconds": None if delta is None else delta / 1000,
            "censored": censored, "full_lower_bound": full["status"] == "censored",
        })
    for group in rankings.values():
        group.sort(key=lambda item: (-(item["weighted_growth_seconds"] or 0), -item["weighted_full_seconds"],
                                     item["id"], item["store"], item["chain"]))
    return rankings


def cell_cost(cell):
    return (cell.get("lower_bound_ms") if cell["status"] == "censored"
            else cell.get("with_decode_ms") or cell.get("median_ms"))


def display(cell):
    elapsed = cell.get("median_ms")
    if cell["status"] == "censored":
        suffix = f">={cell['lower_bound_ms']:.1f} ({cell['censored_pass']})"
        return suffix if elapsed is None else f"{elapsed:.3f} / {suffix}"
    if elapsed is None:
        return cell["status"]
    decoded = cell.get("with_decode_ms")
    second = (f" / {decoded:.3f}" if decoded is not None else "")
    if cell["status"] == "decode_error":
        second = " / decode error"
    return f"{elapsed:.3f}" + second


def markdown(report):
    lines = [
        "# C1 capture and checkpoint cost profile", "",
        f"Campaign `{report['campaign_id']}`. SQLite {report['sqlite_version']}. "
        f"{report['repetitions']} samples per completed measurement. "
        f"Elapsed {report['elapsed_seconds']:.2f} s.", "",
        "Timings are milliseconds. A second value includes the indicated row decoding. "
        "A lower bound marks a timed-out SQL or decode pass. Growth compares full with 2h. "
        "Cutoffs after the recorded end reuse the end copy measurement.", "",
        "| Statement | Store / chain | 2h | 4h | 8h | End | Full | Full / 2h | Full EXPLAIN QUERY PLAN |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for row in report["statements"]:
        measurements = row["measurements"]
        plan = "<br>".join(part.replace("|", "\\|") for part in measurements["full"].get("plan", ()))
        cells = " | ".join(display(measurements[name]) for name in PREFIXES)
        growth = row["growth_factor"]
        store = " / ".join(filter(None, (row["store"], row["chain"])))
        lines.append(f"| `{row['id']}` | {store} | {cells} | "
                     f"{'—' if growth is None else f'{growth:.2f}'} | {plan} |")
    lines.extend(("", "## Incremental SQL on sealed stores", "",
                  "Pending and drain index probes use disposable feature and runtime databases. Tail probes "
                  "read up to 128 recent headers. The archive lacks enough information to replay "
                  "per-cycle retry eligibility, Python phases and reconciliation from these probes.", "",
                  "| Probe | 2h | 4h | 8h | End | Full | Full EXPLAIN QUERY PLAN |",
                  "| --- | ---: | ---: | ---: | ---: | ---: | --- |"))
    incremental = report["incremental_probes"]
    for label in sorted({label for probes in incremental.values() for label in probes}):
        cells = [incremental[name].get(label, {"status": "run_budget"}) for name in PREFIXES]
        plan = "<br>".join(part.replace("|", "\\|") for part in cells[-1].get("plan", ()))
        lines.append(f"| `{label}` | " + " | ".join(display(cell) for cell in cells) + f" | {plan} |")
    for group, rows in report["rankings"].items():
        lines.extend(("", f"## Ranked {group} SQL costs", "",
                      "Estimates multiply point-probe medians by measured task populations where a steady-state "
                      "call count is available. Cache and sample mix affect small differences. "
                      "A delta is a lower bound when the full probe timed out and the 2h probe completed.", "",
                      "| Statement | Store / chain | Full estimate (s) | Delta (s) |",
                      "| --- | --- | ---: | ---: |"))
        for row in rows[:12]:
            store = " / ".join(filter(None, (row["store"], row["chain"])))
            delta = row["weighted_growth_seconds"]
            elapsed = row["weighted_full_seconds"]
            bound = ">=" if row["full_lower_bound"] else ""
            lines.append(f"| `{row['id']}` | {store} | {bound}{elapsed:.4f} | "
                         f"{'—' if delta is None else f'{bound}{delta:.4f}'} |")
    lines.extend(("", "## Recorded per-hour timings", "",
                  "| Hour since contract | Metric | Samples | Median (s) | Total (s) | Max (s) |",
                  "| ---: | --- | ---: | ---: | ---: | ---: |"))
    for row in report["timeline"]["hourly"]:
        for metric, value in row.items():
            if metric != "hour":
                lines.append(f"| {row['hour']} | {metric} | {value['count']} | {value['median_seconds']:.3f} | "
                             f"{value['total_seconds']:.3f} | {value['max_seconds']:.3f} |")
    lines.extend(("", "## Recorded checkpoint stage growth", "",
                  "| Stage | Samples | First (s) | Last (s) | Delta (s) |",
                  "| --- | ---: | ---: | ---: | ---: |"))
    for row in report["timeline"]["recorded_checkpoint_stage_growth"]:
        lines.append(f"| {row['stage']} | {row['samples']} | {row['first_seconds']:.3f} | "
                     f"{row['last_seconds']:.3f} | {row['delta_seconds']:.3f} |")
    if report["warnings"]:
        lines.extend(("", "## Coverage notes", "", *(f"- {warning}" for warning in report["warnings"])))
    return "\n".join(lines) + "\n"


def atomic_write(out, name, content):
    with tempfile.NamedTemporaryFile(mode="w", dir=out, encoding="utf-8", newline="\n", delete=False) as f:
        f.write(content)
    path = Path(f.name)
    try:
        path.replace(out / name)
    finally:
        path.unlink(missing_ok=True)


def profile(data, campaign_id, out, repetitions=REPETITIONS):
    started = perf_counter()
    deadline = started + RUN_SECONDS
    data, out = safe_paths(data, out)
    if not data.is_dir():
        raise ValueError("data root must be an existing sealed shadow copy")
    campaign, stores = locate(data, campaign_id)
    contract = read_json(campaign / "contract.json")
    if contract.get("campaign_id") != campaign_id or contract.get("safety", {}).get("execution_enabled") is not False:
        raise ValueError("campaign contract is not a matching shadow contract")
    start, end, recorded = timeline(campaign, contract)
    contract["measurement_end_utc"] = stamp(end)
    settings = {}
    for chain in CHAINS:
        if path := stores.get(("capture", chain)):
            settings[chain] = read_json(path.parent / "process/start.json")
    templates = tuple(instruments(stores))
    out.mkdir(parents=True, exist_ok=True)
    results, populations, metadata_only, incremental = {}, {}, {}, {}
    warnings = list(recorded["warnings"])
    cuts = {name: min(start + timedelta(hours=int(name[:-1])), end) for name in PREFIXES[:3]}
    cuts.update(end=end, full=end)
    early = tuple(name for name in PREFIXES[:3] if cuts[name] < end)
    for name in ("full", *early, "end"):
        print(f"{name}: {stamp(cuts[name])}", flush=True)
        try:
            with tempfile.TemporaryDirectory(prefix=f"c1-{name}-", dir=out) as directory:
                results[name], populations[name], metadata_only[name], incremental[name] = probe_prefix(
                    stores, Path(directory), None if name == "full" else stamp(cuts[name]),
                    name == "end", deadline, repetitions, templates, settings, contract,
                )
        except (TimeoutError, sqlite3.OperationalError) as error:
            if not isinstance(error, TimeoutError) and str(error) != "interrupted":
                raise
            warnings.append(f"{name}: {error}")
            results[name], populations[name], metadata_only[name], incremental[name] = {}, {}, {}, {}
    for name in (item for item in PREFIXES[:3] if item not in early):
        results[name] = results["end"]
        populations[name] = populations["end"]
        metadata_only[name] = metadata_only["end"]
        incremental[name] = incremental["end"]
    rows = []
    for statement, key, chain in templates:
        cells = {}
        for name in PREFIXES:
            cell = results[name].get((statement.id, key, chain),
                                     {"status": "run_budget", "median_ms": None, "plan": []}).copy()
            count = multiplicity(statement, chain, populations[name])
            cost = cell_cost(cell)
            cell.update(calls_estimate=count, weighted_ms=None if count is None or cost is None else cost * count)
            cells[name] = cell
        first, full = cells["2h"], cells["full"]
        completed = first["status"] == full["status"] == "ok"
        growth = cell_cost(full) / cell_cost(first) if completed and cell_cost(first) else None
        rows.append({"id": statement.id, "stage": statement.stage, "store": key[0], "chain": chain,
                     "source": f"src/m3m3/{statement.source}:{statement.line}",
                     "function": statement.function, "sql": statement.sql.strip(),
                     "frequency": statement.frequency, "scaling": statement.scaling, "decode": statement.decode,
                     "measurements": cells, "growth_factor": growth})
    # Decodes and per-task multiplication are approximations. In particular,
    # summing independently estimated costs can double-count shared work.
    report = {
        "schema": "c1-cost-profile/v1", "campaign_id": campaign_id, "sqlite_version": sqlite3.sqlite_version,
        "elapsed_seconds": round(perf_counter() - started, 3), "repetitions": repetitions,
        "started_at_utc": stamp(start), "prefixes": {name: stamp(cuts[name]) for name in PREFIXES},
        "prefix_columns": PREFIXES, "task_counts": populations, "undated_prefix_tables": metadata_only,
        "timeline": recorded, "statements": rows, "rankings": rank(rows, "2h"), "warnings": warnings,
        "incremental_probes": {name: incremental[name] for name in PREFIXES},
    }
    atomic_write(out, "report.json", json.dumps(report, indent=2, allow_nan=False) + "\n")
    atomic_write(out, "report.md", markdown(report))
    print(f"Reports written to {out} in {report['elapsed_seconds']:.2f} s", flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--campaign-id", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        profile(args.data_root, args.campaign_id, args.out)
    except (OSError, ValueError, sqlite3.Error) as error:
        parser.exit(1, f"c1-cost: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
