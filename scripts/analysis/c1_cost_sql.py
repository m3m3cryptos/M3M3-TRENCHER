"""Baseline SQL inventory for shadow capture and checkpoint profiling."""
from __future__ import annotations

import ast
from dataclasses import dataclass
from functools import lru_cache
from importlib import import_module
from pathlib import Path
import sqlite3


SRC = Path(__file__).resolve().parents[2] / "src" / "m3m3"
CAPTURE = "storage/prospective_evidence_v1.py"
OUTCOME = "storage/outcome_observation_v1.py"
LEDGER = "storage/shadow_decision_ledger_v1.py"
MARKET = "decision/outcome_observation_v1.py"
MANAGER = "campaign/prospective_calibration_campaign_v1.py"
FEATURE = "storage/feature_evidence_v1.py"

@dataclass(frozen=True)
class Statement:
    id: str
    stage: str
    database: str
    source: str
    function: str
    line: int
    sql: str
    frequency: str
    scaling: str
    binds: str = ""
    decode: str = ""


@lru_cache
def parsed_source(source):
    return ast.parse((SRC / source).read_text(encoding="utf-8-sig"))


@lru_cache
def source_calls(source, function):
    tree = parsed_source(source)
    name = function.split(".")[-1]
    scope = [node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)
             and node.name == name]
    if "." in function:
        cls = function.split(".")[0]
        scope = [node for parent in tree.body if isinstance(parent, ast.ClassDef)
                 and parent.name == cls for node in parent.body
                 if isinstance(node, ast.FunctionDef) and node.name == name]
    if len(scope) != 1:
        raise ValueError(f"Ambiguous or missing source: {source}:{function}")
    return sorted(
        (node for node in ast.walk(scope[0]) if isinstance(node, ast.Call)
         and isinstance(node.func, ast.Attribute)
         and node.func.attr in {"execute", "executemany", "_list"} and node.args),
        key=lambda node: node.lineno,
    )


def inventory():
    from m3m3.storage.feature_evidence_v1 import UNRESOLVED_PENDING_SQL
    from m3m3.storage.fused_v1 import FUSED_AVAILABLE_SQL, FUSED_PRICE_TIME_SQL

    rows = []
    call_cache = {}

    def add(label, stage, db, source, function, frequency, scaling, *, variants=None):
        key = (source, function)
        if key not in call_cache:
            call_cache[key] = source_calls(*key)
        for pos, call in enumerate(call_cache[key], 1):
            details = (variants or {}).get(pos, ({},))
            for detail in details:
                sql = detail.get("sql")
                if sql is None:
                    sql = constant_sql(call.args[0])
                suffix = detail.get("suffix", f".{pos}" if len(call_cache[key]) > 1 else "")
                rows.append(Statement(
                    label + suffix, stage, db, source, function, call.lineno, sql,
                    detail.get("frequency", frequency), detail.get("scaling", scaling),
                    detail.get("binds", ""), detail.get("decode", ""),
                ))

    def capture(label, fn, frequency, scaling, **kw):
        add(label, "capture", "capture", CAPTURE, fn, frequency, scaling, **kw)

    def outcome(label, fn, frequency, scaling, **kw):
        add(label, "capture", "outcomes", OUTCOME, fn, frequency, scaling, **kw)

    capture("capture.cycle", "next_cycle", "once per cycle", "singleton")
    capture("capture.meta", "_meta", "cycle/cursor reads; per discovered decision; ready rotation", "singleton")
    add("capture.discover_page", "capture", "ledger", LEDGER, "entries_page_after",
        "once per cycle", "bounded ledger sequence page", variants={1: ({"binds": "ledger_page"},)})
    capture("capture.capacity", "scheduler_pending_count", "per discovered decision",
            "active states, worst case all tasks")
    capture("capture.discover_write", "discover_entry", "per decision transaction; insert/read/transition per horizon",
            "point write or transaction")
    task_lists = (
        ("reconcile", "?,?,?,?,?", "reconcile_states", "reconcilable states; includes all OUTCOME_RECORDED"),
        ("waiting", "?,?,?", "waiting_states", "waiting states, worst case all tasks"),
        ("missing", "?", "missing_state", "all MISSING_INPUT tasks"),
        ("sufficiency", "", "", "O(total tasks)"),
    )
    capture("capture.tasks", "tasks", "once per cycle", "", variants={1: tuple({
        "sql": "SELECT * FROM prospective_capture_task_v1"
               + (f" WHERE state IN ({marks})" if marks else "")
               + " ORDER BY ledger_sequence,horizon_seconds,task_id",
        "suffix": "." + suffix, "binds": binds, "scaling": scaling, "decode": "capture_task",
    } for suffix, marks, binds, scaling in task_lists)})
    outcome("capture.outcome_schedule", "schedule", "per reconciled candidate, late requeue or ready task",
            "point insert-or-ignore and lookup")
    outcome("capture.outcome_latest", "latest_for_task", "per reconciled candidate or ready task", "point join",
            variants={1: ({"decode": "outcome"},)})
    market_points = "FusedMarketEvidenceReaderV1._points"
    call = source_calls(MARKET, market_points)[0]
    expressions = {"placeholders": "{marks}", "FUSED_PRICE_TIME_SQL": FUSED_PRICE_TIME_SQL,
                   "FUSED_AVAILABLE_SQL": FUSED_AVAILABLE_SQL}
    template = "".join(v.value if isinstance(v, ast.Constant) else expressions[v.value.id]
                       for v in call.args[0].values)
    for name in ("point", "series"):
        variants = []
        for chain, marks in (("solana", "?,?,?,?"), ("robinhood", "?,?,?")):
            for sample in (("missing_ref", "missing_target", "waiting_ref", "waiting_target", "ready_ref", "ready_target")
                           if name == "point" else ("ready_series",)):
                variants.append({"sql": template.format(marks=marks), "binds": f"{chain}:{sample}",
                                 "suffix": f".{chain}.{sample}", "decode": "fused"})
        add("capture." + name, "capture", "market", MARKET, market_points,
            "once per task for each eligible bound; also observe/replay" if name == "point"
            else "per observable outcome with both points; observe/replay",
            "token history; julianday prevents raw timestamp range seek", variants={1: tuple(variants)})
    capture("capture.set_state", "set_state", "per waiting task (transaction/read even for no-op); changed/ready/late writes",
            "point lookup/write or transaction")
    outcome("capture.late_write", "requeue_missing", "per missing task with both points newly available", "point write")
    capture("capture.ready", "ready_tasks", "once per cycle", "all OBSERVABLE tasks before Python limit")
    add("capture.ready_ledger", "capture", "ledger", LEDGER, "get_by_entry_id",
        "per ready task", "point lookup")
    outcome("capture.attempt", "start_attempt", "per ready task", "point write")
    outcome("capture.record", "record", "per ready task", "point lookup/write or transaction")
    capture("capture.rotate_token", "note_scheduled_token", "per processed task", "singleton write")
    capture("capture.warning", "emit_warning", "per eligible warning; insert on cooldown expiry",
            "warning history for code or point insert")
    capture("capture.state_stats", "stats", "once per cycle", "O(total tasks) or all due matching tasks")
    capture("capture.pending", "pending_count", "once per cycle", "matching states, worst case all tasks")
    capture("capture.dataset_builds", "dataset_builds", "once per cycle", "O(total dataset builds)")
    outcome("capture.outcome_stats", "stats", "once per cycle", "O(total tasks/observations)")
    outcome("capture.observations", "_list", "once per cycle for sufficiency; again if dataset builds enabled",
            "O(total observations)", variants={1: ({"sql": "SELECT * FROM outcome_observation_v1 ORDER BY sequence",
                                                    "decode": "outcome"},)})
    capture("capture.warning_history", "telemetry", "once per baseline cycle", "O(total cycles)",
            variants={1: ({"suffix": ""},), 2: ()})
    capture("capture.telemetry", "append_telemetry", "once per cycle", "point lookup/write")
    capture("capture.last_dataset", "last_dataset_build_at_utc", "conditional, dataset interval enabled", "rowid tail")
    capture("capture.register_dataset", "register_dataset_build", "conditional, completed dataset build",
            "point/transaction or all matching OUTCOME_RECORDED tasks")

    def audit(label, fn, db, scaling, *, frequency="once per checkpoint", **kw):
        add("checkpoint." + label, "checkpoint", db, MANAGER, fn, frequency, scaling, **kw)

    for name, db, table, where in (
        ("market", "market", "fused_v1_snapshots", ""),
        ("finals", "feature", "feature_evidence_snapshot_v1", "WHERE availability<>'PENDING'"),
        ("ledger", "ledger", "shadow_decision_ledger_v1", ""),
        ("triggers", "bridge", "decision_intake_trigger_v1", ""),
    ):
        audit("count_" + name, "_table_count", db, "index page count" if not where else "O(total snapshots)",
              frequency="once per checkpoint; also manager cycle tail" if where else "once per checkpoint per store",
              variants={1: ({"sql": f'SELECT COUNT(*) FROM "{table}" {where}'.strip()},)})
    add("checkpoint.unresolved_pending", "checkpoint", "feature", FEATURE, "unresolved_pending_count_v1",
        "full audit or missing cached count", "O(total snapshots) outer scan with correlated final lookup per PENDING row",
        variants={1: (), 2: (), 3: ({"sql": UNRESOLVED_PENDING_SQL, "suffix": ""},)})
    audit("duplicate_finals", "_duplicate_final_snapshots", "feature", "O(total snapshots)")
    audit("duplicate_ledger", "_duplicate_count", "ledger", "O(total ledger entries)",
          variants={1: ({"sql": "SELECT COALESCE(SUM(count-1),0) FROM (SELECT COUNT(*) count "
                                 "FROM shadow_decision_ledger_v1 GROUP BY evaluation_id HAVING COUNT(*)>1)"},)})
    for name, fn, db, scaling, decode in (
        ("coverage", "_component_coverage", "feature", "O(total snapshots)", ""),
        ("providers", "_latest_provider_health", "feature", "O(total provider updates)", "payload"),
        ("temporal", "_temporal_audit", "feature", "O(total snapshots)", "temporal"),
        ("signal", "_signal_health", "ledger", "O(total ledger entries)", "signal"),
        ("market_health", "_market_health", "market", "O(total market snapshots)", "market_health"),
        ("safe_finals", "_missing_acquisition_history", "feature", "O(total snapshots)", "payload"),
    ):
        variants = {1: ({"decode": decode},)}
        if name in ("temporal", "market_health"):
            variants = {
                1: ({"decode": decode, "suffix": ""},),
                2: ({"decode": decode, "suffix": ".tail", "binds": "rowid_tail",
                     "scaling": "new rows since the previous live scan", "frequency": "bounded live checkpoint"},),
            }
        audit(name, fn, db, scaling, variants=variants,
              frequency="once per checkpoint and per drain round" if name == "safe_finals" else "once per checkpoint per store")
    audit("outcomes", "_outcome_health", "outcomes", "O(total observations) or index page count")
    for db, table, col, where in (
        ("acquired_history", "signal_source_history_v1", "source_identity", ""),
        ("acquired_history", "signal_source_history_v1", "record_id", "WHERE chain=?"),
        ("intake_history", "signal_source_history_v1", "record_id", ""),
        ("bridge", "decision_intake_trigger_v1", "trigger_id", ""),
        ("runtime", "shadow_decision_trigger_v1", "trigger_id", ""),
        ("runtime", "shadow_decision_runtime_item_v1", "evaluation_id", "WHERE state='LEDGER_COMMITTED'"),
        ("ledger", "shadow_decision_ledger_v1", "evaluation_id", ""),
        ("ledger", "shadow_decision_ledger_v1", "ledger_entry_id", ""),
        ("outcomes", "outcome_observation_v1", "ledger_entry_id", ""),
    ):
        audit(f"identity.{db}.{col}", "_column_values", db, "O(total rows) or all matching IDs",
              frequency="once per store per checkpoint and per drain round",
              variants={1: ({"sql": f'SELECT "{col}" FROM "{table}" {where}'.strip(),
                             "binds": "chain" if where == "WHERE chain=?" else ""},)})
    audit("connection", "_readonly", "all", "constant", frequency="per checkpoint SQL reader open")
    audit("sqlite_integrity", "_sqlite_integrity", "all", "PRAGMA checks traverse database pages; see plan",
          frequency="once per selected database", variants={
              1: (), 2: ({"suffix": ".1"},), 3: ({"suffix": ".2"},), 4: ({"suffix": ".3"},),
          })
    add("checkpoint.feature_plans", "checkpoint", "feature", FEATURE, "plan_count",
        "once per checkpoint full refresh", "index page count")
    add("checkpoint.feature_replay_plans", "checkpoint", "feature", FEATURE, "plans",
        "once per checkpoint full refresh", "O(total acquisition plans)",
        variants={1: ({"decode": "plan"},)})
    add("checkpoint.feature_replay", "checkpoint", "feature", FEATURE, "snapshots",
        "once per checkpoint full refresh", "O(total snapshots)",
        variants={1: ({"sql": "SELECT payload_json FROM feature_evidence_snapshot_v1 ORDER BY evaluated_at_utc,snapshot_id",
                       "decode": "feature"},)})
    add("checkpoint.feature_summary", "checkpoint", "feature", FEATURE, "summary_light",
        "once per checkpoint full refresh; also manager cycle", "O(total snapshots/provider updates)")
    from_drain(add, rows.append)
    return tuple(rows)


def constant_sql(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return constant_sql(node.left) + constant_sql(node.right)
    raise ValueError(f"Explicit SQL expansion required at line {node.lineno}: {ast.unparse(node)}")


def from_drain(add, append):
    """Add the bridge, runtime and rolling replay statements."""
    from m3m3.storage.fused_v1 import FUSED_AVAILABLE_SQL
    from m3m3.storage.shadow_decision_runtime_state_v1 import LEDGER_PENDING_ITEMS_SQL

    bridge = "storage/decision_intake_bridge_state_v1.py"
    runtime = "storage/shadow_decision_runtime_state_v1.py"
    intake = "campaign/durable_decision_intake_bridge_v1.py"
    evaluator = "campaign/shadow_decision_runtime_v1.py"
    history = "storage/signal_source_history_v1.py"

    def block(source, db, stage, group, entries):
        for entry in entries:
            fn, frequency, scaling, *overrides = entry
            add(f"{group}.{fn}", stage, db, source, fn, frequency, scaling,
                variants=overrides[0] if overrides else None)

    def schema_statements(source):
        module = import_module("m3m3." + source.removesuffix(".py").replace("/", "."))
        statement = []
        for line in module.SCHEMA_SQL.splitlines():
            statement.append(line)
            sql = "\n".join(statement).strip()
            if sql and sqlite3.complete_statement(sql):
                yield sql
                statement.clear()

    once = "once per pass per chain"
    conditional = "conditional per pass per chain"
    per_candidate = "per selected candidate (bounded writes)"
    per_item = "per attempted evaluation or admission (bounded batch)"
    point = "point operation or transaction"
    scans = "O(total rows) or all matching rows; see plan for each SQL"
    meta = "singleton or small metadata table"

    block(bridge, "bridge", "drain", "drain.bridge", (
        ("_prefixed_counters", once, meta), ("processed_row_ids", conditional, scans),
        ("watermark", once, point), ("mark_bootstrap_complete", conditional, point),
        ("record_source", per_candidate, point), ("snapshot_baseline", per_candidate, point),
        ("iter_trigger_json", "on compatibility export per chain", "O(total triggers)"),
        ("iter_risk_records", "on compatibility export per chain", scans, {1: tuple({
            "suffix": "." + label, "sql": "SELECT context_id,trigger_id,chain,network,token_address,"
                    "available_at_utc,complete,missing_fields_json,payload_json FROM decision_intake_risk_context_v1"
                    f" WHERE complete={flag} ORDER BY available_at_utc,context_id",
        } for label, flag in (("complete", 1), ("incomplete", 0)))}),
        ("export_counts", once, meta), ("report_aggregates", "on compatibility report", scans),
        ("recent_telemetry_backlogs", once, "bounded telemetry tail"),
        ("next_cycle", once, meta), ("last_source", once, meta), ("set_last_source", conditional, meta),
        ("watermarks", once, meta), ("stats", once, meta), ("append_telemetry", once, point),
        ("append_warning", conditional, point), ("latest_warning_cycle", conditional, "warning lookup"),
        ("_close_publication_frontier", once, "singleton and frontier membership work; scales with prefix"),
    ))

    def fsql(source, fn, pos, replacements):
        template = source_calls(source, fn)[pos - 1].args[0]
        parts = iter(replacements)
        return "".join(part.value if isinstance(part, ast.Constant) else next(parts) for part in template.values)

    def chunks(source, fn, pos, column, widths=(1, 500)):
        return {pos: tuple({"suffix": f".{pos}.n{width}", "binds": f"chunk:{column}",
                            "sql": fsql(source, fn, pos, (",".join("?" * width),))}
                           for width in widths)}

    for db, table, cls in (("market", "fused_v1_snapshots", "_FusedPendingIndexV1"),
                           ("acquired_history", "signal_source_history_v1", "_HistoryPendingIndexV1")):
        block(intake, db, "drain", f"drain.bridge.{db}", (
            ("_PendingIndexV1.refresh", once, "rowid head", {1: ({
                "sql": f"SELECT MAX(rowid) FROM {table}",
            },)}),
            (f"{cls}._light_rows", once, "new rowid range since bridge watermark",
             {1: ({"binds": "rowid_tail"},)}),
            (f"{cls}._fetch_rows", "per selected bounded rowid batch", "rowid point batch",
             chunks(intake, f"{cls}._fetch_rows", 1, "rowid")),
        ))
    block(intake, "market", "drain", "drain.bridge.market", (
        ("_latest_fused_at_or_before", per_candidate, "per-token bounded time lookup; may sort hits",
         {1: tuple({"suffix": f".{chain}", "binds": f"bridge_fused:{chain}",
                    "sql": fsql(intake, "_latest_fused_at_or_before", 1, (",".join("?" * n), FUSED_AVAILABLE_SQL))}
                   for chain, n in (("solana", 2), ("robinhood", 2)))}),
    ))
    block(intake, "intake_history", "drain", "drain.bridge.history", (
        ("write_report", "on compatibility report", "index page count"),
    ))
    history_selection = {1: tuple(
        {"sql": fsql(history, "latest_at_or_before", 1, (cut, snapshot, order)), "suffix": suffix}
        for cut, snapshot, order, suffix in (
            ("", "", "COALESCE(observed_at_utc,'') DESC,record_id DESC", ""),
            ("AND rowid<=?", "", "rowid DESC", ".cut"),
            ("AND rowid<=?", "AND source_name='canonical_fused_snapshot' AND source_identity=?",
             "rowid DESC", ".snapshot"),
        )
    )}
    block(history, "intake_history", "drain", "drain.history", (
        ("append", "per selected candidate history write", point),
        ("has_any_at_or_before", per_candidate, "per-token source history"),
        ("latest_at_or_before", per_item, "per-token/component source history", history_selection),
        ("point_in_time_rejections", per_item, "per-token/component source history"),
    ))
    block(evaluator, "bridge", "drain", "drain.runtime_source", (
        ("read_consistent_snapshot", once, "transaction/schema reads plus O(total triggers/frontier members)",
         {7: ({"decode": "trigger"},)}),
        ("_load_payload", per_item, point),
    ))
    block(runtime, "runtime", "drain", "drain.runtime", (
        ("_build_waiting_view", "at most once per invalidated or rebalanced waiting view", "all WAITING items"),
        ("get_item", per_item, point), ("get_trigger", per_item, point), ("_mark_scheduled", per_item, point),
        ("admit_trigger", "per newly visible trigger", point), ("admit_waiting", "per pass and after each attempted item", point),
        ("rebalance_canonical_drain_admission", conditional, scans),
        ("canonical_prefix_waits_for_admission", conditional, "publication head / prefix"),
        ("ready_items", "noncanonical runtime pass", "all ready candidates before Python limit"),
        ("closed_ready_items", once, "canonical frontier scan; bounded returned candidates"),
        ("start_attempt", per_item, point),
        ("checkpoint", "up to four durable stages per attempted item", point, {2: tuple({
            "sql": f"UPDATE shadow_decision_runtime_item_v1 SET state=?,updated_at_utc=?,{columns} WHERE evaluation_id=?",
            "suffix": "." + name,
        } for name, columns in (("materialization", "materialization_digest=?"), ("fusion", "fusion_digest=?"),
                                ("decision", "decision_digest=?,decision_json=?"), ("risk", "risk_digest=?")))}),
        ("prepare_ledger", per_item, point), ("reconciled_ledger_sequence", conditional, meta),
        ("set_reconciled_ledger_sequence", once, meta),
        ("known_trigger_ids", once, "O(total triggers)"),
        ("ledger_pending_items", once, "all LEDGER_PENDING items", {1: ({"sql": LEDGER_PENDING_ITEMS_SQL},)}),
        ("prepared_content", "per recovered pending item", point), ("link_ledger", per_item, point),
        ("defer", "per retryable evaluation failure", point), ("fail", "per terminal evaluation failure", point),
        ("next_cycle", once, meta), ("current_cycle", conditional, meta),
        ("stats", once, scans, {4: (), 5: ()}),
        ("token_queue_summary", once, scans), ("compact_stats", "rolling replay or final drain pass", scans),
        ("pending_count", once, "all pending rows or full index scan"),
        ("append_telemetry", once, point), ("append_warning", conditional, point),
        ("_record_frontier_lifecycle", once, point),
        ("validate_frontier_readiness", once, "bounded ID batches, cumulative frontier membership", chunks(
            runtime, "validate_frontier_readiness", 1, "trigger_id")),
        ("close_ready_publication_frontier", once, "bounded ID batches plus cumulative frontier membership", chunks(
            runtime, "close_ready_publication_frontier", 2, "trigger_id")),
        ("committed_entries_for_triggers", per_item, "bounded causal trigger ID batches", chunks(
            runtime, "committed_entries_for_triggers", 1, "trigger_id")),
    ))
    block(LEDGER, "ledger", "drain", "drain.ledger", (
        ("latest_for_token_at_or_before", per_item, "token/time range with order consistent with index",
         {1: tuple({"suffix": "." + suffix, "sql":
                    "SELECT * FROM shadow_decision_ledger_v1 WHERE chain=? AND network=? AND token_address=? "
                    "AND evaluated_at_utc<=?" + exclusion + " ORDER BY evaluated_at_utc DESC,sequence DESC LIMIT 1"}
                   for suffix, exclusion in (("all", ""), ("exclude", " AND evaluation_id<>?")))}),
        ("metrics", once, "O(total ledger entries)"),
        ("duplicated_evaluation_id", "conditional recovery", "O(total ledger) if no duplicate"),
        ("entries_after", "conditional recovery and once per rolling replay snapshot", "ledger tail; Python applies segment limit",
         {1: ({"binds": "ledger_tail", "decode": "ledger"},)}),
        ("append", per_item, point), ("verify_appended", once, "verified sequence anchor lookup"),
        ("_verify_from", once, "ledger suffix and head"),
        ("_verified_anchor", once, meta), ("_record_verified", once, meta),
        ("get_by_entry_id", "per prior causal ledger link", point),
        ("entries_total", once, "index page count"),
        ("list_by_evaluation_id", "conditional recovery", point),
    ))
    block(runtime, "runtime", "checkpoint", "checkpoint.rolling_snapshot", (
        ("get_item", "per entry in rolling replay segment", point),
    ))
    block(history, "intake_history", "checkpoint", "checkpoint.rolling_snapshot", (
        ("latest_at_or_before", "per component per trigger in rolling replay segment", "history component/time lookup",
         history_selection),
    ))
    block(evaluator, "bridge", "checkpoint", "checkpoint.rolling_snapshot", (
        ("_load_payload", "per trigger in rolling replay segment", point),
    ))
    block(MANAGER, "ledger", "checkpoint", "checkpoint.rolling_workspace", (
        ("_rolling_record", "once per rolling workspace per checkpoint", "index page count and ledger tail"),
    ))
    block(runtime, "runtime", "checkpoint", "checkpoint.rolling_runtime", (
        ("all_triggers", "twice per rolling replay segment", "O(total replay triggers)",
         {1: ({"decode": "trigger"},)}),
        ("publication_frontier", "once per rolling replay segment", "singleton plus all closed frontier members"),
        ("_rebuild_active_counts", "on rolling workspace open", "replay active state and trigger keys"),
        ("__init__", "on rolling workspace open", "replay startup; full integrity check on unsealed restart",
         {2: ({"sql": "PRAGMA journal_mode=WAL"},),
          3: ({"sql": "PRAGMA synchronous=NORMAL"},),
          6: (),  # Historical column migration, executed only on legacy schemas.
          10: ({"frequency": "conditional, unsealed rolling workspace open"},),
          }),
    ))
    block(LEDGER, "ledger", "checkpoint", "checkpoint.rolling_ledger", (
        ("ShadowDecisionLedgerStoreV1.__init__", "per rolling workspace open", "connection settings and singleton",
         {2: ({"sql": "PRAGMA journal_mode=WAL"},), 3: ({"sql": "PRAGMA synchronous=NORMAL"},)}),
    ))
    add("checkpoint.rolling_runtime.close", "checkpoint", "runtime", "storage/sqlite_clean_close_marker_v1.py",
        "checkpoint_truncate_ok", "on successful rolling workspace close", "WAL pages pending flush",
        variants={1: ({"sql": "PRAGMA busy_timeout=2000", "scaling": "connection setting"},)})
    for source, db, fn in (
        (runtime, "runtime", "ShadowDecisionRuntimeStateStoreV1.__init__"),
        (LEDGER, "ledger", "ShadowDecisionLedgerStoreV1.__init__"),
    ):
        call = next(node for node in ast.walk(parsed_source(source)) if isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute) and node.func.attr == "executescript")
        for pos, sql in enumerate(schema_statements(source), 1):
            append(Statement(f"checkpoint.rolling_schema.{db}.{pos}", "checkpoint", db,
                             source, fn, call.lineno, sql, "per rolling workspace open",
                             "schema check or setup for a new workspace"))
    block("dev_reputation/memory_store_v1.py", "developer", "checkpoint", "checkpoint.developer_counts", (
        ("counts", "once per checkpoint refresh; also manager cycle", "index page count",
         {1: tuple({"suffix": "." + table, "sql": f"SELECT COUNT(*) FROM {table}"}
                   for table in ("tokens", "dev_entities", "dev_tokens"))}),
    ))
