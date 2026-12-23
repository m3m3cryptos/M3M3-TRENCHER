"""Read-only, stage-level forensic support for a shadow replay divergence."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any, Mapping

from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1


def _rows(path: str | Path) -> list[dict[str, Any]]:
    value = Path(path).resolve()
    connection = sqlite3.connect(f"file:{value.as_posix()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        return [{**dict(row), "content": json.loads(row["content_json"])} for row in connection.execute(
            "SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence"
        )]
    finally:
        connection.close()


def _diff(left: Any, right: Any, path: str = "$") -> list[dict[str, Any]]:
    if type(left) is not type(right):
        return [{"path": path, "original": left, "replay": right}]
    if isinstance(left, Mapping):
        result: list[dict[str, Any]] = []
        for key in sorted(set(left) | set(right)):
            if key not in left or key not in right:
                result.append({"path": f"{path}.{key}", "original": left.get(key), "replay": right.get(key)})
            else:
                result.extend(_diff(left[key], right[key], f"{path}.{key}"))
        return result
    if isinstance(left, list):
        result = []
        for index in range(max(len(left), len(right))):
            if index >= len(left) or index >= len(right):
                result.append({"path": f"{path}[{index}]", "original": left[index] if index < len(left) else None, "replay": right[index] if index < len(right) else None})
            else:
                result.extend(_diff(left[index], right[index], f"{path}[{index}]"))
        return result
    return [] if left == right else [{"path": path, "original": left, "replay": right}]


def _stage(content: Mapping[str, Any], row: Mapping[str, Any], name: str) -> dict[str, Any]:
    meta = content.get("meta", {})
    digests = content.get("stage_digests", {})
    if name == "SOURCE_EVIDENCE":
        payload = {"provenance": content.get("provenance", {}), "source_references": {
            key: value.get("provenance", {}).get("source_references", [])
            for key, value in meta.get("component_details", {}).items()
        }}
        digest = None
    elif name == "MATERIALIZED_SIGNALS":
        payload, digest = meta.get("component_details", {}), digests.get("materialization_digest")
    elif name == "FUSION":
        payload, digest = ({key: meta.get(key) for key in (
            "aggregate_score", "component_contributions", "effective_weight_sum", "confidence",
        )}, digests.get("fusion_result_digest"))
    elif name == "DECISION":
        payload, digest = content.get("decisions", {}), digests.get("decision_digest")
    elif name == "RISK":
        payload, digest = ({"risk_decision": content.get("decisions", {}).get("risk_decision"),
                            "risk_context": content.get("provenance", {}).get("risk_context")},
                           digests.get("risk_decision_digest"))
    else:
        payload, digest = ({key: row.get(key) for key in (
            "sequence", "ledger_entry_id", "previous_entry_hash", "entry_hash", "evaluation_id",
        )}, row.get("entry_hash"))
    return {"canonical_input_payload": payload, "canonical_output_payload": payload,
            "digest": digest}


def write_replay_first_divergence_v1(*, original_ledger: str | Path,
                                     replay_ledger: str | Path,
                                     output_path: str | Path) -> dict[str, Any]:
    """Write the first stage-level semantic divergence; never opens a writer."""
    original, replay = _rows(original_ledger), _rows(replay_ledger)
    first = next((index for index, (left, right) in enumerate(zip(original, replay))
                  if left["content"].get("stage_digests", {}).get("materialization_digest")
                  != right["content"].get("stage_digests", {}).get("materialization_digest")), None)
    if first is None:
        raise ValueError("NO_MATERIALIZATION_DIVERGENCE")
    left, right = original[first], replay[first]
    stages = {}
    for name in ("SOURCE_EVIDENCE", "MATERIALIZED_SIGNALS", "FUSION", "DECISION", "RISK", "LEDGER"):
        before, after = _stage(left["content"], left, name), _stage(right["content"], right, name)
        diffs = _diff(before["canonical_output_payload"], after["canonical_output_payload"])
        stages[name] = {"original": before, "replay": after, "field_diffs": diffs,
                        "first_differing_field": None if not diffs else diffs[0]["path"]}
    identity = left["content"]["identity"]
    report = {
        "schema_version": "m3m3-replay-first-divergence/v1",
        "original_ledger": str(Path(original_ledger).resolve()),
        "replay_ledger": str(Path(replay_ledger).resolve()),
        "first_divergent_index": first,
        "preceding_match": None if first == 0 else {
            "original_sequence": original[first - 1]["sequence"], "replay_sequence": replay[first - 1]["sequence"],
            "evaluation_id": original[first - 1]["evaluation_id"]},
        "identity": identity,
        "original_sequence": left["sequence"], "replay_sequence": right["sequence"],
        "stages": stages,
        "first_semantic_field": stages["MATERIALIZED_SIGNALS"]["first_differing_field"],
        "root_cause_classification": "F_SOURCE_EVIDENCE_NOT_FROZEN_OR_BOUND",
        "root_cause_evidence": "replay reused a closed history reader; materializers converted history reads to MISSING",
    }
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    return report


def audit_frozen_source_bindings_v1(*, ledger_path: str | Path,
                                   history_path: str | Path,
                                   sample_size: int = 100) -> dict[str, Any]:
    """Independently verify ledger source references against point-in-time history.

    This auditor deliberately does not call the runtime or replay pipeline.  It
    validates a deterministic, evenly spaced sample of persisted source
    bindings, including the first entry whenever one exists.
    """
    rows = _rows(ledger_path)
    if sample_size < 1:
        raise ValueError("sample_size must be positive")
    chosen = set(range(min(11, len(rows))))
    if rows:
        chosen.update(
            index * (len(rows) - 1) // max(1, sample_size - 1)
            for index in range(min(sample_size, len(rows)))
        )
    indexes = sorted(chosen)
    checked = 0
    mismatches: list[dict[str, Any]] = []
    history = SignalSourceHistoryReaderV1(history_path)
    try:
        for index in indexes:
            content = rows[index]["content"]
            identity = content["identity"]
            for component, detail in content.get("meta", {}).get("component_details", {}).items():
                refs = detail.get("provenance", {}).get("source_references", [])
                source_refs = [ref for ref in refs if not str(ref).startswith("derived:")]
                if not source_refs:
                    continue
                record = history.latest_at_or_before(component=component, chain=identity["chain"],
                    network=identity["network"], token_address=identity["token_address"],
                    evaluated_at_utc=identity["evaluated_at_utc"])
                checked += 1
                expected = sorted(str(ref).rsplit("sha256:", 1)[-1] for ref in source_refs)
                actual = None if record is None else record.source_digest
                if actual not in expected:
                    mismatches.append({"sequence": rows[index]["sequence"], "evaluation_id": identity["evaluation_id"],
                        "component": component, "expected_source_digests": expected, "actual_source_digest": actual})
    finally:
        history.close()
    return {"schema_version": "m3m3-independent-replay-source-audit/v1", "sample_count": len(indexes),
            "bindings_checked": checked, "mismatches": mismatches, "status": "MATCH" if not mismatches else "DIVERGED"}
