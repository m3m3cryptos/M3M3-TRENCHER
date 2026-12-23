"""Apply B7a mutations individually, run their witnesses, restore exact bytes.

Run only from a clean checkout. Logs live in a fresh system temporary directory.
This is a developer verification tool; it never opens campaign data.
"""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "src/m3m3/storage/shadow_decision_runtime_state_v1.py"
RUNTIME = ROOT / "src/m3m3/campaign/shadow_decision_runtime_v1.py"
TEST = "tests/unit/test_shadow_decision_admission_view_v1.py"


def replace_once(text, old, new):
    assert text.count(old) == 1, (old, text.count(old))
    return text.replace(old, new, 1)


def in_method(text, method, old, new):
    start = text.index(f"    def {method}(")
    end = text.find("\n    def ", start + 1)
    if end == -1:
        end = len(text)
    return text[:start] + replace_once(text[start:end], old, new) + text[end:]


def main():
    subprocess.run(["git", "diff", "--exit-code"], cwd=ROOT, check=True)
    assert not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT).strip()
    logs = Path(tempfile.mkdtemp(prefix="b7a-mutations-"))
    print(f"Logs: {logs}", flush=True)
    originals = {p: p.read_bytes() for p in (STATE, RUNTIME)}
    mutations = [
        ("M1", STATE, lambda s: replace_once(s,
            "return counts.get(token, 0) >= self.runtime_policy.max_pending_per_token",
            "return counts.get(token, 0) > self.runtime_policy.max_pending_per_token"),
         "test_token_full_does_not_admit_26th"),
        ("M2", STATE, lambda s: in_method(s, "admit_waiting",
            "if active_global >= self.runtime_policy.max_pending_global:",
            "if active_global > self.runtime_policy.max_pending_global:"),
         "test_global_full_does_not_admit_1001st"),
        ("M3", STATE, lambda s: in_method(in_method(s, "fail",
            "            self._offer_waiting_head(token)\n", ""), "link_ledger",
            "            self._offer_waiting_head(token)\n", ""),
         "test_head_reactivated_at_original_priority_on_failure"),
        ("M4", STATE, lambda s: in_method(s, "_build_waiting_view",
            "ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind,t.trigger_id",
            "ORDER BY t.evaluated_at_utc,t.durable_order,t.trigger_kind"),
         "test_final_trigger_id_tiebreak_preserved"),
        ("M5", STATE, lambda s: in_method(s, "rebalance_canonical_drain_admission",
            "        self.invalidate_waiting_view()\n", ""),
         "test_rebalance_invalidates_preexisting_view"),
        ("M6", STATE, lambda s: in_method(s, "admit_trigger",
            "                self.invalidate_waiting_view()\n", ""),
         "test_new_trigger_invalidates_preexisting_view"),
        ("M7", STATE, lambda s: in_method(s, "admit_waiting",
            "if changed != 1:", "if False:"),
         "test_zero_row_update_rolls_back_whole_refill_and_invalidates"),
        ("M8", RUNTIME, lambda s: in_method(s, "process_cycle",
            "batch_admission_refill: bool = False,", "batch_admission_refill: bool = True,"),
         "test_t3_t4_crash_on_second_item_then_new_arrivals"),
        ("M9", RUNTIME, lambda s: in_method(s, "process_cycle",
            "        self.state.invalidate_waiting_view()\n", ""),
         "test_each_process_cycle_rebuilds_view_once"),
        ("M10", STATE, lambda s: in_method(s, "prepare_ledger",
            '            if row["admission_state"] != "ADMITTED":\n'
            "                self.invalidate_waiting_view()\n", ""),
         "test_waiting_view_refill_after_removing_head[prepare_ledger]"),
        ("M11", STATE, lambda s: in_method(s, "fail",
            '        if changed and row is not None and row["admission_state"] == "WAITING":\n'
            "            self.invalidate_waiting_view()\n", ""),
         "test_waiting_view_refill_after_removing_head[fail]"),
        ("M12", STATE, lambda s: in_method(s, "prepare_ledger",
            'if row["admission_state"] != "ADMITTED":', 'if row["state"] == "FAILED":'),
         "test_waiting_view_refill_after_removing_head[prepare_ledger]"),
        ("P1", STATE, lambda s: in_method(in_method(s, "prepare_ledger",
            "            was_active = (\n"
            '                row["admission_state"] == "ADMITTED" and row["state"] not in _TERMINAL\n'
            "            )\n", '            was_failed = row["state"] == "FAILED"\n'),
            "prepare_ledger", "if not was_active:", "if was_failed:"),
         "test_prepare_and_link_waiting_item_matches_rebuilt_counts"),
        ("P2", STATE, lambda s: in_method(s, "prepare_ledger",
            "if not was_active:", "if True:"),
         "test_prepare_admitted_item_preserves_active_counts"),
        ("P3", STATE, lambda s: in_method(s, "prepare_ledger",
            "            self._active_by_token[token] = self._active_by_token.get(token, 0) + 1\n",
            ""),
         "test_prepare_failed_item_restores_active_counts"),
    ]
    results = []
    for name, path, mutate, witness in mutations:
        command = [sys.executable, "-m", "pytest", f"{TEST}::{witness}", "-q",
                   "-p", "no:cacheprovider"]
        try:
            original = originals[path].decode("utf-8").replace("\r\n", "\n")
            path.write_bytes(mutate(original).encode("utf-8"))
            # Different timestamps and empty bytecode caches prevent reuse of
            # an unmutated module even for edits with unchanged source length.
            for parent in (STATE.parent, RUNTIME.parent):
                for pyc in (parent / "__pycache__").glob("shadow_decision_runtime*v1*.pyc"):
                    pyc.unlink()
            result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
            output = result.stdout + result.stderr
            (logs / f"{name}.txt").write_text(output, encoding="utf-8")
            assert result.returncode == 1 and "FAILED " in output, (name, output)
            summary = next(line for line in reversed(output.splitlines()) if "failed" in line)
            results.append(dict(mutation=name, command=command, exit_code=result.returncode,
                                witness=witness, summary=summary))
            print(f"{name}: {summary}", flush=True)
        finally:
            for target, contents in originals.items():
                target.write_bytes(contents)
            for parent in (STATE.parent, RUNTIME.parent):
                for pyc in (parent / "__pycache__").glob("shadow_decision_runtime*v1*.pyc"):
                    pyc.unlink()
            subprocess.run(["git", "diff", "--exit-code"], cwd=ROOT, check=True)
            assert not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT).strip()
    (logs / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("B7A_MUTATIONS=" + json.dumps(results), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
