from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import time

import pytest

from tests.fakes_capture_worker_v1 import FakeCaptureWorkerV1
import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CHAINS,
    CampaignPathsV1,
    CampaignPolicyV1,
    ProspectiveCalibrationCampaignV1,
    create_campaign_v1,
)


SOURCE_CAMPAIGN_ID = os.environ.get("M3M3_REAL_CORPUS_CAMPAIGN", "sample-campaign")


def _copy_real_corpus(source: CampaignPathsV1, destination: CampaignPathsV1) -> None:
    for source_root, destination_root in zip(
        source.data_roots(), destination.data_roots(), strict=True,
    ):
        if not source_root.is_dir():
            raise AssertionError(f"missing real-corpus root: {source_root}")
        destination_root.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source_root, destination_root)


def _remove_lab_corpus(paths: CampaignPathsV1) -> None:
    allowed = (paths.repository_root / "data" / "shadow").resolve()
    targets = (*paths.data_roots(), paths.readiness_root, paths.root)
    for target in sorted(targets, key=lambda value: len(value.parts), reverse=True):
        resolved = target.resolve()
        if allowed not in resolved.parents or "finalization-budget-lab" not in resolved.name:
            raise AssertionError(f"unsafe lab cleanup target: {resolved}")
        if resolved.exists():
            shutil.rmtree(resolved)


def _open_quiescent_pipeline(campaign: ProspectiveCalibrationCampaignV1) -> None:
    class QuiescentCapture:
        def cycle(self, *, boundary_utc: str, force_dataset: bool = False) -> dict:
            return {"boundary_utc": boundary_utc, "status": "QUIESCENT_COPY"}

        def close(self, *, clean_shutdown: bool, verify_sources: bool) -> None:
            assert verify_sources is True

    for chain in CHAINS:
        sources = campaign_module.DurableDecisionIntakeSourcePathsV1(
            fused_snapshots=campaign.paths.market_db,
            source_history=campaign.paths.feature_root / "source-history.sqlite3",
        )
        campaign.bridges[chain] = campaign_module.DurableDecisionIntakeBridgeV1(
            root=campaign.paths.intake_root(chain), sources=sources,
            chain=chain, network="mainnet",
            policy=campaign_module.DurableDecisionIntakePolicyV1(
                trigger_every_snapshot=True,
            ),
            risk_seed=campaign_module.ShadowRiskSeedV1(),
            code_head=campaign.contract["code_head"],
        )
        reader = campaign_module.SignalSourceHistoryReaderV1(
            campaign.bridges[chain].paths.history_db
        )
        runtime = campaign_module.ShadowDecisionRuntimeV1(
            root=campaign.paths.runtime_root(chain),
            config=campaign._runtime_config(chain, reader),
            trigger_source=campaign_module._JsonlTriggerSourceV1(
                campaign.bridges[chain].paths.trigger_jsonl
            ),
            code_head=campaign.contract["code_head"],
        )
        campaign.history_readers[chain] = reader
        campaign.runtimes[chain] = runtime
        campaign.capture_workers[chain] = FakeCaptureWorkerV1(QuiescentCapture())


@pytest.mark.skipif(
    os.getenv("M3M3_RUN_REAL_FINALIZATION_BUDGET_LAB") != "1",
    reason="explicit immutable real-corpus finalization lab",
)
def test_failed_endurance_corpus_full_finalization_three_times(tmp_path: Path) -> None:
    """Re-run the complete bounded close path on three independent copies.

    The source campaign is never opened writable.  Each repetition copies all
    campaign-owned roots, drains the already-quiescent corpus idempotently,
    recomputes the exact 15,442-entry replay, performs real SQLite cleanup and
    publishes the terminal report/CLOSED state.
    """
    repository_root = Path(__file__).resolve().parents[2]
    source = CampaignPathsV1.create(SOURCE_CAMPAIGN_ID, repository_root)
    source_replay = json.loads(
        (source.root / "reports/replay.json").read_text(encoding="utf-8")
    )
    assert source_replay["status"] == "MATCH"
    expected = {
        chain: int(source_replay["chains"][chain]["expected_count"])
        for chain in CHAINS
    }
    assert expected == {"solana": 7723, "robinhood": 7719}

    original_contract = json.loads(source.contract.read_text(encoding="utf-8"))
    policy_values = dict(original_contract["policy"])
    policy_values["finalization_timeout_seconds"] = 900.0
    policy = CampaignPolicyV1(**policy_values)
    results = []

    for attempt in range(1, 4):
        lab_id = f"finalization-budget-lab-{os.getpid()}-{attempt}"
        paths = create_campaign_v1(
            lab_id, policy, repository_root=repository_root,
            code_head=original_contract["code_head"],
            created_at_utc=original_contract["created_at_utc"],
        )
        try:
            _copy_real_corpus(source, paths)
            campaign = ProspectiveCalibrationCampaignV1(paths, policy)
            _open_quiescent_pipeline(campaign)
            campaign_module._transition(
                paths, "STOPPING", manager_pid=os.getpid(), reason_codes=[],
            )
            campaign_module._finalization_transition(paths, "STOP_REQUESTED")

            started = time.perf_counter()
            final = campaign._run_finalization([])
            campaign_module._transition(
                paths, "CLOSED", manager_pid=os.getpid(), reason_codes=[],
                last_durable_evidence_at_utc=final["recorded_at_utc"],
                last_checkpoint_id=final["checkpoint_id"],
                closed_at_utc=campaign_module.utc_now(), replay_status="MATCH",
            )
            campaign_module._finalization_transition(paths, "CLOSED", status="COMPLETE")
            elapsed = time.perf_counter() - started

            replay = json.loads(
                (paths.root / "reports/replay.json").read_text(encoding="utf-8")
            )
            cleanup = json.loads(
                (paths.root / "reports/final-cleanup.json").read_text(encoding="utf-8")
            )
            budget = json.loads(
                (paths.root / "reports/finalization-budget.json").read_text(encoding="utf-8")
            )
            finalization = json.loads(paths.finalization.read_text(encoding="utf-8"))
            lifecycle = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
            drain_rows = [
                json.loads(line) for line in
                (paths.root / "reports/drain-progress.jsonl").read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]

            assert drain_rows[-1]["blocking_total"] == 0
            assert all(row["admitted_delta"] == 0 for row in drain_rows)
            assert replay["status"] == "MATCH"
            for chain in CHAINS:
                assert replay["chains"][chain]["status"] == "MATCH"
                assert replay["chains"][chain]["expected_count"] == expected[chain]
                assert replay["chains"][chain]["actual_count"] == expected[chain]
            assert cleanup["residual_sidecars"] == []
            # Measured values, or UNKNOWN (this lab owns no market supervisor);
            # never an assumed 0 / [].
            audit = cleanup["process_audit"]
            assert cleanup["open_writers"] == (
                0 if audit["open_writers"]["status"] == "MEASURED" else "UNKNOWN"
            )
            assert cleanup["orphan_processes"] == (
                [] if audit["orphan_processes"]["status"] == "MEASURED" else "UNKNOWN"
            )
            assert all(
                row.get("quick_check") == "ok" and row.get("integrity_check") == "ok"
                for row in cleanup["databases"].values()
            )
            assert not tuple(repository_root.rglob(f"*{lab_id}*/*.sqlite3-wal"))
            assert not tuple(repository_root.rglob(f"*{lab_id}*/*.sqlite3-shm"))
            assert budget["status"] == "COMPLETE"
            assert budget["margin_seconds"] > 0
            assert finalization["finalization_status"] == "COMPLETE"
            assert finalization["finalization_phase"] == "CLOSED"
            assert lifecycle["state"] == "CLOSED"
            results.append({
                "attempt": attempt,
                "elapsed_seconds": round(elapsed, 6),
                "budget_elapsed_seconds": budget["elapsed_seconds"],
                "margin_seconds": budget["margin_seconds"],
                "replay_counts": expected,
                "drain_iterations": len(drain_rows),
                "finalization_status": "COMPLETE/CLOSED",
            })
        finally:
            try:
                campaign._close_pipeline(clean=False)
            except BaseException:
                pass
            _remove_lab_corpus(paths)

    print(json.dumps({"status": "PASS", "runs": results}, sort_keys=True))
