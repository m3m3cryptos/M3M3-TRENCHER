"""Campaign-level calibration-readiness reassessment (V2, per chain).

A prospective calibration campaign keeps one decision ledger and outcome store
per chain but a single feature-evidence root.  This runner builds one
calibration dataset per chain, runs the unchanged V2 reassessment against the
campaign's evidence root, and writes a summary whose verdict is the *least*
ready chain verdict.  It never relaxes the V1/V2 acceptance policy.

Sources are only read, and only once the campaign is CLOSED.  Outputs are new
directories; nothing existing is overwritten.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any, Callable, Mapping

from m3m3.campaign.calibration_dataset_builder_v1 import (
    CalibrationDatasetBuildConfigV1,
    _repo_root,
    build_calibration_dataset_v1,
)
from m3m3.campaign.calibration_readiness_reassessment_v2 import (
    build_readiness_reassessment_artifact_v2,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CHAINS,
    CampaignPathsV1,
    UNKNOWN,
    _contract_chains, _policy_from_contract, _runtime_queue_metrics,
    campaign_status_v1,
    runtime_queue_readiness_blocker_v1,
)
from m3m3.decision.calibration_readiness_contract_v1 import CalibrationReadinessVerdictV1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_json
from m3m3.core.atomic_replace_v1 import replace_with_retry


SUMMARY_SCHEMA_V2 = "m3m3-campaign-readiness-reassessment/v2"
# Ordered from least to most ready; the summary takes the minimum.
VERDICT_ORDER = (
    CalibrationReadinessVerdictV1.NOT_READY.value,
    CalibrationReadinessVerdictV1.READY_FOR_CALIBRATION.value,
    CalibrationReadinessVerdictV1.READY_FOR_PAPER_TRADING.value,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def reassessment_root_v2(paths: CampaignPathsV1) -> Path:
    return paths.repository_root / "data/shadow/calibration_readiness/v6_8_12" / paths.campaign_id


def combine_chain_verdicts_v2(chains: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Least-ready verdict across chains; blockers keep their chain label."""
    if not chains:
        raise ValueError("at least one chain report is required")
    verdicts = {chain: str(value["verdict"]) for chain, value in chains.items()}
    unknown = sorted(set(verdicts.values()) - set(VERDICT_ORDER))
    if unknown:
        raise ValueError(f"unknown readiness verdict:{','.join(unknown)}")
    verdict = min(verdicts.values(), key=VERDICT_ORDER.index)
    blockers = sorted({
        f"{chain}:{blocker}" for chain, value in chains.items() for blocker in value["blockers"]
    })
    return {"verdict": verdict, "blockers": blockers, "chain_verdicts": dict(sorted(verdicts.items()))}


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(canonical_json(dict(value)))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        replace_with_retry(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def reassess_campaign_v2(
    paths: CampaignPathsV1, *,
    generated_at_utc: str | None = None,
    build_dataset: Callable[..., Mapping[str, Any]] = build_calibration_dataset_v1,
    reassess: Callable[..., Any] = build_readiness_reassessment_artifact_v2,
) -> dict[str, Any]:
    status = campaign_status_v1(paths)
    if status["state"] != "CLOSED":
        raise ValueError(f"campaign must be CLOSED before reassessment:{status['state']}")
    contract = json.loads(paths.contract.read_text(encoding="utf-8"))
    if contract.get("policy", {}).get("close_certification") or "certification" in (status.get("lifecycle") or {}):
        from m3m3.campaign import close_certification_v1 as certification

        certification.require_reassessment(paths.root, contract, status["lifecycle"], _contract_chains(contract))
    if "admitted_token_watch" in contract.get("policy", {}):
        raise ValueError("fixture watch campaigns are excluded from calibration reassessment")
    scope = _contract_chains(contract)
    queue_limit = None
    if scope != CHAINS or "max_runtime_queued_triggers" in contract.get("policy", {}):
        queue_limit = _policy_from_contract(contract).max_runtime_queued_triggers
    output = reassessment_root_v2(paths)
    if output.exists():
        raise ValueError(f"reassessment output already exists:{output}")
    generated = generated_at_utc or _utc_now()
    stamp = generated.replace("-", "").replace(":", "").replace("Z", "")
    dataset_parent = paths.repository_root / "data/shadow/calibration_dataset/v6_8_3"
    # The builder only accepts its own repository's dataset tree unless told
    # otherwise; an explicit, different repository root is a test/lab copy.
    lab_copy = paths.repository_root.resolve() != _repo_root().resolve()
    chains: dict[str, dict[str, Any]] = {}
    for chain in scope:
        dataset_root = dataset_parent / f"{paths.campaign_id}-{chain}-{stamp}"
        if dataset_root.exists():
            raise ValueError(f"dataset root already exists:{dataset_root}")
        built = build_dataset(CalibrationDatasetBuildConfigV1(
            paths.runtime_root(chain), paths.prospective_root(chain) / "outcomes",
            dataset_root, contract["code_head"], generated,
        ), allow_test_root=lab_copy)
        report = reassess(
            dataset_root, paths.feature_root, output / chain / "readiness-report.json",
            generated_at_utc=generated,
        )
        payload = report.to_dict()
        chains[chain] = {
            "verdict": payload["readiness"]["verdict"],
            "blockers": list(payload["readiness"]["blockers"]),
            "report_digest": report.report_digest,
            "dataset_root": dataset_root.as_posix(),
            "dataset_rows": built.get("stored_rows"),
            "dataset_audit_status": built.get("audit_status"),
        }
        if queue_limit is not None:
            try:
                metrics = _runtime_queue_metrics(
                    paths.runtime_root(chain) / "state/runtime.sqlite3", chain, queue_limit, sealed=True,
                )
            except (OSError, sqlite3.Error):
                metrics = UNKNOWN
            chains[chain]["runtime_queue"] = metrics
            if blocker := runtime_queue_readiness_blocker_v1(metrics):
                chains[chain]["verdict"] = CalibrationReadinessVerdictV1.NOT_READY.value
                chains[chain]["blockers"] = sorted({*chains[chain]["blockers"], blocker})
    combined = combine_chain_verdicts_v2(chains)
    summary: dict[str, Any] = {
        "schema_version": SUMMARY_SCHEMA_V2,
        "campaign_id": paths.campaign_id,
        "code_head": contract["code_head"],
        "generated_at_utc": generated,
        "combination_rule": "LEAST_READY_CHAIN",
        "readiness": {"verdict": combined["verdict"], "blockers": combined["blockers"]},
        "chain_verdicts": combined["chain_verdicts"],
        "chains": chains,
        "evidence_root": paths.feature_root.as_posix(),
    }
    summary["report_digest"] = canonical_digest(summary)
    _atomic_json(output / "readiness-report.json", summary)
    return summary


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="campaign-reassessment-v2")
    parser.add_argument("--campaign-id", required=True)
    parser.add_argument("--repository-root", type=Path, default=None)
    parser.add_argument("--generated-at-utc", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        summary = reassess_campaign_v2(
            CampaignPathsV1.create(args.campaign_id, args.repository_root),
            generated_at_utc=args.generated_at_utc,
        )
    except (OSError, ValueError, RuntimeError, sqlite3.Error, json.JSONDecodeError) as exc:
        print(canonical_json({"status": "ERROR", "error": str(exc)}))
        return 2
    print(canonical_json({
        "status": "COMPLETE", "verdict": summary["readiness"]["verdict"],
        "chain_verdicts": summary["chain_verdicts"],
        "blocker_count": len(summary["readiness"]["blockers"]),
        "report_digest": summary["report_digest"],
    }))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "SUMMARY_SCHEMA_V2", "combine_chain_verdicts_v2", "main",
    "reassess_campaign_v2", "reassessment_root_v2",
]
