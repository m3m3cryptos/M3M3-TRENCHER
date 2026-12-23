"""Full, unbudgeted replay of a closed campaign from copies of its artifacts.

The close-time and rolling replays run inside a campaign's time budget.  This
tool is the independent check for every ladder review: it copies each
chain's decision runtime and intake inputs to a work directory, replays every
committed decision from scratch with no time limit, and reports MATCH or
DIVERGED per chain.  The campaign's own files are only read; their SHA-256
digests are compared before and after so the report proves it. For certified
campaigns only, a standard full-scope replay also writes offline-replay.json
and refreshes campaign-readiness.json under
data/shadow/calibration_readiness/v6_8_13/<id>/, outside the evidence roots.
All completed reports record executed_tree_clean. Only certified campaigns
require a clean executing Git checkout for MATCH.

The replay must run the code that made the decisions.  The tool refuses
unless the checkout that provides the imported ``m3m3`` package is at the
campaign's ``code_head``.  Standard procedure, from the dev clone:

    git worktree add --detach <wt> <code_head>
    PYTHONPATH=<wt>/src   (PowerShell: $env:PYTHONPATH = "<wt>/src")
    python <dev>/src/m3m3/campaign/offline_replay_v1.py --campaign-id <id>
        --repository-root <root> --work-dir <empty dir>

The file is run by path so this tool can check campaigns made before it
existed; only APIs present since the V6.8 runtime are used.
``--allow-code-mismatch`` replays anyway and records both heads.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from typing import Any

import m3m3
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CHAINS, CampaignPathsV1, _JsonRiskContextProviderV1, utc_now,
)
from m3m3.campaign.shadow_decision_runtime_v1 import (
    ShadowDecisionRuntimeConfigV1, ShadowDecisionRuntimeV1,
    replay_shadow_decision_runtime_v1, snapshot_shadow_decision_runtime_for_replay_v1,
)
from m3m3.decision.materializers.signal_materialization_v1 import SignalMaterializationRepositoriesV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionRuntimePolicyV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1

try:
    from m3m3.campaign.shadow_decision_runtime_v1 import (
        _JsonlTriggerSourceV1, validate_signal_intake_frontier_v1,
    )
except ImportError:  # running this file with an earlier campaign's package
    validate_signal_intake_frontier_v1 = None

try:
    from m3m3.campaign.prospective_calibration_campaign_v1 import CAMPAIGN_RUNTIME_POLICY_V1
except ImportError:  # campaigns made before the shared constant existed
    CAMPAIGN_RUNTIME_POLICY_V1 = ShadowDecisionRuntimePolicyV1(
        max_pending_global=1000, max_pending_per_token=25,
        max_retries=3, max_evaluations_per_cycle=100,
    )


OFFLINE_REPLAY_SCHEMA_V1 = "m3m3-offline-replay/v1"
UNBOUNDED_SECONDS = 30 * 24 * 3600.0
# bridge-state.sqlite3 sits beside risk-contexts.json in every campaign made with
# the durable intake bridge.  _JsonRiskContextProviderV1 looks it up next to the
# JSON and then reads one indexed row per decision; without it the provider
# re-parses the whole JSON per decision (O(n^2)).  Campaigns that predate the
# file simply do not have it, and the provider falls back to the JSON for them.
INTAKE_INPUTS = ("source-history.sqlite3", "risk-contexts.json", "bridge-state.sqlite3")
BRIDGE_STATE_INPUT = "bridge-state.sqlite3"

ConfigFactory = Callable[[Path, Path], ShadowDecisionRuntimeConfigV1]


def campaign_runtime_config_v1(history_db: Path, risk_contexts: Path) -> ShadowDecisionRuntimeConfigV1:
    """The campaign's runtime config, pointed at copied inputs."""
    return ShadowDecisionRuntimeConfigV1(
        SignalMaterializationRepositoriesV1(history=SignalSourceHistoryReaderV1(history_db)),
        _JsonRiskContextProviderV1(risk_contexts),
        runtime_policy=CAMPAIGN_RUNTIME_POLICY_V1,
    )


def executing_tree_clean_v1() -> bool:
    """A missing Git checkout or failed status cannot establish a clean tree."""
    try:
        top = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], cwd=Path(m3m3.__file__).resolve().parent,
            capture_output=True, text=True, encoding="utf-8", timeout=15, check=True,
        )
        root = Path(top.stdout.rstrip("\r\n"))
        if not root.is_absolute():
            return False
        result = subprocess.run(
            ["git", "status", "--porcelain"], cwd=root,
            capture_output=True, timeout=15, check=True,
        )
        return not result.stdout
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


def executed_code_head_v1() -> str | None:
    """Git HEAD of the checkout that provides the imported m3m3 package."""
    code_root = Path(m3m3.__file__).resolve().parents[2]
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=code_root, capture_output=True,
            text=True, timeout=15, check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip().lower() or None


def _digest_tree(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): _file_digest(path)
        for path in sorted(item for item in root.rglob("*") if item.is_file())
    }


def _file_digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _copy_inputs(intake_root: Path, target: Path) -> None:
    target.mkdir(parents=True)
    for name in INTAKE_INPUTS:
        for suffix in ("", "-wal", "-shm"):
            source = intake_root / f"{name}{suffix}"
            if source.is_file():
                shutil.copy2(source, target / source.name)


def replay_chain_offline_v1(
    *, runtime_root: Path, intake_root: Path, work_root: Path, code_head: str,
    config_factory: ConfigFactory = campaign_runtime_config_v1,
    signal_validity_seconds: int | None = None,
    max_runtime_queued_triggers: int | None = None,
    admission=None, market_db: Path | None = None, acquired_db: Path | None = None,
    strict_evidence: bool = False, supply_register: Path | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    runtime_copy, inputs_copy = work_root / "runtime", work_root / "inputs"
    shutil.copytree(runtime_root, runtime_copy)
    _copy_inputs(intake_root, inputs_copy)
    try:
        from m3m3.campaign.admission_replay_v1 import verify_admission_identity_v1
    except ModuleNotFoundError as error:  # legacy campaign package
        if error.name != "m3m3.campaign.admission_replay_v1" or admission is not None:
            raise
    else:
        verify_admission_identity_v1(inputs_copy / BRIDGE_STATE_INPUT, admission)
    admission_proof = {}
    if admission is not None:
        from m3m3.campaign.admission_replay_v1 import verify_admission_v1

        trigger_export = inputs_copy / "triggers.jsonl"
        shutil.copy2(intake_root / trigger_export.name, trigger_export)
        admission_proof["admission"] = verify_admission_v1(
            admission, bridge_db=inputs_copy / BRIDGE_STATE_INPUT,
            history_db=inputs_copy / "source-history.sqlite3", market_db=market_db, acquired_db=acquired_db,
            runtime_db=runtime_copy / "state/runtime.sqlite3", trigger_export=trigger_export, immutable_sources=True,
            **({"strict_evidence": True} if strict_evidence else {}),
            **({"supply_register": supply_register} if supply_register is not None else {}),
        )
    risk_context_source = (
        "bridge-state.sqlite3" if (inputs_copy / BRIDGE_STATE_INPUT).is_file() else "risk-contexts.json"
    )
    config = config_factory(inputs_copy / "source-history.sqlite3", inputs_copy / "risk-contexts.json")
    if strict_evidence:
        config = replace(config, strict_evidence=True)
    try:
        source_args = {}
        verified_dispositions = signal_validity_seconds is not None or max_runtime_queued_triggers is not None
        overrides = {}
        for name, value in (("signal_validity_seconds", signal_validity_seconds),
                            ("max_runtime_queued_triggers", max_runtime_queued_triggers)):
            configured = getattr(config.runtime_policy, name, None)
            if configured is not None and configured != value:
                raise ValueError("OFFLINE_REPLAY_RUNTIME_POLICY_MISMATCH")
            if value is not None:
                overrides[name] = value
        if verified_dispositions:
            if validate_signal_intake_frontier_v1 is None:
                raise ValueError("OFFLINE_REPLAY_SIGNAL_PROOF_UNSUPPORTED")
            if not (inputs_copy / BRIDGE_STATE_INPUT).is_file():
                raise ValueError("OFFLINE_REPLAY_SIGNAL_INTAKE_MISSING")
            state = runtime_copy / "state/runtime.sqlite3"
            with closing(sqlite3.connect(state.as_uri() + "?mode=ro", uri=True)) as connection:
                if connection.execute(
                    """SELECT 1 FROM shadow_decision_runtime_item_v1
                       WHERE state NOT IN ('LEDGER_COMMITTED','EXPIRED','NOT_ADMITTED_LOAD') LIMIT 1"""
                ).fetchone() is not None:
                    raise ValueError("OFFLINE_REPLAY_SIGNAL_SOURCE_NOT_SEALED")
            config = replace(config, runtime_policy=replace(config.runtime_policy, **overrides))
            source_args["trigger_source"] = _JsonlTriggerSourceV1(inputs_copy / "triggers.jsonl")
        with ShadowDecisionRuntimeV1(
            root=runtime_copy, config=config, allow_test_root=True, code_head=code_head, **source_args,
        ) as source:
            if verified_dispositions:
                intake = source.trigger_source.read_consistent_snapshot()
                validate_signal_intake_frontier_v1(source, intake)
            snapshot = snapshot_shadow_decision_runtime_for_replay_v1(source)
    finally:
        if config.repositories.history is not None:
            config.repositories.history.close()
    result = replay_shadow_decision_runtime_v1(
        replay_root=work_root / "replay", snapshot=snapshot, allow_test_root=True,
        timeout_seconds=UNBOUNDED_SECONDS, no_progress_seconds=UNBOUNDED_SECONDS,
    )
    return {
        **result, **admission_proof, "risk_context_source": risk_context_source,
        "wall_seconds": round(time.monotonic() - started, 3),
    }


def offline_replay_campaign_v1(
    paths: CampaignPathsV1, *, work_dir: Path, chains: tuple[str, ...] | None = None,
    allow_not_closed: bool = False, allow_code_mismatch: bool = False,
    config_factory: ConfigFactory = campaign_runtime_config_v1,
    executed_code_head: str | None = None,
) -> dict[str, Any]:
    if work_dir.resolve().is_relative_to((paths.repository_root / "data").resolve()):
        raise ValueError("OFFLINE_REPLAY_WORK_DIR_INSIDE_SOURCE_DATA")
    lifecycle = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
    contract = json.loads(paths.contract.read_text(encoding="utf-8"))
    clean = executing_tree_clean_v1()
    options = dict(work_dir=work_dir, chains=chains, allow_not_closed=allow_not_closed, clean_at_start=clean,
                   allow_code_mismatch=allow_code_mismatch, config_factory=config_factory,
                   executed_code_head=executed_code_head)
    if not (contract.get("policy") or {}).get("close_certification") and "certification" not in lifecycle:
        return _replay(paths, contract, lifecycle, **options)

    from m3m3.campaign import close_certification_v1 as certification
    from m3m3.campaign.prospective_calibration_campaign_v1 import (
        _atomic_json, _campaign_readiness_summary, _contract_chains, _load_checkpoint,
    )

    scope = _contract_chains(contract)
    record = (lifecycle.get("state") == "CLOSED" and (chains is None or set(chains) == set(scope))
              and config_factory is campaign_runtime_config_v1)
    receipt = lifecycle.get("certification")
    result = None
    refusal = change = None
    try:
        # Refuse changed inputs before opening any sealed SQLite source.
        if lifecycle.get("certification_verdict") == "PASS":
            change = certification.verification_error(paths.root, contract, lifecycle, scope, full=True)
            if change:
                raise ValueError(f"{certification.FAILED}:{change}")
        if not (contract.get("policy") or {}).get("close_certification"):
            raise ValueError(certification.FAILED)
        result = _replay(paths, contract, lifecycle, **options)
        return result
    except Exception as error:
        refusal = f"{type(error).__name__}: {error}"
        raise
    finally:
        if record:
            # Even an early refusal must supersede a previous MATCH. Only
            # publish outside the sealed evidence and the replay workspace.
            report = result or {
                "schema_version": OFFLINE_REPLAY_SCHEMA_V1, "campaign_id": paths.campaign_id,
                "code_head": contract.get("code_head"), "status": "ERROR", "replayed_at_utc": utc_now(),
                "executed_tree_clean": clean, "error": refusal or "REPLAY_INTERRUPTED",
                "certification": {"status": "ERROR", "cause": change,
                                  "digest": receipt.get("digest") if isinstance(receipt, dict) else None},
            }
            target = paths.readiness_root / "offline-replay.json"
            if certification._read(target).get("status") == "MATCH":
                print(f"WARNING: replacing previous offline replay MATCH with {report['status']} at {target}",
                      file=sys.stderr)
            _atomic_json(target, report)
            checkpoint = _load_checkpoint(paths, paths.checkpoint_latest)
            if checkpoint is not None:
                _campaign_readiness_summary(paths, checkpoint)


def _replay(paths, contract, lifecycle, *, work_dir, chains, allow_not_closed, allow_code_mismatch,
            config_factory, executed_code_head, clean_at_start):
    scope = CHAINS
    if "chains" in (contract.get("policy") or {}) or contract.get("chains", list(CHAINS)) != list(CHAINS):
        # This script also runs against older campaign worktrees. Only explicit
        # scope requires the new contract reader's scope validation.
        from m3m3.campaign.prospective_calibration_campaign_v1 import _contract_chains, _read_campaign_contract

        contract = _read_campaign_contract(paths.contract)
        scope = _contract_chains(contract)
    chains = scope if chains is None else chains
    if not chains or set(chains) - set(scope):
        raise ValueError("OFFLINE_REPLAY_CHAIN_OUTSIDE_CAMPAIGN_SCOPE")
    strict_evidence = False
    if "evidence_provenance_version" in contract:
        from m3m3.decision.evidence_provenance_contract_v1 import evidence_provenance_version_v1

        strict_evidence = evidence_provenance_version_v1(contract) is not None
    admission_profiles = {}
    if "admission_profiles" in contract or strict_evidence or scope != CHAINS:
        from m3m3.campaign.prospective_calibration_campaign_v1 import (
            _campaign_admission, _policy_from_contract, _read_campaign_contract,
        )

        contract = _read_campaign_contract(paths.contract)
        admission_profiles = _campaign_admission(
            paths, contract, _policy_from_contract(contract), **({"relocated": True} if strict_evidence else {}),
        )
    policy = contract.get("policy") or {}
    reference_v2 = policy.get("reference_scheduler") == "v2"
    discard_sample_enabled = "discard_sample_requests_per_hour" in policy
    curve_supply_enabled = policy.get("curve_supply_valuation") is True
    signal_validity = policy.get("signal_validity_seconds")
    queue_limit = policy.get("max_runtime_queued_triggers")
    verified_dispositions = "signal_validity_seconds" in policy or "max_runtime_queued_triggers" in policy
    if verified_dispositions or discard_sample_enabled or curve_supply_enabled or reference_v2:
        from m3m3.campaign.prospective_calibration_campaign_v1 import _policy_from_contract

        frozen_policy = _policy_from_contract(contract)
        signal_validity = frozen_policy.signal_validity_seconds
        queue_limit = getattr(frozen_policy, "max_runtime_queued_triggers", None)
    if lifecycle.get("state") != "CLOSED" and (
        strict_evidence or admission_profiles or verified_dispositions or discard_sample_enabled
        or reference_v2 or scope != CHAINS or not allow_not_closed
    ):
        raise ValueError(f"campaign is {lifecycle.get('state')}, not CLOSED")
    executed = executed_code_head if executed_code_head is not None else executed_code_head_v1()
    code_head_match = executed == str(contract["code_head"]).lower()
    if strict_evidence and not code_head_match:
        raise ValueError("OFFLINE_REPLAY_EVIDENCE_CODE_HEAD_MISMATCH")
    if not code_head_match and not allow_code_mismatch:
        raise ValueError(
            f"replay code is at {executed}, campaign was made at {contract['code_head']}; "
            "run from a worktree at the campaign code_head or pass --allow-code-mismatch"
        )
    closed_replay_path = paths.root / "reports/replay.json"
    closed_replay_bytes = None
    closed_replay = {}
    if (verified_dispositions or admission_profiles or scope != CHAINS) and closed_replay_path.is_file():
        closed_replay_bytes = closed_replay_path.read_bytes()
        try:
            closed_replay = json.loads(closed_replay_bytes)
        except ValueError:
            closed_replay = {}
    strict_heads = None
    strict_before = {}
    if scope != CHAINS:
        from m3m3.campaign.prospective_calibration_campaign_v1 import _checkpoint_stores

        # The narrow replay is evidence for the entire scoped campaign.
        # Require the in-scope stores, including capture and outcomes.
        for path in _checkpoint_stores(paths, strict_evidence=strict_evidence):
            if not path.is_file():
                raise ValueError(f"OFFLINE_REPLAY_REQUIRED_ARTIFACT_MISSING:{path.name}")
        sealed_chains = closed_replay.get("chains", {})
        if (closed_replay.get("campaign_id") != paths.campaign_id or closed_replay.get("status") != "MATCH"
                or set(sealed_chains) != set(scope)
                or any(sealed_chains[chain].get("status") != "MATCH" for chain in scope)):
            raise ValueError("OFFLINE_REPLAY_SEALED_CHAIN_SCOPE_INCOMPLETE")
    if strict_evidence:
        from m3m3.campaign.campaign_evidence_proof_v1 import (
            campaign_evidence_proof_v1, graph_artifacts_v1, sealed_evidence_heads_v1, verify_graph_heads_v1,
        )

        final_path = paths.root / "reports/final-report.json"
        graph_sources = graph_artifacts_v1(paths, scope)
        proof_sources = (
            paths.contract, paths.lifecycle, final_path, paths.market_db,
            paths.feature_root / "source-history.sqlite3", paths.feature_root / "feature-evidence.sqlite3",
            *(paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3" for chain in scope),
            *graph_sources,
            *(paths.intake_root(chain) / name for chain in scope for name in INTAKE_INPUTS if name != "risk-contexts.json"),
            *(paths.runtime_root(chain) / name for chain in scope
              for name in ("state/runtime.sqlite3", "ledger/shadow-decisions.sqlite3")),
        )
        for path in proof_sources:
            if path.suffix == ".sqlite3" and any(path.with_name(path.name + suffix).exists()
                                                for suffix in ("-wal", "-shm", "-journal")):
                raise ValueError(f"OFFLINE_REPLAY_EVIDENCE_SOURCE_NOT_QUIESCENT:{path.name}")
        strict_before = {path: _file_digest(path) for path in proof_sources}
        final = json.loads(final_path.read_bytes())
        proof = campaign_evidence_proof_v1(paths, scope, full=True, close=True)
        if proof["status"] != "MATCH":
            failures = {key: row["cursor"].get("failure") for key, row in proof["streams"].items()
                        if row["status"] != "MATCH"}
            raise ValueError(f"EVIDENCE_PREFIX_UNCERTIFIED {json.dumps(failures, sort_keys=True)}")
        # Older campaign code opens graph journals with plain mode=ro.
        # Point that audit at copies so it cannot create SQLite sidecars in the source.
        work_dir.mkdir(parents=True, exist_ok=False)
        try:
            with tempfile.TemporaryDirectory(dir=work_dir, prefix="evidence-graph-") as directory:
                graph_paths = replace(paths, repository_root=Path(directory))
                for source in graph_sources:
                    target = graph_paths.repository_root / source.relative_to(paths.repository_root)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)
                proof["graph_heads"] = verify_graph_heads_v1(graph_paths, scope, proof["streams"])
        except sqlite3.Error as error:
            raise ValueError("OFFLINE_REPLAY_EVIDENCE_GRAPH_UNAVAILABLE") from error
        strict_heads = sealed_evidence_heads_v1(proof)
        if final["campaign_id"] != paths.campaign_id or final.get("evidence_prefix_heads") != strict_heads:
            raise ValueError("OFFLINE_REPLAY_SEALED_EVIDENCE_PREFIX_MISMATCH")
    else:
        work_dir.mkdir(parents=True, exist_ok=False)
    sources = {
        chain: {"runtime": paths.runtime_root(chain), "intake": paths.intake_root(chain)}
        for chain in chains
    }
    before = {
        chain: {kind: _digest_tree(root) for kind, root in roots.items()}
        for chain, roots in sources.items()
    }
    admission_sources = ()
    if admission_profiles.keys() & sources.keys():
        acquired_db = paths.feature_root / "source-history.sqlite3"
        admission_sources = (paths.contract, paths.market_db, acquired_db)
    supply_register = None
    if curve_supply_enabled and "solana" in sources:
        from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME

        supply_register = paths.root / REGISTER_FILENAME
        admission_sources += (supply_register,)
    admission_before = {path: _file_digest(path) for path in admission_sources}
    sample_before, sample_result = {}, None
    if discard_sample_enabled:
        from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME
        from m3m3.campaign import discard_sample_v1 as discard_sample

        bridge = paths.intake_root("solana") / "bridge-state.sqlite3"
        ledger = paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3"
        sample_sources = (paths.root / REGISTER_FILENAME, paths.root / "outcome-reference.sqlite3",
                          paths.root / "reports/final-report.json", paths.contract,
                          *(path for path in (bridge, ledger) if path.is_file()))
        try:
            for path in sample_sources:
                if path.suffix == ".sqlite3" and any(path.with_name(path.name + suffix).exists()
                                                    for suffix in ("-wal", "-shm", "-journal")):
                    raise ValueError(f"DISCARD_SAMPLE_SOURCE_NOT_QUIESCENT:{path.name}")
                sample_before[path] = _file_digest(path)
            evidence = discard_sample.verify_closed_sample(
                paths.root, paths.campaign_id, bridge, ledger, expected_version=discard_sample.contract_version(contract),
                scheduler="v2" if reference_v2 else "v1", reject_bool=frozen_policy.capture_market_originals,
            )
            sample_result = {"status": "MATCH", "evidence": evidence}
        except Exception as error:
            sample_result = {"status": "ERROR", "error": f"{type(error).__name__}: {error}"}
    reference_before, reference_result = {}, None
    if reference_v2:
        from m3m3.campaign.discard_sample_v1 import immutable
        from m3m3.campaign.outcome_reference_v2 import ReferenceLookupScheduleMismatch, replay_scheduler

        reference = paths.root / "outcome-reference.sqlite3"
        final_report = paths.root / "reports/final-report.json"
        try:
            if any(reference.with_name(reference.name + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
                raise ValueError("REFERENCE_V2_SOURCE_NOT_QUIESCENT")
            for path in (reference, final_report, paths.contract):
                reference_before[path] = _file_digest(path)
            final = json.loads(final_report.read_bytes())
            sealed = final.get("reference_scheduler") or {}
            cutoff = sealed.get("cutoff_utc")
            if (final.get("campaign_id") != paths.campaign_id or sealed.get("status") != "COMPLETE" or not cutoff
                    or ("cutoff_utc" in final and cutoff != final["cutoff_utc"])):
                raise ValueError("REFERENCE_V2_CLOSE_EVIDENCE_INCOMPLETE")
            with closing(immutable(reference)) as db:
                evidence = replay_scheduler(db, cutoff, contract["created_at_utc"],
                                            frozen_policy.reference_requests_per_hour,
                                            frozen_policy.discard_sample_requests_per_hour,
                                            strict_sample_priority=frozen_policy.discard_sample_expanded,
                                            capture_market_originals=frozen_policy.capture_market_originals,
                                            originals_version=frozen_policy.market_originals_version,
                                            liquidity_loss_verification=frozen_policy.liquidity_loss_verification,
                                            prioritize_reference_liquidity=frozen_policy.prioritize_reference_liquidity)
            if evidence != sealed:
                if frozen_policy.liquidity_loss_verification:
                    raise ReferenceLookupScheduleMismatch("REFERENCE_V2_CLOSE_EVIDENCE_MISMATCH")
                raise ValueError("REFERENCE_V2_CLOSE_EVIDENCE_MISMATCH")
            reference_result = {"status": "MATCH", "evidence": evidence}
        except ReferenceLookupScheduleMismatch as error:
            reference_result = {"status": "MISMATCH", "error": str(error)}
        except Exception as error:
            reference_result = {"status": "ERROR", "error": f"{type(error).__name__}: {error}"}
    certification_result = None
    if policy.get("close_certification"):
        from m3m3.campaign import close_certification_v1 as certification
        from m3m3.campaign.reference_coverage_v1 import read_coverage_metrics

        try:
            for name in (*certification.ARTIFACTS, "finalization"):
                path = paths.root / f"reports/{name}.json"
                reference_before[path] = _file_digest(path)
            # A PASS receipt was already checked in full before opening any
            # sources. A stat-only check here would reject relocated copies.
            if lifecycle.get("certification_verdict") != "PASS":
                raise ValueError("CLOSE_CERTIFICATION_FAILED")
            coverage = read_coverage_metrics(
                paths.root, lifecycle["certification"]["cutoff_utc"],
                {c: paths.intake_root(c) / "bridge-state.sqlite3" for c in admission_profiles},
                chains=scope, sampling=True, immutable=True,
            )
            if coverage != json.loads((paths.root / "reports/reference-coverage.json").read_bytes()):
                raise ValueError("REFERENCE_COVERAGE_MISMATCH")
            certification_result = {"status": "MATCH", "digest": lifecycle["certification"]["digest"]}
        except Exception as error:
            certification_result = {"status": "ERROR", "error": f"{type(error).__name__}: {error}"}
    results = {}
    for chain, roots in sources.items():
        try:
            result = replay_chain_offline_v1(
                runtime_root=roots["runtime"], intake_root=roots["intake"],
                work_root=work_dir / chain, code_head=contract["code_head"],
                config_factory=config_factory,
                signal_validity_seconds=signal_validity,
                max_runtime_queued_triggers=queue_limit,
                **({"strict_evidence": True} if strict_evidence else {}),
                **({"admission": admission_profiles[chain], "market_db": paths.market_db, "acquired_db": acquired_db}
                   if chain in admission_profiles else {}),
                **({"supply_register": supply_register} if supply_register is not None and chain == "solana" else {}),
            )
            if chain in admission_profiles:
                sealed = closed_replay.get("chains", {}).get(chain, {})
                if (
                    closed_replay.get("campaign_id") != paths.campaign_id
                    or closed_replay.get("status") != "MATCH" or sealed.get("status") != "MATCH"
                    or sealed.get("admission") != result.get("admission")
                ):
                    raise ValueError("OFFLINE_REPLAY_SEALED_ADMISSION_PROOF_MISMATCH")
            if verified_dispositions:
                sealed = closed_replay.get("chains", {}).get(chain, {})
                proof_keys = ("verified_position", "verified_signal_digest", "head_sequence", "head_entry_hash")
                if (
                    closed_replay.get("campaign_id") != paths.campaign_id
                    or closed_replay.get("status") != "MATCH" or sealed.get("status") != "MATCH"
                    or any(key not in sealed or sealed[key] != result.get(key) for key in proof_keys)
                    or (queue_limit is not None and
                        sealed.get("source_not_admitted_load") != result.get("not_admitted_load"))
                ):
                    raise ValueError("OFFLINE_REPLAY_SEALED_SIGNAL_PROOF_MISMATCH")
            results[chain] = result
        except Exception as error:  # reported per chain; the run continues
            results[chain] = {"status": "ERROR", "error": f"{type(error).__name__}: {error}"}
    after = {
        chain: {kind: _digest_tree(root) for kind, root in roots.items()}
        for chain, roots in sources.items()
    }
    statuses = {chain: value.get("status") for chain, value in results.items()}
    sources_unchanged = before == after and all(
        path.is_file() and _file_digest(path) == digest
        for path, digest in (admission_before | strict_before | sample_before | reference_before).items()
    )
    if closed_replay_bytes is not None:
        sources_unchanged = (
            sources_unchanged and closed_replay_path.is_file()
            and closed_replay_path.read_bytes() == closed_replay_bytes
        )
    if certification_result and certification_result["status"] == "MATCH":
        error = certification.verification_error(paths.root, contract, lifecycle, scope, full=True)
        if error:
            sources_unchanged = False
            certification_result = {"status": "ERROR", "error": f"{certification.FAILED}:{error}",
                                    "cause": error, "digest": lifecycle["certification"]["digest"]}
    if (any(value == "ERROR" for value in statuses.values())
            or any(result and result["status"] == "ERROR" for result in (sample_result, reference_result, certification_result))):
        status = "ERROR"
    elif reference_result and reference_result["status"] == "MISMATCH":
        status = "MISMATCH"
    elif sources_unchanged and all(value == "MATCH" for value in statuses.values()):
        status = "MATCH"
    else:
        status = "DIVERGED"
    report = {
        "schema_version": OFFLINE_REPLAY_SCHEMA_V1,
        "campaign_id": paths.campaign_id,
        "campaign_state": lifecycle.get("state"),
        "code_head": contract["code_head"],
        "executed_code_head": executed,
        "code_head_match": code_head_match,
        "replayed_at_utc": utc_now(),
        "work_dir": str(work_dir),
        "status": status,
        "chains": results,
        **({"chain_scope": list(scope)} if scope != CHAINS else {}),
        "sources_unchanged": sources_unchanged,
        **({"certification": certification_result} if certification_result is not None else {}),
        **({"discard_sample": sample_result} if sample_result is not None else {}),
        **({"reference_scheduler": reference_result} if reference_result is not None else {}),
        **({"evidence_prefix_heads": strict_heads} if strict_evidence else {}),
        "source_file_counts": {
            chain: {kind: len(files) for kind, files in kinds.items()} for chain, kinds in before.items()
        },
    }
    report["executed_tree_clean"] = clean_at_start and executing_tree_clean_v1()
    if policy.get("close_certification") and not report["executed_tree_clean"] and status == "MATCH":
        report.update(status="ERROR", error="EXECUTING_TREE_DIRTY_OR_UNVERIFIED")
    (work_dir / "offline-replay.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="m3m3-offline-replay", description=__doc__.splitlines()[0])
    parser.add_argument("--campaign-id", required=True)
    parser.add_argument("--repository-root", type=Path)
    parser.add_argument("--work-dir", type=Path, help="empty target directory (default: a new temp dir)")
    parser.add_argument("--chain", action="append", choices=CHAINS, help="replay only these chains")
    parser.add_argument("--allow-not-closed", action="store_true", help="forensic replay of a FAILED/STOPPED run")
    parser.add_argument("--allow-code-mismatch", action="store_true",
                        help="replay with code other than the campaign code_head (both heads are recorded)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    paths = CampaignPathsV1.create(args.campaign_id, args.repository_root)
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix=f"m3m3-offline-replay-{args.campaign_id}-")) / "run"
    try:
        report = offline_replay_campaign_v1(
            paths, work_dir=work_dir, chains=tuple(args.chain) if args.chain else None,
            allow_not_closed=args.allow_not_closed, allow_code_mismatch=args.allow_code_mismatch,
        )
    except (OSError, ValueError) as error:
        print(json.dumps({"status": "ERROR", "error": str(error)}), file=sys.stderr)
        return 2
    summary = {
        chain: {key: value.get(key) for key in ("status", "expected_count", "actual_count", "wall_seconds", "error")}
        for chain, value in report["chains"].items()
    }
    print(json.dumps({"status": report["status"], "sources_unchanged": report["sources_unchanged"],
                      "code_head": report["code_head"], "executed_code_head": report["executed_code_head"],
                      "report": str(work_dir / "offline-replay.json"), "chains": summary}, indent=2))
    return 0 if report["status"] == "MATCH" else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["OFFLINE_REPLAY_SCHEMA_V1", "campaign_runtime_config_v1", "main", "offline_replay_campaign_v1"]
