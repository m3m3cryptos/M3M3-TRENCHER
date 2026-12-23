"""Select a reproducible per-chain sample from a closed decision campaign."""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import heapq
import json
from pathlib import Path
import sqlite3
from typing import Any

from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, _policy_from_contract,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionTriggerV1
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.shadow_decision_runtime_state_v1 import validate_signal_expiration_row_v1


def _sealed_uri(path: Path) -> str:
    if not path.is_file() or any(Path(f"{path}{suffix}").exists() for suffix in ("-wal", "-shm", "-journal")):
        raise ValueError(f"expected a sealed SQLite input at {path}")
    return path.resolve().as_uri() + "?mode=ro&immutable=1"


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sample_signal_expirations_v1(
    paths: CampaignPathsV1, *, seed: str, limit: int,
) -> dict[str, Any]:
    """Rank each chain's validated receipts by SHA-256 and keep the lowest hashes."""
    if not isinstance(seed, str) or not seed or type(limit) is not int or not 1 <= limit <= 10_000:
        raise ValueError("sampling requires a seed and a whole-number limit between 1 and 10000")
    contract = json.loads(paths.contract.read_text(encoding="utf-8"))
    lifecycle = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
    policy = _policy_from_contract(contract)
    validity = policy.signal_validity_seconds
    if (
        validity is None or lifecycle.get("state") != "CLOSED"
        or lifecycle.get("campaign_id") != paths.campaign_id or contract.get("campaign_id") != paths.campaign_id
    ):
        raise ValueError("sampling requires a closed campaign with signal validity enabled")
    result = {}
    for chain in policy.chains:
        root = paths.runtime_root(chain)
        state = root / "state/runtime.sqlite3"
        intake = paths.intake_root(chain) / "bridge-state.sqlite3"
        ledger = root / "ledger/shadow-decisions.sqlite3"
        start = json.loads((root / "process/start.json").read_text(encoding="utf-8"))
        with closing(sqlite3.connect(_sealed_uri(state), uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("ATTACH DATABASE ? AS intake", (_sealed_uri(intake),))
            connection.execute("ATTACH DATABASE ? AS ledger", (_sealed_uri(ledger),))
            connection.execute("PRAGMA query_only=ON")
            fingerprint = connection.execute(
                "SELECT policy_fingerprint FROM shadow_decision_runtime_meta_v1 WHERE singleton=1"
            ).fetchone()[0]
            runtime_policy = start["runtime_policy"]
            if (
                runtime_policy.get("signal_validity_seconds") != validity
                or canonical_digest(runtime_policy) != start["policy_digests"]["runtime"]
                or start["code_head"] != contract["code_head"] or start["policy_fingerprint"] != fingerprint
            ):
                raise ValueError(f"sample policy mismatch for {chain}")
            counts = dict(connection.execute(
                "SELECT state,COUNT(*) FROM shadow_decision_runtime_item_v1 GROUP BY state"
            ))
            count = connection.execute("SELECT COUNT(*) FROM intake.decision_intake_trigger_v1").fetchone()[0]
            committed, expired = counts.get("LEDGER_COMMITTED", 0), counts.get("EXPIRED", 0)
            if (
                count != committed + expired or set(counts) - {"LEDGER_COMMITTED", "EXPIRED"}
                or committed != connection.execute(
                    "SELECT COUNT(*) FROM ledger.shadow_decision_ledger_v1"
                ).fetchone()[0]
            ):
                raise ValueError(f"sample input is not terminal for {chain}")
            clock = connection.execute("SELECT observed_at_utc FROM shadow_decision_signal_clock_v1").fetchone()
            rows = connection.execute(
                """SELECT i.*,t.trigger_json,d.trigger_json AS intake_json,c.generation,
                          l.ledger_entry_id AS actual_ledger_entry_id
                   FROM shadow_decision_runtime_item_v1 i
                   LEFT JOIN shadow_decision_trigger_v1 t USING(trigger_id)
                   LEFT JOIN intake.decision_intake_trigger_v1 d USING(trigger_id)
                   LEFT JOIN shadow_decision_publication_closed_trigger_v1 c USING(trigger_id)
                   LEFT JOIN ledger.shadow_decision_ledger_v1 l ON l.evaluation_id=i.evaluation_id
                   WHERE i.state='EXPIRED' OR i.expiration_json IS NOT NULL OR i.expiration_digest IS NOT NULL
                      OR i.admission_state='EXPIRED'"""
            )

            def candidates():
                for row in rows:
                    trigger = ShadowDecisionTriggerV1.from_dict(json.loads(row["trigger_json"]))
                    receipt = validate_signal_expiration_row_v1(
                        trigger, row, policy_fingerprint=fingerprint, validity_seconds=validity,
                    )
                    if (
                        row["generation"] is None or row["closed_position"] is None or trigger.chain != chain
                        or row["intake_json"] is None or json.loads(row["intake_json"]) != trigger.to_dict()
                        or clock is None or receipt["assessed_at_utc"] > clock[0]
                        or row["actual_ledger_entry_id"] is not None
                    ):
                        raise ValueError(f"sample receipt is outside the sealed source for {chain}")
                    rank = canonical_digest({"seed": seed, "chain": chain, "evaluation_id": row["evaluation_id"]})
                    yield {
                        "rank_sha256": rank, "receipt": receipt, "trigger": trigger.to_dict(),
                    }

            sample = heapq.nsmallest(limit, candidates(), key=lambda value: (
                value["rank_sha256"], value["receipt"]["evaluation_id"],
            ))
        result[chain] = {
            "durable_triggers": count, "committed": committed, "expired": expired, "sample": sample,
            "source_sha256": {"runtime": _sha256(state), "intake": _sha256(intake), "ledger": _sha256(ledger)},
        }
    return {
        "schema_version": "m3m3-shadow-decision-expiry-sample/v1",
        "campaign_id": paths.campaign_id, "contract_digest": contract["contract_digest"],
        "signal_validity_seconds": validity, "seed": seed, "limit_per_chain": limit, "chains": result,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository-root", type=Path, required=True)
    parser.add_argument("--campaign-id", required=True)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--limit", type=int, required=True)
    args = parser.parse_args(argv)
    paths = CampaignPathsV1.create(args.campaign_id, repository_root=args.repository_root)
    print(json.dumps(sample_signal_expirations_v1(paths, seed=args.seed, limit=args.limit), sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
