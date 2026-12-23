"""Reproducible multi-run fixture source kept separate from real stores."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any

from .read_model_v1 import (
    ACTIVITY_FILTERS, ENGINE_DEPENDENCIES, FEATURE_COMPONENTS,
    RUN_CLASSIFICATION_POLICY, RUN_CLASSIFICATION_POLICY_DIGEST,
    RUN_INDEX_SCHEMA, SCHEMA, UnknownRunIdError, token_feed_matches, token_feed_sort_key, validate_run_id_v1,
)


class FixtureReadModelV1:
    LIVE_RUN_ID = "fixture-live-v1"
    CLOSED_RUN_ID = "fixture-dashboard-v1"

    def __init__(
        self, fixture_path: str | Path | None = None, *, run_id: str | None = None,
    ) -> None:
        path = Path(fixture_path) if fixture_path else Path(__file__).with_name("fixture_v1.json")
        self.fixture_path = path
        self.payload = json.loads(path.read_text(encoding="utf-8"))
        self.run_id = run_id or self.LIVE_RUN_ID

    @classmethod
    def _records(cls) -> list[dict[str, Any]]:
        return [
            {
                "run_id": cls.LIVE_RUN_ID,
                "logical_roots": [{"kind": "fixture", "path": f"fixture/{cls.LIVE_RUN_ID}"}],
                "created_at": "2026-10-23T12:00:00.000000Z",
                "updated_at": "2026-10-23T12:04:59.000000Z",
                "last_activity_at": "2026-10-23T12:04:59.000000Z",
                "status": "LIVE",
                "classification_reasons": ["EXPLICIT_ACTIVE_LIFECYCLE", "RECENT_DURABLE_ACTIVITY"],
                "decision_count": 7, "pending_count": 1, "failed_count": 0,
                "provider_summary": {
                    "status": "AVAILABLE",
                    "providers": [{"provider_name": "gmgn", "status": "AVAILABLE"}],
                },
                "replay_status": "UNAVAILABLE", "ledger_status": "VALID",
                "readiness_verdict": "NOT_READY", "latest_generation": 8,
                "frontier": {"generation": 8, "lifecycle_state": "PUBLISHED", "final_frozen": False},
            },
            {
                "run_id": cls.CLOSED_RUN_ID,
                "logical_roots": [{"kind": "fixture", "path": f"fixture/{cls.CLOSED_RUN_ID}"}],
                "created_at": "2026-10-20T15:10:24.000000Z",
                "updated_at": "2026-10-20T23:30:52.000000Z",
                "last_activity_at": "2026-10-20T23:30:52.000000Z",
                "status": "CLOSED", "classification_reasons": ["EXPLICIT_CLEAN_CLOSURE"],
                "decision_count": 42, "pending_count": 0, "failed_count": 0,
                "provider_summary": {
                    "status": "AVAILABLE",
                    "providers": [{"provider_name": "gmgn", "status": "DISABLED"}],
                },
                "replay_status": "MATCH", "ledger_status": "VALID",
                "readiness_verdict": "NOT_READY", "latest_generation": 7,
                "frontier": {"generation": 7, "lifecycle_state": "FINAL_FROZEN", "final_frozen": True},
            },
        ]

    def runs(self) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA,
            "run_index_schema_version": RUN_INDEX_SCHEMA,
            "run_id": self.run_id,
            "selected_run_id": self.run_id,
            "classification_policy": RUN_CLASSIFICATION_POLICY["version"],
            "classification_policy_digest": RUN_CLASSIFICATION_POLICY_DIGEST,
            "runs": deepcopy(self._records()),
        }

    def select_run(self, run_id: str | None = None) -> "FixtureReadModelV1":
        selected = run_id or self.run_id
        validate_run_id_v1(selected)
        if selected not in {item["run_id"] for item in self._records()}:
            raise UnknownRunIdError(f"unknown run_id:{selected}")
        return FixtureReadModelV1(self.fixture_path, run_id=selected)

    def _value(self, key: str) -> dict[str, Any]:
        value = deepcopy(self.payload[key])
        value["run_id"] = self.run_id
        return value

    def status(self) -> dict[str, Any]:
        value = self._value("status")
        is_live = self.run_id == self.LIVE_RUN_ID
        value.update({
            "run_status": "LIVE" if is_live else "CLOSED",
            "run_created_at": "2026-10-23T12:00:00.000000Z" if is_live else "2026-10-20T15:10:24.000000Z",
            "run_last_activity_at": "2026-10-23T12:04:59.000000Z" if is_live else "2026-10-20T23:30:52.000000Z",
            "classification_policy": RUN_CLASSIFICATION_POLICY["version"],
            "classification_policy_digest": RUN_CLASSIFICATION_POLICY_DIGEST,
        })
        if is_live:
            value["system_status"] = "RUNNING"
            value["runtime_state"] = "RUNNING"
            value["counts"] = {**value["counts"], "decisions": 7, "pending": 1}
            for component in value["components"][:4]:
                component["status"] = "RUNNING"
                component["display_status"] = "RUNNING"
        else:
            for component in value["components"]:
                component["display_status"] = (
                    "STOPPED · RUN CLOSED" if component["status"] == "STOPPED" else component["status"]
                )
        value["counts_availability"] = {
            name: "UNAVAILABLE" if count is None else "AVAILABLE"
            for name, count in value["counts"].items()
        }
        return value

    def tokens(
        self, limit: int = 50, *, chain: str | None = None, decision: str | None = None,
        sort: str | None = None, direction: str = "desc", search: str = "",
    ) -> dict[str, Any]:
        value = self._value("tokens")
        value["filters"] = {
            "chains": sorted({token["chain"] for token in value["tokens"]}),
            "decisions": sorted({token["analytical_decision"] for token in value["tokens"]}),
        }
        value["tokens"] = [
            token for token in value["tokens"]
            if (not chain or token["chain"].lower() == chain.lower())
            and (not decision or token["analytical_decision"].upper() == decision.upper())
        ]
        for ordinal, token in enumerate(value["tokens"]):
            token.setdefault("symbol", "FIX" if ordinal == 0 else None)
            token.setdefault("name", "Synthetic fixture candidate" if ordinal == 0 else None)
            token.setdefault("pool_created_at", "2026-10-23T11:58:00Z" if ordinal == 0 else None)
            token.setdefault("gmgn_enriched", ordinal == 0)
            token.setdefault("component_statuses", {
                "activity": "PARTIAL", "holder": "PARTIAL", "wallet": "PARTIAL",
                "developer": "PARTIAL", "lineage": "MISSING", "migration": "MISSING",
                "security": "AVAILABLE",
            })
            token.setdefault("insights", {
                "holder_count": 128 if ordinal == 0 else None,
                "top10_concentration": .31 if ordinal == 0 else None,
                "fresh_wallet_rate": .12 if ordinal == 0 else None,
                "bundler_wallet_count": 2 if ordinal == 0 else None,
                "sniper_wallet_count": 0 if ordinal == 0 else None,
                "known_quality_wallet_count": 3 if ordinal == 0 else None,
                "creator_identity": "FixtureCreator111111111111111111111111111" if ordinal == 0 else None,
            })
            token.setdefault("evidence", {})
            token["fixture_synthetic"] = True
        if search := search.strip().casefold():
            value["tokens"] = [token for token in value["tokens"] if token_feed_matches(token, search)]
        if sort:
            value["tokens"].sort(key=lambda token: token_feed_sort_key(token, sort, direction))
        value["tokens"] = value["tokens"][:max(1, min(int(limit), 200))]
        value["count"] = len(value["tokens"])
        return value

    def token(self, token_id: str) -> dict[str, Any] | None:
        detail = next((value for value in self.payload["token_details"] if value["id"] == token_id), None)
        if detail is not None:
            value = {**deepcopy(detail), "run_id": self.run_id, "fixture_synthetic": True}
            value.setdefault("symbol", "FIX")
            value.setdefault("name", "Synthetic fixture candidate")
            value.setdefault("gmgn_enriched", True)
            value.setdefault("insights", {
                "holder_count": 128, "top10_concentration": .31,
                "fresh_wallet_rate": .12, "bundler_wallet_count": 2,
                "sniper_wallet_count": 0, "known_quality_wallet_count": 3,
                "creator_identity": "FixtureCreator111111111111111111111111111",
            })
            value.setdefault("component_panels", {
                name: {
                    "status": "AVAILABLE" if name == "security" else "PARTIAL" if name in {"activity", "holder", "wallet", "developer"} else "MISSING",
                    "score": None, "quality": .8 if name == "security" else .5,
                    "provider": "gmgn+solana_rpc" if name == "security" else "fixture",
                    "observed_at": "2026-10-23T12:04:58Z",
                    "source_cutoff": "2026-10-23T12:04:58Z",
                    "why": ["FIXTURE_SYNTHETIC"], "feature_values": {},
                } for name in FEATURE_COMPONENTS
            })
            value["component_panels"]["market"] = {
                "status": "AVAILABLE", "score": None, "quality": 1.0,
                "provider": "fixture_market", "observed_at": value.get("freshness"),
                "source_cutoff": value.get("timestamp"), "why": ["FIXTURE_SYNTHETIC"],
                "feature_values": value.get("market", {}),
            }
            return value
        summary = next((value for value in self.payload["tokens"]["tokens"] if value["id"] == token_id), None)
        if summary is None:
            return None
        return {**deepcopy(summary), "run_id": self.run_id, "signal_components": {}, "fusion": {"status": "UNAVAILABLE"},
                "provenance": {}, "outcomes": [],
                "readiness": {"missing_required": [], "optional_missing": []},
                "future_panels": {key: "NOT_IMPLEMENTED" for key in ("wallet_intelligence", "holders", "developer_reputation", "lineage", "migration", "security", "post_buy_monitoring")}}

    def decisions(self) -> dict[str, Any]:
        value = self._value("decisions")
        if self.run_id == self.LIVE_RUN_ID:
            value["reason_sample_size"] = 7
        return value

    def providers(self) -> dict[str, Any]:
        value = self._value("providers")
        if self.run_id == self.LIVE_RUN_ID:
            gmgn = next(item for item in value["providers"] if item["provider_name"] == "gmgn")
            gmgn.update({"status": "AVAILABLE", "attempts": 8, "successes": 8,
                         "last_success_at_utc": "2026-10-23T12:04:58Z"})
        return value

    def readiness(self) -> dict[str, Any]: return self._value("readiness")
    def outcomes(self) -> dict[str, Any]: return self._value("outcomes")

    def activity(self, limit: int = 200) -> dict[str, Any]:
        events = [
            ("fixture-event-8", "2026-10-23T12:04:59Z", "DECISION", "DECISION", "decision_gate", "WATCH"),
            ("fixture-event-7", "2026-10-23T12:04:58Z", "GMGN_ENRICHMENT", "EVIDENCE", "holder", "PARTIAL"),
            ("fixture-event-6", "2026-10-23T12:04:57Z", "RPC_SECURITY", "EVIDENCE", "security", "AVAILABLE"),
            ("fixture-event-5", "2026-10-23T12:04:56Z", "SNAPSHOT_ADDED", "EVIDENCE", "activity", "PARTIAL"),
            ("fixture-event-4", "2026-10-23T12:04:55Z", "TOKEN_DISCOVERED", "DISCOVERY", "evidence_acquisition", "CANDIDATE"),
            ("fixture-event-3", "2026-10-23T12:03:40Z", "PROVIDER_DEGRADED", "PROVIDER", "solana_rpc", "DEGRADED"),
            ("fixture-event-2", "2026-10-23T12:03:55Z", "PROVIDER_RECOVERED", "PROVIDER", "solana_rpc", "AVAILABLE"),
            ("fixture-event-1", "2026-10-23T12:00:00Z", "RUN_STATUS_CHANGE", "SYSTEM", "campaign", "LIVE"),
        ]
        payload = [{
            "event_id": event_id, "run_id": self.run_id, "timestamp": timestamp,
            "type": event_type, "category": category, "component": component,
            "token": self.payload["tokens"]["tokens"][0]["id"] if category in {"DISCOVERY", "EVIDENCE", "DECISION"} else None,
            "status": status, "reason_codes": ["FIXTURE_SYNTHETIC"],
            "source": "fixture", "detail": {"fixture_synthetic": True},
        } for event_id, timestamp, event_type, category, component, status in events]
        payload = payload[:max(1, min(int(limit), 500))]
        return {"schema_version": SCHEMA, "run_id": self.run_id,
                "status": "AVAILABLE", "count": len(payload),
                "filters": list(ACTIVITY_FILTERS), "events": payload,
                "derived": True, "bounded_limit": limit, "fixture_synthetic": True}

    def analytics(self) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA, "run_id": self.run_id, "status": "AVAILABLE",
            "rates": {"window_seconds": 300, "candidates_per_minute": .4,
                      "decisions_per_minute": .2},
            "distributions": {"decision": {"WATCH": 6, "DEFER": 1},
                              "risk": {"BLOCK": 7}},
            "coverage": {
                "holder": {"total": 7, "counts": {"PARTIAL": 7}, "coverage_ratio": 1.0},
                "security": {"total": 7, "counts": {"AVAILABLE": 7}, "coverage_ratio": 1.0},
            },
            "providers": [{"provider": "gmgn", "status": "AVAILABLE", "requests": 8,
                           "successes": 8, "failures": 0, "rate_limits": 0,
                           "latency_p50_seconds": .42, "latency_p95_seconds": .71,
                           "cache_hit_rate": .25}],
            "series": [{"timestamp": f"2026-10-23T12:{minute:02d}:00Z",
                        "candidates": index % 3, "decisions": index % 2,
                        "evidence": index + 1, "errors": 0}
                       for index, minute in enumerate(range(0, 60, 5))],
            "latest_event_at": "2026-10-23T12:04:59Z", "blocker_count": 3,
            "fixture_synthetic": True,
        }

    def coverage_timeline(self) -> dict[str, Any]:
        # Synthetic, clearly labelled fixture cells; never used in real mode.
        components = ("activity", "developer", "holder", "security", "wallet")
        buckets = []
        for index in range(12):
            values = {}
            for offset, component in enumerate(components):
                available = (index + offset) % 4
                values[component] = {
                    "counts": {"AVAILABLE": available, "MISSING": 3 - available},
                    "total": 3, "coverage_ratio": available / 3,
                }
            buckets.append({"start_utc": f"2026-10-23T12:{index * 5:02d}:00.000000Z", "components": values})
        return {"schema_version": SCHEMA, "run_id": self.run_id, "status": "AVAILABLE",
                "bucket_seconds": 300, "components": list(components), "buckets": buckets,
                "fixture_synthetic": True}

    def engines(self) -> dict[str, Any]:
        names = {
            "scanner": "Scanner", "market_intake": "Market Intake",
            "evidence_acquisition": "Evidence Acquisition", "gecko": "Gecko",
            "rpc": "RPC", "gmgn": "GMGN", "wallet_intelligence": "Wallet Intelligence",
            "dev_reputation": "Dev Reputation", "lineage": "Lineage", "cme": "CME",
            "signal_fusion": "Signal Fusion", "decision_gate": "Decision Gate",
            "risk_gate": "Risk Gate", "outcome_observer": "Outcome Observer",
            "calibration_readiness": "Calibration / Readiness",
        }
        engines = [{
            "engine_id": engine_id, "name": names[engine_id],
            "state": "MISSING" if engine_id == "cme" else "AVAILABLE",
            "last_activity_at": "2026-10-23T12:04:59Z", "count": 0 if engine_id == "cme" else 7,
            "provider": engine_id if engine_id in {"gmgn", "gecko", "rpc"} else None,
            "dependencies": list(dependencies), "latency_seconds": None,
        } for engine_id, dependencies in ENGINE_DEPENDENCIES]
        return {
            "schema_version": SCHEMA, "run_id": self.run_id, "status": "AVAILABLE",
            "engines": engines,
            "dependencies": [{"engine_id": engine_id, "depends_on": list(dependencies)}
                             for engine_id, dependencies in ENGINE_DEPENDENCIES],
            "migration_evidence": {"status": "MISSING", "count": 0,
                                   "last_activity_at": None,
                                   "message": "NO MIGRATION EVIDENCE"},
            "fixture_synthetic": True,
        }


__all__ = ["FixtureReadModelV1"]
