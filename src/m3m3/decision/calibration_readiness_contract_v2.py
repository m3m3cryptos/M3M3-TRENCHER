"""Deterministic, descriptive contract for V6.8.12 readiness reassessment.

V2 layers corpus provenance, blocker deltas and prospective evidence health on
top of the unchanged V1 acceptance policy.  It cannot authorize calibration,
paper trading or execution.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from types import MappingProxyType
from typing import Any, Mapping

from .calibration_readiness_contract_v1 import (
    CALIBRATION_READINESS_POLICY_SCHEMA_V1,
    CalibrationReadinessBlockerV1,
    CalibrationReadinessVerdictV1,
)
from .signal_contract_v1 import canonical_digest, canonical_json


CALIBRATION_READINESS_REPORT_SCHEMA_V2 = "m3m3-calibration-readiness-report/v2"
CALIBRATION_READINESS_AUDIT_SCHEMA_V2 = "m3m3-calibration-readiness-audit/v2"
BLOCKER_DIFF_STATUSES_V2 = frozenset({
    "RESOLVED", "IMPROVED", "UNCHANGED", "WORSENED", "NEW",
})
CORPUS_MODES_V2 = (
    "HISTORICAL_BASELINE", "LATEST_PROSPECTIVE_RUN", "COMBINED_ELIGIBLE_CORPUS",
)


def semantic_report_payload_v2(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Return the stable semantic payload used by the report digest."""
    semantic = {
        key: value for key, value in payload.items()
        if key not in {"generated_at_utc", "report_digest"}
    }
    dashboard = dict(semantic.get("dashboard", {}))
    dashboard.pop("last_reassessment", None)
    if dashboard:
        semantic["dashboard"] = dashboard
    return semantic


@dataclass(frozen=True)
class CalibrationReadinessReportV2:
    payload: Mapping[str, Any]

    def __post_init__(self) -> None:
        normalized = json.loads(canonical_json(dict(self.payload)))
        if normalized.get("schema_version") != CALIBRATION_READINESS_REPORT_SCHEMA_V2:
            raise ValueError("unsupported calibration-readiness report schema")
        try:
            CalibrationReadinessVerdictV1(normalized["readiness"]["verdict"])
            blockers = normalized["readiness"]["blockers"]
            if blockers != sorted(set(blockers)):
                raise ValueError("readiness blockers must be sorted and unique")
            for blocker in blockers:
                CalibrationReadinessBlockerV1(blocker)
            if normalized["acceptance_policy"]["policy_version"] != CALIBRATION_READINESS_POLICY_SCHEMA_V1:
                raise ValueError("V2 must use the unchanged V1 acceptance policy")
            views = normalized["corpus_views"]
            if list(views) != sorted(CORPUS_MODES_V2):
                raise ValueError("all deterministic corpus views are required")
            for item in normalized["blocker_diff"]:
                CalibrationReadinessBlockerV1(item["blocker_id"])
                if item["status"] not in BLOCKER_DIFF_STATUSES_V2:
                    raise ValueError("unsupported blocker diff status")
        except (KeyError, TypeError) as exc:
            raise ValueError("invalid V2 calibration-readiness report") from exc
        expected = canonical_digest(semantic_report_payload_v2(normalized))
        digest = normalized.get("report_digest")
        if digest is None:
            normalized["report_digest"] = expected
        elif digest != expected:
            raise ValueError("calibration-readiness V2 report digest mismatch")
        object.__setattr__(self, "payload", MappingProxyType(normalized))

    @property
    def report_digest(self) -> str:
        return str(self.payload["report_digest"])

    @property
    def verdict(self) -> CalibrationReadinessVerdictV1:
        return CalibrationReadinessVerdictV1(self.payload["readiness"]["verdict"])

    def to_dict(self) -> dict[str, Any]:
        return json.loads(canonical_json(dict(self.payload)))

    def to_json(self) -> str:
        return canonical_json(self.to_dict())


__all__ = [
    "BLOCKER_DIFF_STATUSES_V2", "CALIBRATION_READINESS_AUDIT_SCHEMA_V2",
    "CALIBRATION_READINESS_REPORT_SCHEMA_V2", "CORPUS_MODES_V2",
    "CalibrationReadinessReportV2", "semantic_report_payload_v2",
]
