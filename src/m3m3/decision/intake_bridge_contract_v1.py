"""Typed contracts for the V6.8.1a durable decision intake bridge."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import math
from pathlib import Path
from typing import Any

from .risk_contract_v1 import (
    MoneyValueV1, PortfolioRiskContextV1, RiskMissingFieldV1,
)
from .signal_contract_v1 import canonical_digest, canonical_utc


INTAKE_BRIDGE_SCHEMA_V1 = "m3m3-durable-decision-intake-bridge/v1"
INTAKE_BRIDGE_POLICY_V1 = "m3m3-durable-decision-intake-policy/v1"
SHADOW_RISK_SEED_SCHEMA_V1 = "m3m3-shadow-risk-seed/v1"


class DecisionIntakeSourceV1(str, Enum):
    CANONICAL_EVENTS = "CANONICAL_EVENTS"
    CANONICAL_TRADES = "CANONICAL_TRADES"
    MARKET_WATCHES = "MARKET_WATCHES"
    LINEAGE = "LINEAGE"
    FUSED_SNAPSHOTS = "FUSED_SNAPSHOTS"
    SOURCE_HISTORY = "SOURCE_HISTORY"


class DecisionIntakeWarningCodeV1(str, Enum):
    SOURCE_DB_UNAVAILABLE = "SOURCE_DB_UNAVAILABLE"
    SOURCE_SCHEMA_MISMATCH = "SOURCE_SCHEMA_MISMATCH"
    INTAKE_BACKLOG_GROWING = "INTAKE_BACKLOG_GROWING"
    INTAKE_PAUSED = "INTAKE_PAUSED"
    TRIGGER_IDENTITY_INVALID = "TRIGGER_IDENTITY_INVALID"
    SOURCE_HISTORY_CAPTURE_FAILED = "SOURCE_HISTORY_CAPTURE_FAILED"
    RISK_CONTEXT_INCOMPLETE = "RISK_CONTEXT_INCOMPLETE"
    POINT_IN_TIME_REJECTED = "POINT_IN_TIME_REJECTED"
    DOWNSTREAM_QUEUE_FULL = "DOWNSTREAM_QUEUE_FULL"
    TRIGGER_PUBLICATION_RETRY = "TRIGGER_PUBLICATION_RETRY"


def _positive_integer(value: Any, name: str, *, zero: bool = False) -> int:
    minimum = 0 if zero else 1
    if type(value) is not int or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return value


@dataclass(frozen=True)
class DurableDecisionIntakeSourcePathsV1:
    canonical_events: Path | None = None
    canonical_trades: Path | None = None
    market_watches: Path | None = None
    lineage: Path | None = None
    fused_snapshots: Path | None = None
    source_history: Path | None = None

    def __post_init__(self) -> None:
        for name, value in self.__dict__.items():
            if value is not None:
                object.__setattr__(self, name, Path(value).resolve())

    def configured(self) -> tuple[tuple[DecisionIntakeSourceV1, Path], ...]:
        mapping = (
            (DecisionIntakeSourceV1.CANONICAL_EVENTS, self.canonical_events),
            (DecisionIntakeSourceV1.CANONICAL_TRADES, self.canonical_trades),
            (DecisionIntakeSourceV1.MARKET_WATCHES, self.market_watches),
            (DecisionIntakeSourceV1.LINEAGE, self.lineage),
            (DecisionIntakeSourceV1.FUSED_SNAPSHOTS, self.fused_snapshots),
            (DecisionIntakeSourceV1.SOURCE_HISTORY, self.source_history),
        )
        return tuple((kind, path) for kind, path in mapping if path is not None)


@dataclass(frozen=True)
class DurableDecisionIntakePolicyV1:
    batch_per_source: int = 100
    max_rows_per_cycle: int = 500
    downstream_pending_limit: int = 1_000
    market_material_change_bps: float = 100.0
    warning_repeat_cycles: int = 3
    warning_cooldown_cycles: int = 30
    trigger_watch_creation: bool = True
    trigger_every_snapshot: bool = False
    policy_version: str = INTAKE_BRIDGE_POLICY_V1

    def __post_init__(self) -> None:
        for name in (
            "batch_per_source", "max_rows_per_cycle", "downstream_pending_limit",
            "warning_repeat_cycles", "warning_cooldown_cycles",
        ):
            _positive_integer(getattr(self, name), name)
        if self.batch_per_source > self.max_rows_per_cycle:
            raise ValueError("per-source batch cannot exceed the cycle limit")
        value = self.market_material_change_bps
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(float(value)) or float(value) < 0:
            raise ValueError("market material change threshold must be nonnegative")
        object.__setattr__(self, "market_material_change_bps", float(value))
        for name in ("trigger_watch_creation", "trigger_every_snapshot"):
            if type(getattr(self, name)) is not bool:
                raise ValueError(f"{name} must be boolean")
        if not isinstance(self.policy_version, str) or not self.policy_version:
            raise ValueError("policy version required")

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


@dataclass(frozen=True)
class ShadowRiskSeedV1:
    """Explicit shadow simulation inputs; absent fields remain unavailable."""

    kill_switch_enabled: bool | None = None
    portfolio: PortfolioRiskContextV1 | None = None
    requested_exposure: MoneyValueV1 | None = None
    current_token_exposure: MoneyValueV1 | None = None
    position_exists: bool | None = None
    last_exit_at_utc: str | None = None
    last_reject_at_utc: str | None = None
    last_risk_block_at_utc: str | None = None
    source_identity: str = "SHADOW_SIMULATED"
    schema_version: str = SHADOW_RISK_SEED_SCHEMA_V1

    def __post_init__(self) -> None:
        if self.kill_switch_enabled is not None and type(self.kill_switch_enabled) is not bool:
            raise ValueError("kill switch state must be explicit boolean or unavailable")
        if self.portfolio is not None and not isinstance(
            self.portfolio, PortfolioRiskContextV1
        ):
            raise ValueError("validated portfolio context required")
        for name in ("requested_exposure", "current_token_exposure"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, MoneyValueV1):
                raise ValueError(f"{name} must be explicit MoneyValueV1")
        if self.position_exists is not None and type(self.position_exists) is not bool:
            raise ValueError("position existence must be explicit boolean or unavailable")
        for name in ("last_exit_at_utc", "last_reject_at_utc", "last_risk_block_at_utc"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, canonical_utc(value))
        if self.source_identity != "SHADOW_SIMULATED":
            raise ValueError("shadow risk seed must identify SHADOW_SIMULATED provenance")
        if self.schema_version != SHADOW_RISK_SEED_SCHEMA_V1:
            raise ValueError("unsupported shadow risk seed schema")

    @property
    def complete(self) -> bool:
        return all(value is not None for value in (
            self.kill_switch_enabled, self.portfolio, self.requested_exposure,
            self.current_token_exposure, self.position_exists,
        ))

    def missing_fields(self) -> tuple[str, ...]:
        missing: list[RiskMissingFieldV1] = []
        if self.kill_switch_enabled is None:
            missing.append(RiskMissingFieldV1.KILL_SWITCH_ENABLED)
        if self.portfolio is None:
            missing.extend((
                RiskMissingFieldV1.PORTFOLIO_VALUE,
                RiskMissingFieldV1.PORTFOLIO_START_VALUE,
                RiskMissingFieldV1.DAILY_REALIZED_PNL,
                RiskMissingFieldV1.DAILY_UNREALIZED_PNL,
                RiskMissingFieldV1.CURRENT_TOTAL_EXPOSURE,
            ))
        if self.requested_exposure is None:
            missing.append(RiskMissingFieldV1.REQUESTED_EXPOSURE)
        if self.current_token_exposure is None:
            missing.append(RiskMissingFieldV1.CURRENT_TOKEN_EXPOSURE)
        if self.position_exists is None:
            missing.extend((
                RiskMissingFieldV1.POSITION_EXISTS,
                RiskMissingFieldV1.COOLDOWN_INPUTS,
            ))
        return tuple(sorted({field.value for field in missing}))

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "source_identity": self.source_identity,
            "kill_switch_enabled": self.kill_switch_enabled,
            "portfolio": None if self.portfolio is None else self.portfolio.to_dict(),
            "requested_exposure": None if self.requested_exposure is None
            else self.requested_exposure.to_dict(),
            "current_token_exposure": None if self.current_token_exposure is None
            else self.current_token_exposure.to_dict(),
            "position_exists": self.position_exists,
            "last_exit_at_utc": self.last_exit_at_utc,
            "last_reject_at_utc": self.last_reject_at_utc,
            "last_risk_block_at_utc": self.last_risk_block_at_utc,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ShadowRiskSeedV1":
        if not isinstance(value, dict):
            raise ValueError("shadow risk seed must be an object")
        allowed = {
            "schema_version", "source_identity", "kill_switch_enabled",
            "portfolio", "requested_exposure", "current_token_exposure",
            "position_exists", "last_exit_at_utc", "last_reject_at_utc",
            "last_risk_block_at_utc",
        }
        if set(value) - allowed:
            raise ValueError("shadow risk seed contains unsupported fields")
        return cls(
            kill_switch_enabled=value.get("kill_switch_enabled"),
            portfolio=None if value.get("portfolio") is None
            else PortfolioRiskContextV1.from_dict(value["portfolio"]),
            requested_exposure=None if value.get("requested_exposure") is None
            else MoneyValueV1.from_dict(value["requested_exposure"]),
            current_token_exposure=None
            if value.get("current_token_exposure") is None
            else MoneyValueV1.from_dict(value["current_token_exposure"]),
            position_exists=value.get("position_exists"),
            last_exit_at_utc=value.get("last_exit_at_utc"),
            last_reject_at_utc=value.get("last_reject_at_utc"),
            last_risk_block_at_utc=value.get("last_risk_block_at_utc"),
            source_identity=value.get("source_identity", "SHADOW_SIMULATED"),
            schema_version=value.get("schema_version", SHADOW_RISK_SEED_SCHEMA_V1),
        )

    @property
    def seed_digest(self) -> str:
        return canonical_digest(self.to_dict())


__all__ = [
    "INTAKE_BRIDGE_POLICY_V1", "INTAKE_BRIDGE_SCHEMA_V1",
    "SHADOW_RISK_SEED_SCHEMA_V1", "DecisionIntakeSourceV1",
    "DecisionIntakeWarningCodeV1", "DurableDecisionIntakePolicyV1",
    "DurableDecisionIntakeSourcePathsV1", "ShadowRiskSeedV1",
]
