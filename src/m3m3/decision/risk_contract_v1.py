"""Typed contracts for the deterministic V6.7.3 reflex/risk gate."""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import Enum
import json
import math
import re
from types import MappingProxyType
from typing import Any, Mapping

from .decision_contract_v1 import DecisionRiskFlagV1, DecisionStateV1, DecisionV1
from .signal_contract_v1 import canonical_digest, canonical_utc, parse_utc


RISK_GATE_INPUT_SCHEMA_V1 = "m3m3-risk-gate-input/v1"
RISK_DECISION_SCHEMA_V1 = "m3m3-risk-decision/v1"
RISK_CONTEXT_SCHEMA_V1 = "m3m3-risk-context/v1"


class RiskInputErrorV1(ValueError):
    """Risk input cannot be represented safely."""


class RiskDecisionStateV1(str, Enum):
    ALLOW = "ALLOW"
    DEFER = "DEFER"
    BLOCK = "BLOCK"


class RiskContextStatusV1(str, Enum):
    COMPLETE = "COMPLETE_RISK_CONTEXT"
    INCOMPLETE = "INCOMPLETE_RISK_CONTEXT"


class RiskMissingFieldV1(str, Enum):
    KILL_SWITCH_ENABLED = "kill_switch_enabled"
    PORTFOLIO_VALUE = "portfolio_value"
    PORTFOLIO_START_VALUE = "portfolio_start_value"
    DAILY_REALIZED_PNL = "daily_realized_pnl"
    DAILY_UNREALIZED_PNL = "daily_unrealized_pnl"
    CURRENT_TOTAL_EXPOSURE = "current_total_exposure"
    CURRENT_TOKEN_EXPOSURE = "current_token_exposure"
    POSITION_EXISTS = "position_exists"
    REQUESTED_EXPOSURE = "requested_exposure"
    LIQUIDITY = "liquidity"
    QUOTE_OBSERVED_AT = "quote_observed_at"
    EXPECTED_SLIPPAGE_BPS = "expected_slippage_bps"
    EXPECTED_PRICE_IMPACT_BPS = "expected_price_impact_bps"
    FEE_OR_GAS_ESTIMATE = "fee_or_gas_estimate"
    MARKET_SNAPSHOT_FRESHNESS = "market_snapshot_freshness"
    LIQUIDITY_SNAPSHOT_FRESHNESS = "liquidity_snapshot_freshness"
    COOLDOWN_INPUTS = "cooldown_inputs"


class FeeKindV1(str, Enum):
    SOLANA_FEE = "SOLANA_FEE"
    EVM_GAS = "EVM_GAS"
    NOT_APPLICABLE = "NOT_APPLICABLE"


class RiskReflexCodeV1(str, Enum):
    # Declaration order is the canonical reflex priority order.
    KILL_SWITCH_ACTIVE = "KILL_SWITCH_ACTIVE"
    KILL_SWITCH_UNKNOWN = "KILL_SWITCH_UNKNOWN"
    EXECUTION_DISABLED = "EXECUTION_DISABLED"
    INVALID_INPUT = "INVALID_INPUT"
    IDENTITY_MISMATCH = "IDENTITY_MISMATCH"
    FUTURE_RISK_CONTEXT = "FUTURE_RISK_CONTEXT"
    PORTFOLIO_CONTEXT_UNKNOWN = "PORTFOLIO_CONTEXT_UNKNOWN"
    POSITION_CONTEXT_UNKNOWN = "POSITION_CONTEXT_UNKNOWN"
    INVALID_PORTFOLIO_STATE = "INVALID_PORTFOLIO_STATE"
    INVALID_REQUESTED_EXPOSURE = "INVALID_REQUESTED_EXPOSURE"
    INVALID_MARKET_STATE = "INVALID_MARKET_STATE"
    SOURCE_DECISION_REJECT = "SOURCE_DECISION_REJECT"
    SOURCE_DECISION_WATCH = "SOURCE_DECISION_WATCH"
    SOURCE_CRITICAL_RISK = "SOURCE_CRITICAL_RISK"
    DAILY_LOSS_LIMIT = "DAILY_LOSS_LIMIT"
    DUPLICATE_POSITION = "DUPLICATE_POSITION"
    GLOBAL_EXPOSURE_LIMIT = "GLOBAL_EXPOSURE_LIMIT"
    TOKEN_EXPOSURE_LIMIT = "TOKEN_EXPOSURE_LIMIT"
    TOKEN_COOLDOWN = "TOKEN_COOLDOWN"
    COOLDOWN_INPUTS_UNKNOWN = "COOLDOWN_INPUTS_UNKNOWN"
    LIQUIDITY_BELOW_FLOOR = "LIQUIDITY_BELOW_FLOOR"
    LIQUIDITY_TO_POSITION_BELOW_MINIMUM = "LIQUIDITY_TO_POSITION_BELOW_MINIMUM"
    LIQUIDITY_UNKNOWN = "LIQUIDITY_UNKNOWN"
    QUOTE_STALE = "QUOTE_STALE"
    QUOTE_MISSING = "QUOTE_MISSING"
    SLIPPAGE_TOO_HIGH = "SLIPPAGE_TOO_HIGH"
    SLIPPAGE_UNKNOWN = "SLIPPAGE_UNKNOWN"
    PRICE_IMPACT_TOO_HIGH = "PRICE_IMPACT_TOO_HIGH"
    PRICE_IMPACT_UNKNOWN = "PRICE_IMPACT_UNKNOWN"
    FEE_TOO_HIGH = "FEE_TOO_HIGH"
    FEE_UNKNOWN = "FEE_UNKNOWN"
    FEE_UNIT_MISMATCH = "FEE_UNIT_MISMATCH"
    MARKET_DATA_STALE = "MARKET_DATA_STALE"
    MARKET_DATA_MISSING = "MARKET_DATA_MISSING"
    CONCENTRATION_SIZING_INVALID = "CONCENTRATION_SIZING_INVALID"


class RiskWarningCodeV1(str, Enum):
    CALIBRATION_REQUIRED = "CALIBRATION_REQUIRED"
    CHAIN_INAPPLICABLE_FEE_IGNORED = "CHAIN_INAPPLICABLE_FEE_IGNORED"


_REFLEX_ORDER = {
    code: index for index, code in enumerate(RiskReflexCodeV1)
}


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise RiskInputErrorV1(f"{name} must be a nonempty trimmed string")
    return value


def _decimal(value: Any, name: str) -> Decimal:
    if isinstance(value, bool):
        raise RiskInputErrorV1(f"{name} must be a finite decimal")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise RiskInputErrorV1(f"{name} must be a finite decimal") from exc
    if not result.is_finite():
        raise RiskInputErrorV1(f"{name} must be a finite decimal")
    return Decimal(0) if result == 0 else result


def _decimal_string(value: Decimal) -> str:
    return format(value, "f")


def _nonnegative_number(value: Any, name: str, *, optional: bool = False) -> float | None:
    if optional and value is None:
        return None
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(float(value)) or float(value) < 0):
        raise RiskInputErrorV1(f"{name} must be finite and nonnegative")
    return float(value)


def _timestamp(value: str | None) -> str | None:
    return None if value is None else canonical_utc(value)


def _sha(value: str, name: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise RiskInputErrorV1(f"{name} must be lowercase SHA-256")
    return value


@dataclass(frozen=True)
class MoneyValueV1:
    amount: Decimal
    unit: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "amount", _decimal(self.amount, "money amount"))
        unit = _text(self.unit, "money unit")
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", unit):
            raise RiskInputErrorV1("money unit must be explicit uppercase canonical text")

    def to_dict(self) -> dict[str, str]:
        return {"amount": _decimal_string(self.amount), "unit": self.unit}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "MoneyValueV1":
        return cls(value["amount"], value["unit"])


@dataclass(frozen=True)
class RiskIdentityV1:
    chain: str
    network: str
    token_address: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "chain", _text(self.chain, "chain").lower())
        object.__setattr__(self, "network", _text(self.network, "network").lower())
        _text(self.token_address, "token_address")

    def to_dict(self) -> dict[str, str]:
        return {
            "chain": self.chain, "network": self.network,
            "token_address": self.token_address,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "RiskIdentityV1":
        return cls(value["chain"], value["network"], value["token_address"])


@dataclass(frozen=True)
class SystemRiskContextV1:
    kill_switch_enabled: bool
    execution_enabled: bool
    schema_version: str = RISK_CONTEXT_SCHEMA_V1

    def __post_init__(self) -> None:
        if type(self.kill_switch_enabled) is not bool or type(self.execution_enabled) is not bool:
            raise RiskInputErrorV1("system risk flags must be booleans")
        if self.schema_version != RISK_CONTEXT_SCHEMA_V1:
            raise RiskInputErrorV1("unsupported system risk context schema")

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SystemRiskContextV1":
        return cls(
            value["kill_switch_enabled"], value["execution_enabled"],
            value.get("schema_version", RISK_CONTEXT_SCHEMA_V1),
        )


@dataclass(frozen=True)
class PortfolioRiskContextV1:
    portfolio_value: MoneyValueV1
    portfolio_start_value: MoneyValueV1
    current_total_exposure: MoneyValueV1
    daily_realized_pnl: MoneyValueV1
    daily_unrealized_pnl: MoneyValueV1
    schema_version: str = RISK_CONTEXT_SCHEMA_V1

    def __post_init__(self) -> None:
        for name in (
            "portfolio_value", "portfolio_start_value", "current_total_exposure",
            "daily_realized_pnl", "daily_unrealized_pnl",
        ):
            if not isinstance(getattr(self, name), MoneyValueV1):
                raise RiskInputErrorV1(f"{name} must be MoneyValueV1")
        if self.schema_version != RISK_CONTEXT_SCHEMA_V1:
            raise RiskInputErrorV1("unsupported portfolio risk context schema")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            **{
                name: getattr(self, name).to_dict()
                for name in (
                    "portfolio_value", "portfolio_start_value", "current_total_exposure",
                    "daily_realized_pnl", "daily_unrealized_pnl",
                )
            },
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "PortfolioRiskContextV1":
        return cls(
            *(MoneyValueV1.from_dict(value[name]) for name in (
                "portfolio_value", "portfolio_start_value", "current_total_exposure",
                "daily_realized_pnl", "daily_unrealized_pnl",
            )),
            schema_version=value.get("schema_version", RISK_CONTEXT_SCHEMA_V1),
        )


@dataclass(frozen=True)
class MarketRiskContextV1:
    identity: RiskIdentityV1
    liquidity: MoneyValueV1 | None
    quote_observed_at_utc: str | None
    market_observed_at_utc: str | None
    liquidity_observed_at_utc: str | None
    expected_slippage_bps: float | None
    expected_price_impact_bps: float | None
    fee_kind: FeeKindV1
    fee_cost: MoneyValueV1 | None
    fee_to_position_ratio: float | None
    schema_version: str = RISK_CONTEXT_SCHEMA_V1

    def __post_init__(self) -> None:
        if not isinstance(self.identity, RiskIdentityV1):
            raise RiskInputErrorV1("market identity must be RiskIdentityV1")
        if self.liquidity is not None and not isinstance(self.liquidity, MoneyValueV1):
            raise RiskInputErrorV1("liquidity must be MoneyValueV1 or None")
        for name in (
            "quote_observed_at_utc", "market_observed_at_utc",
            "liquidity_observed_at_utc",
        ):
            object.__setattr__(self, name, _timestamp(getattr(self, name)))
        for name in (
            "expected_slippage_bps", "expected_price_impact_bps",
            "fee_to_position_ratio",
        ):
            object.__setattr__(self, name, _nonnegative_number(
                getattr(self, name), name, optional=True,
            ))
        if not isinstance(self.fee_kind, FeeKindV1):
            object.__setattr__(self, "fee_kind", FeeKindV1(self.fee_kind))
        if self.fee_cost is not None and not isinstance(self.fee_cost, MoneyValueV1):
            raise RiskInputErrorV1("fee_cost must be MoneyValueV1 or None")
        if self.fee_kind is FeeKindV1.NOT_APPLICABLE and (
            self.fee_cost is not None or self.fee_to_position_ratio is not None
        ):
            raise RiskInputErrorV1("NOT_APPLICABLE fee context cannot carry a fee")
        if self.schema_version != RISK_CONTEXT_SCHEMA_V1:
            raise RiskInputErrorV1("unsupported market risk context schema")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "identity": self.identity.to_dict(),
            "liquidity": None if self.liquidity is None else self.liquidity.to_dict(),
            "quote_observed_at_utc": self.quote_observed_at_utc,
            "market_observed_at_utc": self.market_observed_at_utc,
            "liquidity_observed_at_utc": self.liquidity_observed_at_utc,
            "expected_slippage_bps": self.expected_slippage_bps,
            "expected_price_impact_bps": self.expected_price_impact_bps,
            "fee_kind": self.fee_kind.value,
            "fee_cost": None if self.fee_cost is None else self.fee_cost.to_dict(),
            "fee_to_position_ratio": self.fee_to_position_ratio,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "MarketRiskContextV1":
        return cls(
            RiskIdentityV1.from_dict(value["identity"]),
            None if value.get("liquidity") is None else MoneyValueV1.from_dict(value["liquidity"]),
            value.get("quote_observed_at_utc"), value.get("market_observed_at_utc"),
            value.get("liquidity_observed_at_utc"), value.get("expected_slippage_bps"),
            value.get("expected_price_impact_bps"), FeeKindV1(value["fee_kind"]),
            None if value.get("fee_cost") is None else MoneyValueV1.from_dict(value["fee_cost"]),
            value.get("fee_to_position_ratio"),
            value.get("schema_version", RISK_CONTEXT_SCHEMA_V1),
        )


@dataclass(frozen=True)
class PositionRiskContextV1:
    identity: RiskIdentityV1
    requested_exposure: MoneyValueV1
    current_token_exposure: MoneyValueV1
    position_exists: bool
    last_exit_at_utc: str | None = None
    last_reject_at_utc: str | None = None
    last_risk_block_at_utc: str | None = None
    schema_version: str = RISK_CONTEXT_SCHEMA_V1

    def __post_init__(self) -> None:
        if not isinstance(self.identity, RiskIdentityV1):
            raise RiskInputErrorV1("position identity must be RiskIdentityV1")
        if not isinstance(self.requested_exposure, MoneyValueV1):
            raise RiskInputErrorV1("requested_exposure must be MoneyValueV1")
        if not isinstance(self.current_token_exposure, MoneyValueV1):
            raise RiskInputErrorV1("current_token_exposure must be MoneyValueV1")
        if type(self.position_exists) is not bool:
            raise RiskInputErrorV1("position_exists must be boolean")
        for name in (
            "last_exit_at_utc", "last_reject_at_utc", "last_risk_block_at_utc",
        ):
            object.__setattr__(self, name, _timestamp(getattr(self, name)))
        if self.schema_version != RISK_CONTEXT_SCHEMA_V1:
            raise RiskInputErrorV1("unsupported position risk context schema")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "identity": self.identity.to_dict(),
            "requested_exposure": self.requested_exposure.to_dict(),
            "current_token_exposure": self.current_token_exposure.to_dict(),
            "position_exists": self.position_exists,
            "last_exit_at_utc": self.last_exit_at_utc,
            "last_reject_at_utc": self.last_reject_at_utc,
            "last_risk_block_at_utc": self.last_risk_block_at_utc,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "PositionRiskContextV1":
        return cls(
            RiskIdentityV1.from_dict(value["identity"]),
            MoneyValueV1.from_dict(value["requested_exposure"]),
            MoneyValueV1.from_dict(value["current_token_exposure"]),
            value["position_exists"], value.get("last_exit_at_utc"),
            value.get("last_reject_at_utc"), value.get("last_risk_block_at_utc"),
            value.get("schema_version", RISK_CONTEXT_SCHEMA_V1),
        )


@dataclass(frozen=True)
class RiskGateInputV1:
    decision: DecisionV1
    evaluated_at_utc: str
    system: SystemRiskContextV1 | None
    portfolio: PortfolioRiskContextV1 | None
    market: MarketRiskContextV1 | None
    position: PositionRiskContextV1 | None
    policy_version: str
    schema_version: str = RISK_GATE_INPUT_SCHEMA_V1
    context_status: RiskContextStatusV1 = RiskContextStatusV1.COMPLETE
    missing_fields: tuple[RiskMissingFieldV1, ...] = ()
    context_id: str | None = None
    context_available_at_utc: str | None = None
    context_source_version: str | None = None
    known_fields: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.decision, DecisionV1):
            raise RiskInputErrorV1("decision must be DecisionV1")
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        if not isinstance(self.context_status, RiskContextStatusV1):
            object.__setattr__(self, "context_status", RiskContextStatusV1(
                self.context_status
            ))
        for name, expected in (
            ("system", SystemRiskContextV1), ("portfolio", PortfolioRiskContextV1),
            ("market", MarketRiskContextV1), ("position", PositionRiskContextV1),
        ):
            value = getattr(self, name)
            if value is not None and not isinstance(value, expected):
                raise RiskInputErrorV1(f"{name} has the wrong risk context type")
        missing = tuple(sorted(
            {RiskMissingFieldV1(value) for value in self.missing_fields},
            key=lambda value: value.value,
        ))
        object.__setattr__(self, "missing_fields", missing)
        if self.context_status is RiskContextStatusV1.COMPLETE:
            if any(value is None for value in (
                self.system, self.portfolio, self.market, self.position,
            )):
                raise RiskInputErrorV1("complete risk input requires every context")
            if missing:
                raise RiskInputErrorV1("complete risk input cannot declare missing fields")
        else:
            if not missing:
                raise RiskInputErrorV1("incomplete risk input requires missing fields")
            if self.context_id is None:
                raise RiskInputErrorV1("incomplete risk input requires context identity")
            _sha(self.context_id, "context_id")
            if self.context_available_at_utc is None:
                raise RiskInputErrorV1("incomplete risk input requires availability time")
            object.__setattr__(self, "context_available_at_utc", canonical_utc(
                self.context_available_at_utc
            ))
            if parse_utc(self.context_available_at_utc) > parse_utc(
                self.evaluated_at_utc
            ):
                raise RiskInputErrorV1("future incomplete risk context")
            _text(self.context_source_version, "context_source_version")
        known = dict(self.known_fields)
        try:
            canonical_digest(known)
        except (TypeError, ValueError) as exc:
            raise RiskInputErrorV1("known risk fields must be canonical JSON") from exc
        object.__setattr__(self, "known_fields", MappingProxyType(known))
        _text(self.policy_version, "policy_version")
        if self.schema_version != RISK_GATE_INPUT_SCHEMA_V1:
            raise RiskInputErrorV1("unsupported risk gate input schema")

    def to_dict(self) -> dict[str, Any]:
        result = {
            "schema_version": self.schema_version,
            "decision": self.decision.to_dict(),
            "evaluated_at_utc": self.evaluated_at_utc,
            "system": None if self.system is None else self.system.to_dict(),
            "portfolio": None if self.portfolio is None else self.portfolio.to_dict(),
            "market": None if self.market is None else self.market.to_dict(),
            "position": None if self.position is None else self.position.to_dict(),
            "policy_version": self.policy_version,
        }
        if self.context_status is RiskContextStatusV1.INCOMPLETE:
            result["context"] = {
                "status": self.context_status.value,
                "missing_fields": [value.value for value in self.missing_fields],
                "context_id": self.context_id,
                "available_at_utc": self.context_available_at_utc,
                "source_version": self.context_source_version,
                "known_fields": dict(self.known_fields),
            }
        return result

    @property
    def input_digest(self) -> str:
        payload = {
            "schema_version": self.schema_version,
            "source_decision_digest": self.decision.decision_digest,
            "evaluated_at_utc": self.evaluated_at_utc,
            "system": None if self.system is None else self.system.to_dict(),
            "portfolio": None if self.portfolio is None else self.portfolio.to_dict(),
            "market": None if self.market is None else self.market.to_dict(),
            "position": None if self.position is None else self.position.to_dict(),
            "policy_version": self.policy_version,
        }
        if self.context_status is RiskContextStatusV1.INCOMPLETE:
            payload["context"] = self.to_dict()["context"]
        return canonical_digest(payload)

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(), sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        )

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "RiskGateInputV1":
        context = value.get("context", {})
        return cls(
            DecisionV1.from_dict(value["decision"]), value["evaluated_at_utc"],
            None if value.get("system") is None else SystemRiskContextV1.from_dict(
                value["system"]
            ),
            None if value.get("portfolio") is None else PortfolioRiskContextV1.from_dict(
                value["portfolio"]
            ),
            None if value.get("market") is None else MarketRiskContextV1.from_dict(
                value["market"]
            ),
            None if value.get("position") is None else PositionRiskContextV1.from_dict(
                value["position"]
            ),
            value["policy_version"],
            value.get("schema_version", RISK_GATE_INPUT_SCHEMA_V1),
            RiskContextStatusV1(context.get(
                "status", RiskContextStatusV1.COMPLETE.value,
            )),
            tuple(RiskMissingFieldV1(item) for item in context.get(
                "missing_fields", (),
            )),
            context.get("context_id"), context.get("available_at_utc"),
            context.get("source_version"), context.get("known_fields", {}),
        )

    @classmethod
    def from_json(cls, value: str) -> "RiskGateInputV1":
        return cls.from_dict(json.loads(value))


@dataclass(frozen=True)
class RiskMetricsV1:
    requested_exposure: MoneyValueV1 | None
    current_token_exposure: MoneyValueV1 | None
    current_total_exposure: MoneyValueV1 | None
    daily_realized_pnl: MoneyValueV1 | None
    daily_unrealized_pnl: MoneyValueV1 | None
    liquidity: MoneyValueV1 | None
    expected_slippage_bps: float | None
    expected_price_impact_bps: float | None
    gas_cost: MoneyValueV1 | None
    gas_cost_ratio: float | None
    quote_age_seconds: float | None
    position_exists: bool | None
    cooldown_remaining: float | None
    context_status: RiskContextStatusV1 = RiskContextStatusV1.COMPLETE
    missing_fields: tuple[RiskMissingFieldV1, ...] = ()

    def __post_init__(self) -> None:
        for name in (
            "requested_exposure", "current_token_exposure", "current_total_exposure",
            "daily_realized_pnl", "daily_unrealized_pnl",
        ):
            value = getattr(self, name)
            if value is not None and not isinstance(value, MoneyValueV1):
                raise RiskInputErrorV1(f"metric {name} must be MoneyValueV1 or None")
        for name in ("liquidity", "gas_cost"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, MoneyValueV1):
                raise RiskInputErrorV1(f"metric {name} must be MoneyValueV1 or None")
        for name in (
            "expected_slippage_bps", "expected_price_impact_bps", "gas_cost_ratio",
            "quote_age_seconds",
        ):
            object.__setattr__(self, name, _nonnegative_number(
                getattr(self, name), name, optional=True,
            ))
        object.__setattr__(self, "cooldown_remaining", _nonnegative_number(
            self.cooldown_remaining, "cooldown_remaining", optional=True,
        ))
        if self.position_exists is not None and type(self.position_exists) is not bool:
            raise RiskInputErrorV1("position_exists metric must be boolean or None")
        if not isinstance(self.context_status, RiskContextStatusV1):
            object.__setattr__(self, "context_status", RiskContextStatusV1(
                self.context_status
            ))
        missing = tuple(sorted(
            {RiskMissingFieldV1(value) for value in self.missing_fields},
            key=lambda value: value.value,
        ))
        object.__setattr__(self, "missing_fields", missing)
        mandatory = (
            self.requested_exposure, self.current_token_exposure,
            self.current_total_exposure, self.daily_realized_pnl,
            self.daily_unrealized_pnl, self.position_exists,
            self.cooldown_remaining,
        )
        if self.context_status is RiskContextStatusV1.COMPLETE:
            if any(value is None for value in mandatory) or missing:
                raise RiskInputErrorV1("complete risk metrics require complete values")
        elif not missing:
            raise RiskInputErrorV1("incomplete risk metrics require missing fields")

    def to_dict(self) -> dict[str, Any]:
        result = {}
        for name in (
            "requested_exposure", "current_token_exposure", "current_total_exposure",
            "daily_realized_pnl", "daily_unrealized_pnl", "liquidity", "gas_cost",
        ):
            value = getattr(self, name)
            result[name] = None if value is None else value.to_dict()
        result.update({
            "expected_slippage_bps": self.expected_slippage_bps,
            "expected_price_impact_bps": self.expected_price_impact_bps,
            "gas_cost_ratio": self.gas_cost_ratio,
            "quote_age_seconds": self.quote_age_seconds,
            "position_exists": self.position_exists,
            "cooldown_remaining": self.cooldown_remaining,
        })
        if self.context_status is RiskContextStatusV1.INCOMPLETE:
            result.update({
                "context_status": self.context_status.value,
                "missing_fields": [value.value for value in self.missing_fields],
            })
        return result

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "RiskMetricsV1":
        def money(name: str) -> MoneyValueV1 | None:
            return None if value.get(name) is None else MoneyValueV1.from_dict(value[name])

        return cls(
            money("requested_exposure"), money("current_token_exposure"),
            money("current_total_exposure"), money("daily_realized_pnl"),
            money("daily_unrealized_pnl"), money("liquidity"),
            value.get("expected_slippage_bps"), value.get("expected_price_impact_bps"),
            money("gas_cost"), value.get("gas_cost_ratio"),
            value.get("quote_age_seconds"), value["position_exists"],
            value["cooldown_remaining"],
            RiskContextStatusV1(value.get(
                "context_status", RiskContextStatusV1.COMPLETE.value,
            )),
            tuple(RiskMissingFieldV1(item) for item in value.get(
                "missing_fields", (),
            )),
        )


@dataclass(frozen=True)
class RiskDecisionV1:
    chain: str
    network: str
    token_address: str
    evaluation_id: str
    evaluated_at_utc: str
    decision: RiskDecisionStateV1
    analytical_decision: DecisionStateV1
    reflex_codes: tuple[RiskReflexCodeV1, ...]
    blocking_codes: tuple[RiskReflexCodeV1, ...]
    defer_codes: tuple[RiskReflexCodeV1, ...]
    warnings: tuple[RiskWarningCodeV1, ...]
    source_risk_flags: tuple[DecisionRiskFlagV1, ...]
    metrics: RiskMetricsV1
    policy_thresholds: Mapping[str, Any]
    source_decision_digest: str
    policy_version: str
    policy_digest: str
    input_digest: str
    risk_decision_digest: str
    decision_latency_ms: float
    schema_version: str = RISK_DECISION_SCHEMA_V1

    def __post_init__(self) -> None:
        for name in ("chain", "network", "token_address", "evaluation_id", "policy_version"):
            _text(getattr(self, name), name)
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        if not isinstance(self.decision, RiskDecisionStateV1):
            object.__setattr__(self, "decision", RiskDecisionStateV1(self.decision))
        if not isinstance(self.analytical_decision, DecisionStateV1):
            object.__setattr__(self, "analytical_decision", DecisionStateV1(
                self.analytical_decision
            ))

        def reflexes(values: tuple[RiskReflexCodeV1, ...]) -> tuple[RiskReflexCodeV1, ...]:
            return tuple(sorted(
                {RiskReflexCodeV1(value) for value in values},
                key=lambda value: _REFLEX_ORDER[value],
            ))

        object.__setattr__(self, "reflex_codes", reflexes(self.reflex_codes))
        object.__setattr__(self, "blocking_codes", reflexes(self.blocking_codes))
        object.__setattr__(self, "defer_codes", reflexes(self.defer_codes))
        categorized_codes = set(self.blocking_codes) | set(self.defer_codes)
        if not categorized_codes <= set(self.reflex_codes):
            raise RiskInputErrorV1("blocking/defer codes must be present in reflex codes")
        if self.decision is RiskDecisionStateV1.ALLOW and (
            self.blocking_codes or self.defer_codes
        ):
            raise RiskInputErrorV1("ALLOW cannot contain blocking or defer codes")
        if self.decision is RiskDecisionStateV1.DEFER and (
            self.blocking_codes or not self.defer_codes
        ):
            raise RiskInputErrorV1("DEFER requires defer codes and no blocking codes")
        if self.decision is RiskDecisionStateV1.BLOCK and not self.blocking_codes:
            raise RiskInputErrorV1("BLOCK requires at least one blocking code")
        if (
            self.analytical_decision is DecisionStateV1.REJECT
            and self.decision is not RiskDecisionStateV1.BLOCK
        ):
            raise RiskInputErrorV1("source REJECT must remain BLOCK")
        if (
            self.analytical_decision is DecisionStateV1.WATCH
            and self.decision is RiskDecisionStateV1.ALLOW
        ):
            raise RiskInputErrorV1("source WATCH cannot become ALLOW")
        object.__setattr__(self, "warnings", tuple(sorted(
            {RiskWarningCodeV1(value) for value in self.warnings}, key=lambda value: value.value,
        )))
        object.__setattr__(self, "source_risk_flags", tuple(sorted(
            {DecisionRiskFlagV1(value) for value in self.source_risk_flags},
            key=lambda value: value.value,
        )))
        if not isinstance(self.metrics, RiskMetricsV1):
            raise RiskInputErrorV1("metrics must be RiskMetricsV1")
        thresholds = dict(self.policy_thresholds)
        try:
            canonical_digest(thresholds)
        except (TypeError, ValueError) as exc:
            raise RiskInputErrorV1("policy thresholds must be canonical JSON") from exc
        object.__setattr__(self, "policy_thresholds", dict(sorted(thresholds.items())))
        for name in (
            "source_decision_digest", "policy_digest", "input_digest",
        ):
            _sha(getattr(self, name), name)
        if self.risk_decision_digest:
            _sha(self.risk_decision_digest, "risk_decision_digest")
        if (isinstance(self.decision_latency_ms, bool)
                or not isinstance(self.decision_latency_ms, (int, float))
                or not math.isfinite(float(self.decision_latency_ms))
                or float(self.decision_latency_ms) < 0):
            raise RiskInputErrorV1("decision latency must be finite and nonnegative")
        object.__setattr__(self, "decision_latency_ms", round(
            float(self.decision_latency_ms), 6,
        ))
        if self.schema_version != RISK_DECISION_SCHEMA_V1:
            raise RiskInputErrorV1("unsupported risk decision schema")
        if (
            self.risk_decision_digest
            and self.risk_decision_digest != self.calculated_risk_decision_digest
        ):
            raise RiskInputErrorV1("risk decision digest mismatch")

    def to_dict(self, *, semantic: bool = False) -> dict[str, Any]:
        result = {
            "schema_version": self.schema_version,
            "identity": {
                "chain": self.chain, "network": self.network,
                "token_address": self.token_address,
                "evaluation_id": self.evaluation_id,
                "evaluated_at_utc": self.evaluated_at_utc,
            },
            "decision": self.decision.value,
            "analytical_decision": self.analytical_decision.value,
            "risk": {
                "reflex_codes": [value.value for value in self.reflex_codes],
                "blocking_codes": [value.value for value in self.blocking_codes],
                "defer_codes": [value.value for value in self.defer_codes],
                "warnings": [value.value for value in self.warnings],
                "source_risk_flags": [value.value for value in self.source_risk_flags],
            },
            "metrics": self.metrics.to_dict(),
            "policy_thresholds": dict(self.policy_thresholds),
            "provenance": {
                "source_decision_digest": self.source_decision_digest,
                "policy_version": self.policy_version,
                "policy_digest": self.policy_digest,
                "input_digest": self.input_digest,
            },
        }
        if not semantic:
            result["provenance"]["risk_decision_digest"] = self.risk_decision_digest
            result["observability"] = {"decision_latency_ms": self.decision_latency_ms}
        return result

    @property
    def calculated_risk_decision_digest(self) -> str:
        return canonical_digest(self.to_dict(semantic=True))

    def validate_digest(self) -> None:
        if self.risk_decision_digest != self.calculated_risk_decision_digest:
            raise RiskInputErrorV1("risk decision digest mismatch")

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(), sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        )

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "RiskDecisionV1":
        identity = value["identity"]
        risk = value["risk"]
        provenance = value["provenance"]
        return cls(
            identity["chain"], identity["network"], identity["token_address"],
            identity["evaluation_id"], identity["evaluated_at_utc"],
            RiskDecisionStateV1(value["decision"]),
            DecisionStateV1(value["analytical_decision"]),
            tuple(RiskReflexCodeV1(item) for item in risk["reflex_codes"]),
            tuple(RiskReflexCodeV1(item) for item in risk["blocking_codes"]),
            tuple(RiskReflexCodeV1(item) for item in risk["defer_codes"]),
            tuple(RiskWarningCodeV1(item) for item in risk["warnings"]),
            tuple(DecisionRiskFlagV1(item) for item in risk.get("source_risk_flags", ())),
            RiskMetricsV1.from_dict(value["metrics"]), value["policy_thresholds"],
            provenance["source_decision_digest"], provenance["policy_version"],
            provenance["policy_digest"], provenance["input_digest"],
            provenance["risk_decision_digest"],
            value.get("observability", {}).get("decision_latency_ms", 0.0),
            value.get("schema_version", RISK_DECISION_SCHEMA_V1),
        )

    @classmethod
    def from_json(cls, value: str) -> "RiskDecisionV1":
        result = cls.from_dict(json.loads(value))
        result.validate_digest()
        return result


__all__ = [
    "FeeKindV1", "MarketRiskContextV1", "MoneyValueV1",
    "PortfolioRiskContextV1", "PositionRiskContextV1", "RiskDecisionStateV1",
    "RiskContextStatusV1", "RiskDecisionV1", "RiskGateInputV1", "RiskIdentityV1",
    "RiskInputErrorV1", "RiskMissingFieldV1",
    "RiskMetricsV1", "RiskReflexCodeV1", "RiskWarningCodeV1",
    "SystemRiskContextV1",
]
