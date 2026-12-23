"""Pure, deterministic V6.7.3 reflex/risk gate."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import re
import time
from typing import Any, Mapping

from .decision_contract_v1 import DecisionRiskFlagV1, DecisionStateV1
from .risk_contract_v1 import (
    FeeKindV1, RiskContextStatusV1, RiskDecisionStateV1, RiskDecisionV1,
    RiskGateInputV1, RiskInputErrorV1, RiskMetricsV1, RiskMissingFieldV1,
    RiskReflexCodeV1, RiskWarningCodeV1,
)
from .risk_policy_v1 import RiskPolicyErrorV1, RiskPolicyV1
from .signal_contract_v1 import parse_utc


_CRITICAL_SOURCE_RISKS = frozenset({
    DecisionRiskFlagV1.AUTHORITY_SECURITY_HAZARD,
    DecisionRiskFlagV1.INPUT_INTEGRITY_FAILURE,
    DecisionRiskFlagV1.KNOWN_DEVELOPER_RUG_PATTERN,
    DecisionRiskFlagV1.LIQUIDITY_BELOW_HARD_FLOOR,
    DecisionRiskFlagV1.SYNCHRONIZED_WALLET_CLUSTER,
})


def _age_seconds(timestamp: str, evaluated_at_utc: str) -> float:
    return (parse_utc(evaluated_at_utc) - parse_utc(timestamp)).total_seconds()


def _money_units_match(*values: Any) -> bool:
    units = {value.unit for value in values}
    return len(units) == 1


def _ratio(numerator: Decimal, denominator: Decimal) -> float:
    return float(numerator / denominator)


_MISSING_FIELD_REFLEX = {
    RiskMissingFieldV1.KILL_SWITCH_ENABLED: RiskReflexCodeV1.KILL_SWITCH_UNKNOWN,
    RiskMissingFieldV1.PORTFOLIO_VALUE: RiskReflexCodeV1.PORTFOLIO_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.PORTFOLIO_START_VALUE:
        RiskReflexCodeV1.PORTFOLIO_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.DAILY_REALIZED_PNL:
        RiskReflexCodeV1.PORTFOLIO_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.DAILY_UNREALIZED_PNL:
        RiskReflexCodeV1.PORTFOLIO_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.CURRENT_TOTAL_EXPOSURE:
        RiskReflexCodeV1.PORTFOLIO_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.CURRENT_TOKEN_EXPOSURE:
        RiskReflexCodeV1.POSITION_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.POSITION_EXISTS: RiskReflexCodeV1.POSITION_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.REQUESTED_EXPOSURE:
        RiskReflexCodeV1.POSITION_CONTEXT_UNKNOWN,
    RiskMissingFieldV1.LIQUIDITY: RiskReflexCodeV1.LIQUIDITY_UNKNOWN,
    RiskMissingFieldV1.QUOTE_OBSERVED_AT: RiskReflexCodeV1.QUOTE_MISSING,
    RiskMissingFieldV1.EXPECTED_SLIPPAGE_BPS: RiskReflexCodeV1.SLIPPAGE_UNKNOWN,
    RiskMissingFieldV1.EXPECTED_PRICE_IMPACT_BPS:
        RiskReflexCodeV1.PRICE_IMPACT_UNKNOWN,
    RiskMissingFieldV1.FEE_OR_GAS_ESTIMATE: RiskReflexCodeV1.FEE_UNKNOWN,
    RiskMissingFieldV1.MARKET_SNAPSHOT_FRESHNESS:
        RiskReflexCodeV1.MARKET_DATA_MISSING,
    RiskMissingFieldV1.LIQUIDITY_SNAPSHOT_FRESHNESS:
        RiskReflexCodeV1.MARKET_DATA_MISSING,
    RiskMissingFieldV1.COOLDOWN_INPUTS: RiskReflexCodeV1.COOLDOWN_INPUTS_UNKNOWN,
}


def _decide_incomplete_risk_v1(
    risk_input: RiskGateInputV1, *, policy: RiskPolicyV1, started: int,
) -> RiskDecisionV1:
    """Produce an auditable terminal DEFER without synthesizing absent values."""
    decision = risk_input.decision
    blocking: set[RiskReflexCodeV1] = set()
    deferring = {_MISSING_FIELD_REFLEX[field] for field in risk_input.missing_fields}
    observed = set(deferring)
    warnings = {RiskWarningCodeV1.CALIBRATION_REQUIRED}

    def block(code: RiskReflexCodeV1) -> None:
        blocking.add(code)
        observed.add(code)

    def defer(code: RiskReflexCodeV1) -> None:
        deferring.add(code)
        observed.add(code)

    def behave(code: RiskReflexCodeV1, behavior: RiskDecisionStateV1) -> None:
        if behavior is RiskDecisionStateV1.BLOCK:
            block(code)
        else:
            defer(code)

    try:
        decision.validate_digest()
    except ValueError:
        block(RiskReflexCodeV1.INVALID_INPUT)
    if decision.evaluated_at_utc != risk_input.evaluated_at_utc:
        block(RiskReflexCodeV1.INVALID_INPUT)
    if risk_input.policy_version != policy.policy_version:
        block(RiskReflexCodeV1.INVALID_INPUT)
    if risk_input.system is not None:
        if risk_input.system.execution_enabled:
            block(RiskReflexCodeV1.INVALID_INPUT)
        else:
            observed.add(RiskReflexCodeV1.EXECUTION_DISABLED)
        if risk_input.system.kill_switch_enabled:
            block(RiskReflexCodeV1.KILL_SWITCH_ACTIVE)
    else:
        observed.add(RiskReflexCodeV1.EXECUTION_DISABLED)
    for context in (risk_input.market, risk_input.position):
        if context is not None and (
            context.identity.chain, context.identity.network,
            context.identity.token_address,
        ) != (decision.chain, decision.network, decision.token_address):
            block(RiskReflexCodeV1.IDENTITY_MISMATCH)
    if decision.decision is DecisionStateV1.REJECT:
        block(RiskReflexCodeV1.SOURCE_DECISION_REJECT)
    elif decision.decision is DecisionStateV1.WATCH:
        defer(RiskReflexCodeV1.SOURCE_DECISION_WATCH)
    if set(decision.risk_flags) & _CRITICAL_SOURCE_RISKS:
        block(RiskReflexCodeV1.SOURCE_CRITICAL_RISK)

    portfolio = risk_input.portfolio
    market = risk_input.market
    position = risk_input.position
    requested = None if position is None else position.requested_exposure
    token_exposure = None if position is None else position.current_token_exposure
    total_exposure = None if portfolio is None else portfolio.current_total_exposure
    portfolio_valid = False
    if portfolio is not None:
        portfolio_money = (
            portfolio.portfolio_value, portfolio.portfolio_start_value,
            portfolio.current_total_exposure, portfolio.daily_realized_pnl,
            portfolio.daily_unrealized_pnl,
        )
        portfolio_valid = (
            _money_units_match(*portfolio_money)
            and portfolio.portfolio_value.amount > 0
            and portfolio.portfolio_start_value.amount > 0
            and portfolio.current_total_exposure.amount >= 0
        )
        if not portfolio_valid:
            block(RiskReflexCodeV1.INVALID_PORTFOLIO_STATE)
        else:
            daily_pnl = (
                portfolio.daily_realized_pnl.amount
                + portfolio.daily_unrealized_pnl.amount
            )
            daily_loss = max(Decimal(0), -daily_pnl)
            if (
                policy.max_daily_loss_absolute.unit
                != portfolio.portfolio_start_value.unit
            ):
                block(RiskReflexCodeV1.INVALID_PORTFOLIO_STATE)
                portfolio_valid = False
            elif (
                daily_loss > policy.max_daily_loss_absolute.amount
                or _ratio(
                    daily_loss, portfolio.portfolio_start_value.amount,
                ) > policy.max_daily_loss_ratio
            ):
                block(RiskReflexCodeV1.DAILY_LOSS_LIMIT)

    requested_valid = requested is not None and requested.amount > 0
    if requested is not None and not requested_valid:
        block(RiskReflexCodeV1.INVALID_REQUESTED_EXPOSURE)
    if position is not None:
        if position.current_token_exposure.amount < 0:
            block(RiskReflexCodeV1.INVALID_PORTFOLIO_STATE)
        if position.position_exists and not policy.allow_position_increase:
            block(RiskReflexCodeV1.DUPLICATE_POSITION)
    if portfolio_valid and requested_valid and position is not None:
        monetary_context = (
            portfolio.portfolio_value, portfolio.current_total_exposure,
            portfolio.daily_realized_pnl, portfolio.daily_unrealized_pnl,
            requested, position.current_token_exposure,
        )
        if not _money_units_match(*monetary_context):
            block(RiskReflexCodeV1.INVALID_PORTFOLIO_STATE)
        else:
            total_ratio = _ratio(
                portfolio.current_total_exposure.amount + requested.amount,
                portfolio.portfolio_value.amount,
            )
            token_ratio = _ratio(
                position.current_token_exposure.amount + requested.amount,
                portfolio.portfolio_value.amount,
            )
            if total_ratio > policy.max_total_exposure_ratio:
                block(RiskReflexCodeV1.GLOBAL_EXPOSURE_LIMIT)
            if token_ratio > policy.max_token_exposure_ratio:
                block(RiskReflexCodeV1.TOKEN_EXPOSURE_LIMIT)
            if (
                position.current_token_exposure.amount
                > portfolio.current_total_exposure.amount
            ):
                block(RiskReflexCodeV1.CONCENTRATION_SIZING_INVALID)

    cooldown_remaining = None
    if position is not None:
        cooldown_remaining = 0.0
        for timestamp in filter(None, (
            position.last_exit_at_utc, position.last_reject_at_utc,
            position.last_risk_block_at_utc,
        )):
            age = _age_seconds(timestamp, risk_input.evaluated_at_utc)
            if age < 0:
                block(RiskReflexCodeV1.FUTURE_RISK_CONTEXT)
            else:
                cooldown_remaining = max(
                    cooldown_remaining,
                    max(0.0, policy.token_cooldown_seconds - age),
                )
        if cooldown_remaining > 0:
            defer(RiskReflexCodeV1.TOKEN_COOLDOWN)

    quote_age = None
    fee_ratio = None if market is None else market.fee_to_position_ratio
    if market is not None:
        if market.liquidity is not None:
            if market.liquidity.amount < 0:
                block(RiskReflexCodeV1.INVALID_MARKET_STATE)
            elif market.liquidity.unit != policy.min_liquidity_absolute.unit:
                block(RiskReflexCodeV1.INVALID_MARKET_STATE)
            else:
                if market.liquidity.amount < policy.min_liquidity_absolute.amount:
                    block(RiskReflexCodeV1.LIQUIDITY_BELOW_FLOOR)
                if requested_valid:
                    if market.liquidity.unit != requested.unit:
                        block(RiskReflexCodeV1.INVALID_MARKET_STATE)
                    elif _ratio(
                        market.liquidity.amount, requested.amount,
                    ) < policy.min_liquidity_to_position_ratio:
                        block(RiskReflexCodeV1.LIQUIDITY_TO_POSITION_BELOW_MINIMUM)
        if market.quote_observed_at_utc is not None:
            quote_age = _age_seconds(
                market.quote_observed_at_utc, risk_input.evaluated_at_utc,
            )
            if quote_age < 0:
                block(RiskReflexCodeV1.FUTURE_RISK_CONTEXT)
                quote_age = None
            elif quote_age > policy.max_quote_age_seconds:
                behave(RiskReflexCodeV1.QUOTE_STALE, policy.stale_market_behavior)
        for timestamp, maximum in (
            (market.market_observed_at_utc, policy.max_market_age_seconds),
            (market.liquidity_observed_at_utc, policy.max_liquidity_age_seconds),
        ):
            if timestamp is None:
                continue
            age = _age_seconds(timestamp, risk_input.evaluated_at_utc)
            if age < 0:
                block(RiskReflexCodeV1.FUTURE_RISK_CONTEXT)
            elif age > maximum:
                behave(
                    RiskReflexCodeV1.MARKET_DATA_STALE,
                    policy.stale_market_behavior,
                )
        if (
            market.expected_slippage_bps is not None
            and market.expected_slippage_bps > policy.max_slippage_bps
        ):
            block(RiskReflexCodeV1.SLIPPAGE_TOO_HIGH)
        if (
            market.expected_price_impact_bps is not None
            and market.expected_price_impact_bps > policy.max_price_impact_bps
        ):
            block(RiskReflexCodeV1.PRICE_IMPACT_TOO_HIGH)
        expected_fee_kind = (
            FeeKindV1.SOLANA_FEE
            if decision.chain == "solana" else FeeKindV1.EVM_GAS
        )
        if market.fee_kind is FeeKindV1.NOT_APPLICABLE:
            pass
        elif market.fee_kind is not expected_fee_kind:
            warnings.add(RiskWarningCodeV1.CHAIN_INAPPLICABLE_FEE_IGNORED)
        elif market.fee_cost is not None:
            if market.fee_cost.amount < 0:
                block(RiskReflexCodeV1.INVALID_MARKET_STATE)
            elif market.fee_cost.unit != policy.max_fee_absolute.unit:
                behave(
                    RiskReflexCodeV1.FEE_UNIT_MISMATCH,
                    policy.missing_fee_behavior,
                )
            else:
                if market.fee_cost.amount > policy.max_fee_absolute.amount:
                    block(RiskReflexCodeV1.FEE_TOO_HIGH)
                if (
                    fee_ratio is None and requested_valid
                    and market.fee_cost.unit == requested.unit
                ):
                    fee_ratio = _ratio(market.fee_cost.amount, requested.amount)
                if (
                    fee_ratio is not None
                    and fee_ratio > policy.max_fee_to_position_ratio
                ):
                    block(RiskReflexCodeV1.FEE_TOO_HIGH)

    observed.update(blocking)
    observed.update(deferring)
    final_state = (
        RiskDecisionStateV1.BLOCK if blocking else RiskDecisionStateV1.DEFER
    )
    metrics = RiskMetricsV1(
        None if position is None else position.requested_exposure,
        None if position is None else position.current_token_exposure,
        None if portfolio is None else portfolio.current_total_exposure,
        None if portfolio is None else portfolio.daily_realized_pnl,
        None if portfolio is None else portfolio.daily_unrealized_pnl,
        None if market is None else market.liquidity,
        None if market is None else market.expected_slippage_bps,
        None if market is None else market.expected_price_impact_bps,
        None if market is None else market.fee_cost,
        fee_ratio, quote_age, None if position is None else position.position_exists,
        cooldown_remaining, RiskContextStatusV1.INCOMPLETE,
        risk_input.missing_fields,
    )
    latency = (time.perf_counter_ns() - started) / 1_000_000.0
    provisional = RiskDecisionV1(
        decision.chain, decision.network, decision.token_address,
        decision.evaluation_id, risk_input.evaluated_at_utc, final_state,
        decision.decision, tuple(observed | blocking | deferring), tuple(blocking),
        tuple(deferring), tuple(warnings), decision.risk_flags,
        metrics, policy.threshold_snapshot(), (
            decision.decision_digest
            if re.fullmatch(r"[0-9a-f]{64}", decision.decision_digest or "")
            else decision.calculated_decision_digest
        ), policy.policy_version, policy.policy_digest, risk_input.input_digest,
        "", latency,
    )
    return replace(
        provisional,
        risk_decision_digest=provisional.calculated_risk_decision_digest,
    )


def decide_risk_v1(
    risk_input: RiskGateInputV1, *,
    policy: RiskPolicyV1 = RiskPolicyV1(),
) -> RiskDecisionV1:
    """Evaluate analytical eligibility without creating any execution artifact."""
    started = time.perf_counter_ns()
    if not isinstance(policy, RiskPolicyV1):
        raise RiskPolicyErrorV1("validated RiskPolicyV1 required")
    if not isinstance(risk_input, RiskGateInputV1):
        raise RiskInputErrorV1("validated RiskGateInputV1 required")
    if risk_input.context_status is RiskContextStatusV1.INCOMPLETE:
        return _decide_incomplete_risk_v1(
            risk_input, policy=policy, started=started,
        )

    decision = risk_input.decision
    portfolio = risk_input.portfolio
    market = risk_input.market
    position = risk_input.position
    system = risk_input.system
    blocking: set[RiskReflexCodeV1] = set()
    deferring: set[RiskReflexCodeV1] = set()
    observed: set[RiskReflexCodeV1] = set()
    warnings: set[RiskWarningCodeV1] = {RiskWarningCodeV1.CALIBRATION_REQUIRED}

    def block(code: RiskReflexCodeV1) -> None:
        blocking.add(code)
        observed.add(code)

    def defer(code: RiskReflexCodeV1) -> None:
        deferring.add(code)
        observed.add(code)

    def behave(code: RiskReflexCodeV1, behavior: RiskDecisionStateV1) -> None:
        if behavior is RiskDecisionStateV1.BLOCK:
            block(code)
        else:
            defer(code)

    # 1-3: system reflexes and integrity. Evaluation continues for auditability.
    if system.kill_switch_enabled:
        block(RiskReflexCodeV1.KILL_SWITCH_ACTIVE)
    if not system.execution_enabled:
        observed.add(RiskReflexCodeV1.EXECUTION_DISABLED)
    try:
        decision.validate_digest()
    except ValueError:
        block(RiskReflexCodeV1.INVALID_INPUT)
    if decision.evaluated_at_utc != risk_input.evaluated_at_utc:
        block(RiskReflexCodeV1.INVALID_INPUT)
    if risk_input.policy_version != policy.policy_version:
        block(RiskReflexCodeV1.INVALID_INPUT)
    canonical_identity = (
        decision.chain, decision.network, decision.token_address,
    )
    for context_identity in (market.identity, position.identity):
        if (
            context_identity.chain, context_identity.network,
            context_identity.token_address,
        ) != canonical_identity:
            block(RiskReflexCodeV1.IDENTITY_MISMATCH)

    # Decision compatibility. Risk authority can only preserve or narrow progress.
    if decision.decision is DecisionStateV1.REJECT:
        block(RiskReflexCodeV1.SOURCE_DECISION_REJECT)
    elif decision.decision is DecisionStateV1.WATCH:
        defer(RiskReflexCodeV1.SOURCE_DECISION_WATCH)
    if set(decision.risk_flags) & _CRITICAL_SOURCE_RISKS:
        block(RiskReflexCodeV1.SOURCE_CRITICAL_RISK)

    requested = position.requested_exposure
    token_exposure = position.current_token_exposure
    total_exposure = portfolio.current_total_exposure
    monetary_context = (
        portfolio.portfolio_value, portfolio.portfolio_start_value,
        total_exposure, portfolio.daily_realized_pnl,
        portfolio.daily_unrealized_pnl, requested, token_exposure,
    )
    portfolio_valid = _money_units_match(*monetary_context)
    if (
        not portfolio_valid
        or portfolio.portfolio_value.amount <= 0
        or portfolio.portfolio_start_value.amount <= 0
        or total_exposure.amount < 0
        or token_exposure.amount < 0
    ):
        block(RiskReflexCodeV1.INVALID_PORTFOLIO_STATE)
        portfolio_valid = False
    requested_valid = requested.amount > 0
    if not requested_valid:
        block(RiskReflexCodeV1.INVALID_REQUESTED_EXPOSURE)

    # 4: daily loss, using explicit signed PnL in the portfolio unit.
    if portfolio_valid:
        daily_pnl = (
            portfolio.daily_realized_pnl.amount
            + portfolio.daily_unrealized_pnl.amount
        )
        daily_loss = max(Decimal(0), -daily_pnl)
        absolute_comparable = (
            policy.max_daily_loss_absolute.unit
            == portfolio.portfolio_start_value.unit
        )
        if not absolute_comparable:
            block(RiskReflexCodeV1.INVALID_PORTFOLIO_STATE)
        else:
            loss_ratio = _ratio(daily_loss, portfolio.portfolio_start_value.amount)
            if (
                daily_loss > policy.max_daily_loss_absolute.amount
                or loss_ratio > policy.max_daily_loss_ratio
            ):
                block(RiskReflexCodeV1.DAILY_LOSS_LIMIT)

    # 5-7 and 14: duplicate, exposure, and sizing sanity.
    if position.position_exists and not policy.allow_position_increase:
        block(RiskReflexCodeV1.DUPLICATE_POSITION)
    if portfolio_valid and requested_valid:
        total_ratio = _ratio(
            total_exposure.amount + requested.amount,
            portfolio.portfolio_value.amount,
        )
        token_ratio = _ratio(
            token_exposure.amount + requested.amount,
            portfolio.portfolio_value.amount,
        )
        if total_ratio > policy.max_total_exposure_ratio:
            block(RiskReflexCodeV1.GLOBAL_EXPOSURE_LIMIT)
        if token_ratio > policy.max_token_exposure_ratio:
            block(RiskReflexCodeV1.TOKEN_EXPOSURE_LIMIT)
        if token_exposure.amount > total_exposure.amount:
            block(RiskReflexCodeV1.CONCENTRATION_SIZING_INVALID)

    # 8: the most recent token-level event governs cooldown.
    cooldown_remaining = 0.0
    cooldown_candidates = tuple(filter(None, (
        position.last_exit_at_utc, position.last_reject_at_utc,
        position.last_risk_block_at_utc,
    )))
    for timestamp in cooldown_candidates:
        age = _age_seconds(timestamp, risk_input.evaluated_at_utc)
        if age < 0:
            block(RiskReflexCodeV1.FUTURE_RISK_CONTEXT)
            continue
        cooldown_remaining = max(
            cooldown_remaining, max(0.0, policy.token_cooldown_seconds - age),
        )
    if cooldown_remaining > 0:
        defer(RiskReflexCodeV1.TOKEN_COOLDOWN)

    # 9: known unsafe liquidity blocks; unknown/noncurrent evidence defers.
    if market.liquidity is None:
        behave(
            RiskReflexCodeV1.LIQUIDITY_UNKNOWN,
            policy.missing_liquidity_behavior,
        )
    elif market.liquidity.amount < 0:
        block(RiskReflexCodeV1.INVALID_MARKET_STATE)
    elif requested_valid:
        if (
            market.liquidity.unit != policy.min_liquidity_absolute.unit
            or market.liquidity.unit != requested.unit
        ):
            block(RiskReflexCodeV1.INVALID_MARKET_STATE)
        else:
            if market.liquidity.amount < policy.min_liquidity_absolute.amount:
                block(RiskReflexCodeV1.LIQUIDITY_BELOW_FLOOR)
            liquidity_ratio = _ratio(market.liquidity.amount, requested.amount)
            if liquidity_ratio < policy.min_liquidity_to_position_ratio:
                block(RiskReflexCodeV1.LIQUIDITY_TO_POSITION_BELOW_MINIMUM)

    # 10 and 19: explicit quote/market/liquidity source times; never evaluation time.
    quote_age: float | None = None
    if market.quote_observed_at_utc is None:
        behave(RiskReflexCodeV1.QUOTE_MISSING, policy.missing_quote_behavior)
    else:
        quote_age = _age_seconds(
            market.quote_observed_at_utc, risk_input.evaluated_at_utc,
        )
        if quote_age < 0:
            block(RiskReflexCodeV1.FUTURE_RISK_CONTEXT)
            quote_age = None
        elif quote_age > policy.max_quote_age_seconds:
            behave(RiskReflexCodeV1.QUOTE_STALE, policy.stale_market_behavior)

    for timestamp, maximum in (
        (market.market_observed_at_utc, policy.max_market_age_seconds),
        (market.liquidity_observed_at_utc, policy.max_liquidity_age_seconds),
    ):
        if timestamp is None:
            behave(
                RiskReflexCodeV1.MARKET_DATA_MISSING,
                policy.stale_market_behavior,
            )
            continue
        age = _age_seconds(timestamp, risk_input.evaluated_at_utc)
        if age < 0:
            block(RiskReflexCodeV1.FUTURE_RISK_CONTEXT)
        elif age > maximum:
            behave(
                RiskReflexCodeV1.MARKET_DATA_STALE,
                policy.stale_market_behavior,
            )

    # 11-12: explicit preflight estimates. Missing is not zero.
    if market.expected_slippage_bps is None:
        behave(
            RiskReflexCodeV1.SLIPPAGE_UNKNOWN,
            policy.missing_slippage_behavior,
        )
    elif market.expected_slippage_bps > policy.max_slippage_bps:
        block(RiskReflexCodeV1.SLIPPAGE_TOO_HIGH)
    if market.expected_price_impact_bps is None:
        behave(
            RiskReflexCodeV1.PRICE_IMPACT_UNKNOWN,
            policy.missing_price_impact_behavior,
        )
    elif market.expected_price_impact_bps > policy.max_price_impact_bps:
        block(RiskReflexCodeV1.PRICE_IMPACT_TOO_HIGH)

    # 13: apply only the chain-appropriate fee context, preserving explicit units.
    expected_fee_kind = (
        FeeKindV1.SOLANA_FEE if decision.chain == "solana" else FeeKindV1.EVM_GAS
    )
    fee_ratio = market.fee_to_position_ratio
    if market.fee_kind is FeeKindV1.NOT_APPLICABLE:
        pass
    elif market.fee_kind is not expected_fee_kind:
        warnings.add(RiskWarningCodeV1.CHAIN_INAPPLICABLE_FEE_IGNORED)
    elif market.fee_cost is None:
        behave(RiskReflexCodeV1.FEE_UNKNOWN, policy.missing_fee_behavior)
    elif market.fee_cost.amount < 0:
        block(RiskReflexCodeV1.INVALID_MARKET_STATE)
    else:
        if market.fee_cost.unit != policy.max_fee_absolute.unit:
            behave(RiskReflexCodeV1.FEE_UNIT_MISMATCH, policy.missing_fee_behavior)
        elif market.fee_cost.amount > policy.max_fee_absolute.amount:
            block(RiskReflexCodeV1.FEE_TOO_HIGH)
        if fee_ratio is None and requested_valid and market.fee_cost.unit == requested.unit:
            fee_ratio = _ratio(market.fee_cost.amount, requested.amount)
        if fee_ratio is None:
            behave(RiskReflexCodeV1.FEE_UNKNOWN, policy.missing_fee_behavior)
        elif fee_ratio > policy.max_fee_to_position_ratio:
            block(RiskReflexCodeV1.FEE_TOO_HIGH)

    if blocking:
        final_state = RiskDecisionStateV1.BLOCK
    elif deferring:
        final_state = RiskDecisionStateV1.DEFER
    else:
        final_state = RiskDecisionStateV1.ALLOW
    metrics = RiskMetricsV1(
        requested, token_exposure, total_exposure,
        portfolio.daily_realized_pnl, portfolio.daily_unrealized_pnl,
        market.liquidity, market.expected_slippage_bps,
        market.expected_price_impact_bps, market.fee_cost, fee_ratio,
        quote_age, position.position_exists, cooldown_remaining,
    )
    latency = (time.perf_counter_ns() - started) / 1_000_000.0
    provisional = RiskDecisionV1(
        decision.chain, decision.network, decision.token_address,
        decision.evaluation_id, risk_input.evaluated_at_utc, final_state,
        decision.decision, tuple(observed | blocking | deferring), tuple(blocking),
        tuple(deferring), tuple(warnings), decision.risk_flags, metrics,
        policy.threshold_snapshot(), (
            decision.decision_digest
            if re.fullmatch(r"[0-9a-f]{64}", decision.decision_digest or "")
            else decision.calculated_decision_digest
        ),
        policy.policy_version, policy.policy_digest, risk_input.input_digest,
        "", latency,
    )
    return replace(
        provisional,
        risk_decision_digest=provisional.calculated_risk_decision_digest,
    )


def replay_risk_decision_v1(
    input_payload: Mapping[str, Any], *,
    policy_payload: Mapping[str, Any] | None = None,
) -> RiskDecisionV1:
    """Recalculate a risk decision entirely offline from serialized contracts."""
    risk_input = RiskGateInputV1.from_dict(input_payload)
    policy = RiskPolicyV1() if policy_payload is None else RiskPolicyV1.from_dict(
        policy_payload
    )
    return decide_risk_v1(risk_input, policy=policy)


__all__ = ["decide_risk_v1", "replay_risk_decision_v1"]
