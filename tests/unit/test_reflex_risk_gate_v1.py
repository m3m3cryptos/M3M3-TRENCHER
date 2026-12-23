from dataclasses import replace
import math

import pytest

from m3m3.decision.decision_contract_v1 import DecisionRiskFlagV1, DecisionStateV1
from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1
from m3m3.decision.reflex_risk_gate_v1 import decide_risk_v1, replay_risk_decision_v1
from m3m3.decision.risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskContextStatusV1, RiskDecisionStateV1,
    RiskGateInputV1, RiskIdentityV1, RiskInputErrorV1, RiskMissingFieldV1,
    RiskReflexCodeV1, RiskWarningCodeV1, SystemRiskContextV1,
)
from m3m3.decision.risk_policy_v1 import RiskPolicyErrorV1, RiskPolicyV1
from m3m3.decision.signal_contract_v1 import (
    SignalFusionInputV1, SignalNamespaceV1, SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES


NOW = "2026-10-14T12:00:00Z"
OBSERVED = "2026-10-14T11:59:50Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _fusion(score=0.9, *, chain="solana"):
    signal = SignalValueV1.available(
        normalized_score=score, confidence=1.0, quality=1.0,
        observed_at_utc=NOW, source="risk-fixture/v1",
    )
    namespace = SignalNamespaceV1(scores={"primary": signal})
    token = TOKEN if chain == "solana" else "RH:TOKEN"
    return fuse_signals(SignalFusionInputV1(
        chain, "mainnet", token, NOW, f"risk-{chain}-{score}", "TOKEN",
        **{name: namespace for name in COMPONENT_NAMES},
    ), evaluated_at_utc=NOW)


def _decision(state=DecisionStateV1.ENTER, *, chain="solana", risk_flags=()):
    score = {
        DecisionStateV1.ENTER: 0.9,
        DecisionStateV1.WATCH: 0.5,
        DecisionStateV1.REJECT: 0.2,
    }[state]
    result = decide_fast_v1(_fusion(score, chain=chain), evaluated_at_utc=NOW)
    if risk_flags:
        provisional = replace(result, risk_flags=tuple(risk_flags), decision_digest="")
        result = replace(
            provisional, decision_digest=provisional.calculated_decision_digest,
        )
    assert result.decision is state
    return result


def _input(*, state=DecisionStateV1.ENTER, chain="solana", risk_flags=()):
    decision = _decision(state, chain=chain, risk_flags=risk_flags)
    identity = RiskIdentityV1(decision.chain, decision.network, decision.token_address)
    fee_kind = FeeKindV1.SOLANA_FEE if chain == "solana" else FeeKindV1.EVM_GAS
    return RiskGateInputV1(
        decision, NOW, SystemRiskContextV1(False, False),
        PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("-10", "USD"),
            MoneyValueV1("-10", "USD"),
        ),
        MarketRiskContextV1(
            identity, MoneyValueV1("100000", "USD"), OBSERVED, OBSERVED,
            OBSERVED, 50, 50, fee_kind, MoneyValueV1("5", "USD"), 0.005,
        ),
        PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("2000", "USD"),
            False,
        ),
        RiskPolicyV1().policy_version,
    )


def _assert_code(result, state, code):
    assert result.decision is state
    assert code in result.reflex_codes
    if state is RiskDecisionStateV1.BLOCK:
        assert code in result.blocking_codes
    elif state is RiskDecisionStateV1.DEFER:
        assert code in result.defer_codes


def _incomplete_input(state=DecisionStateV1.ENTER):
    return RiskGateInputV1(
        _decision(state), NOW, None, None, None, None,
        RiskPolicyV1().policy_version,
        context_status=RiskContextStatusV1.INCOMPLETE,
        missing_fields=tuple(RiskMissingFieldV1), context_id="b" * 64,
        context_available_at_utc=NOW,
        context_source_version="m3m3-shadow-decision-risk-contexts/v1",
        known_fields={"system": {"execution_enabled": False}},
    )


def test_clean_enter_allows_analytically_while_execution_remains_disabled():
    result = decide_risk_v1(_input())
    assert result.decision is RiskDecisionStateV1.ALLOW
    assert RiskReflexCodeV1.EXECUTION_DISABLED in result.reflex_codes
    assert result.blocking_codes == result.defer_codes == ()
    assert not hasattr(result, "order") and not hasattr(result, "transaction")


@pytest.mark.parametrize("state", (DecisionStateV1.ENTER, DecisionStateV1.WATCH))
def test_known_incomplete_context_defers_with_causal_codes_and_no_fake_metrics(state):
    risk_input = _incomplete_input(state)
    result = decide_risk_v1(risk_input)
    assert result.decision is RiskDecisionStateV1.DEFER
    assert {
        RiskReflexCodeV1.PORTFOLIO_CONTEXT_UNKNOWN,
        RiskReflexCodeV1.POSITION_CONTEXT_UNKNOWN,
        RiskReflexCodeV1.LIQUIDITY_UNKNOWN,
        RiskReflexCodeV1.QUOTE_MISSING,
        RiskReflexCodeV1.SLIPPAGE_UNKNOWN,
        RiskReflexCodeV1.PRICE_IMPACT_UNKNOWN,
        RiskReflexCodeV1.FEE_UNKNOWN,
    } <= set(result.defer_codes)
    assert result.metrics.requested_exposure is None
    assert result.metrics.current_total_exposure is None
    assert result.metrics.position_exists is None
    replayed = replay_risk_decision_v1(risk_input.to_dict())
    assert replayed.risk_decision_digest == result.risk_decision_digest


def test_reject_with_incomplete_context_remains_blocked():
    result = decide_risk_v1(_incomplete_input(DecisionStateV1.REJECT))
    assert result.decision is RiskDecisionStateV1.BLOCK
    assert RiskReflexCodeV1.SOURCE_DECISION_REJECT in result.blocking_codes


def test_incomplete_context_still_blocks_a_known_policy_violation():
    value = _input()
    incomplete = replace(
        value,
        market=replace(
            value.market,
            quote_observed_at_utc=None,
            expected_slippage_bps=RiskPolicyV1().max_slippage_bps + 1,
        ),
        context_status=RiskContextStatusV1.INCOMPLETE,
        missing_fields=(RiskMissingFieldV1.QUOTE_OBSERVED_AT,),
        context_id="c" * 64,
        context_available_at_utc=NOW,
        context_source_version="m3m3-shadow-decision-risk-contexts/v1",
    )
    result = decide_risk_v1(incomplete)
    assert result.decision is RiskDecisionStateV1.BLOCK
    assert RiskReflexCodeV1.SLIPPAGE_TOO_HIGH in result.blocking_codes
    assert RiskReflexCodeV1.QUOTE_MISSING in result.defer_codes


def test_watch_defers_and_reject_blocks_without_upgrade():
    watched = decide_risk_v1(_input(state=DecisionStateV1.WATCH))
    rejected = decide_risk_v1(_input(state=DecisionStateV1.REJECT))
    _assert_code(watched, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.SOURCE_DECISION_WATCH)
    _assert_code(rejected, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.SOURCE_DECISION_REJECT)


def test_kill_switch_blocks_with_highest_priority_code():
    value = _input()
    result = decide_risk_v1(replace(
        value, system=replace(value.system, kill_switch_enabled=True),
    ))
    _assert_code(result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.KILL_SWITCH_ACTIVE)
    assert result.reflex_codes[0] is RiskReflexCodeV1.KILL_SWITCH_ACTIVE


def test_daily_loss_limit_blocks_on_absolute_or_ratio_limit():
    value = _input()
    for portfolio in (
        replace(value.portfolio, daily_realized_pnl=MoneyValueV1("-600", "USD")),
        replace(
            value.portfolio, portfolio_start_value=MoneyValueV1("1000", "USD"),
            daily_realized_pnl=MoneyValueV1("-60", "USD"),
        ),
    ):
        _assert_code(
            decide_risk_v1(replace(value, portfolio=portfolio)),
            RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.DAILY_LOSS_LIMIT,
        )


def test_duplicate_position_blocks_by_default_but_policy_can_allow_increase():
    value = _input()
    duplicate = replace(value, position=replace(value.position, position_exists=True))
    _assert_code(
        decide_risk_v1(duplicate), RiskDecisionStateV1.BLOCK,
        RiskReflexCodeV1.DUPLICATE_POSITION,
    )
    assert decide_risk_v1(
        duplicate, policy=replace(RiskPolicyV1(), allow_position_increase=True),
    ).decision is RiskDecisionStateV1.ALLOW


def test_global_and_token_exposure_limits_block_independently():
    value = _input()
    global_result = decide_risk_v1(replace(
        value, portfolio=replace(
            value.portfolio, current_total_exposure=MoneyValueV1("50000", "USD"),
        ),
    ))
    token_result = decide_risk_v1(replace(
        value, position=replace(
            value.position, current_token_exposure=MoneyValueV1("10000", "USD"),
        ),
    ))
    _assert_code(global_result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.GLOBAL_EXPOSURE_LIMIT)
    _assert_code(token_result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.TOKEN_EXPOSURE_LIMIT)


def test_cooldown_is_transient_defer():
    value = _input()
    recent = replace(value.position, last_exit_at_utc="2026-10-14T11:59:30Z")
    result = decide_risk_v1(replace(value, position=recent))
    _assert_code(result, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.TOKEN_COOLDOWN)
    assert result.metrics.cooldown_remaining == 3570


def test_liquidity_known_below_floor_blocks_and_missing_defers():
    value = _input()
    low = decide_risk_v1(replace(
        value, market=replace(value.market, liquidity=MoneyValueV1("10000", "USD")),
    ))
    missing = decide_risk_v1(replace(
        value, market=replace(value.market, liquidity=None),
    ))
    _assert_code(low, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.LIQUIDITY_BELOW_FLOOR)
    _assert_code(missing, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.LIQUIDITY_UNKNOWN)


def test_quote_stale_or_missing_defers_without_timestamp_imputation():
    value = _input()
    stale = decide_risk_v1(replace(
        value, market=replace(value.market, quote_observed_at_utc="2026-10-14T11:00:00Z"),
    ))
    missing = decide_risk_v1(replace(
        value, market=replace(value.market, quote_observed_at_utc=None),
    ))
    _assert_code(stale, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.QUOTE_STALE)
    _assert_code(missing, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.QUOTE_MISSING)
    assert missing.metrics.quote_age_seconds is None


def test_market_or_liquidity_snapshot_staleness_defers():
    value = _input()
    for market in (
        replace(value.market, market_observed_at_utc="2026-10-14T11:00:00Z"),
        replace(value.market, liquidity_observed_at_utc="2026-10-14T11:00:00Z"),
    ):
        _assert_code(
            decide_risk_v1(replace(value, market=market)),
            RiskDecisionStateV1.DEFER, RiskReflexCodeV1.MARKET_DATA_STALE,
        )


def test_slippage_and_price_impact_known_high_block_missing_defers():
    value = _input()
    cases = (
        (replace(value.market, expected_slippage_bps=101), RiskDecisionStateV1.BLOCK,
         RiskReflexCodeV1.SLIPPAGE_TOO_HIGH),
        (replace(value.market, expected_slippage_bps=None), RiskDecisionStateV1.DEFER,
         RiskReflexCodeV1.SLIPPAGE_UNKNOWN),
        (replace(value.market, expected_price_impact_bps=201), RiskDecisionStateV1.BLOCK,
         RiskReflexCodeV1.PRICE_IMPACT_TOO_HIGH),
        (replace(value.market, expected_price_impact_bps=None), RiskDecisionStateV1.DEFER,
         RiskReflexCodeV1.PRICE_IMPACT_UNKNOWN),
    )
    for market, state, code in cases:
        _assert_code(decide_risk_v1(replace(value, market=market)), state, code)


def test_fee_known_high_blocks_and_missing_defers():
    value = _input()
    high = decide_risk_v1(replace(
        value, market=replace(
            value.market, fee_cost=MoneyValueV1("26", "USD"),
            fee_to_position_ratio=0.02,
        ),
    ))
    missing = decide_risk_v1(replace(
        value, market=replace(value.market, fee_cost=None, fee_to_position_ratio=None),
    ))
    _assert_code(high, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.FEE_TOO_HIGH)
    _assert_code(missing, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.FEE_UNKNOWN)


def test_fee_unit_mismatch_defers_instead_of_converting_units():
    value = _input()
    result = decide_risk_v1(replace(
        value, market=replace(
            value.market, fee_cost=MoneyValueV1("0.01", "SOL"),
            fee_to_position_ratio=0.005,
        ),
    ))
    _assert_code(
        result, RiskDecisionStateV1.DEFER, RiskReflexCodeV1.FEE_UNIT_MISMATCH,
    )


def test_robinhood_not_applicable_fee_and_solana_evm_gas_are_not_penalized():
    robinhood = _input(chain="robinhood")
    rh_market = replace(
        robinhood.market, fee_kind=FeeKindV1.NOT_APPLICABLE,
        fee_cost=None, fee_to_position_ratio=None,
    )
    assert decide_risk_v1(replace(
        robinhood, market=rh_market,
    )).decision is RiskDecisionStateV1.ALLOW

    solana = _input()
    evm_market = replace(
        solana.market, fee_kind=FeeKindV1.EVM_GAS,
        fee_cost=MoneyValueV1("999", "USD"), fee_to_position_ratio=0.9,
    )
    result = decide_risk_v1(replace(solana, market=evm_market))
    assert result.decision is RiskDecisionStateV1.ALLOW
    assert RiskWarningCodeV1.CHAIN_INAPPLICABLE_FEE_IGNORED in result.warnings


def test_identity_mismatch_and_future_context_block():
    value = _input()
    mismatch = replace(
        value.market.identity, token_address="different-token",
    )
    mismatch_result = decide_risk_v1(replace(
        value, market=replace(value.market, identity=mismatch),
    ))
    future_result = decide_risk_v1(replace(
        value, market=replace(
            value.market, quote_observed_at_utc="2026-10-14T12:00:01Z",
        ),
    ))
    _assert_code(mismatch_result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.IDENTITY_MISMATCH)
    _assert_code(future_result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.FUTURE_RISK_CONTEXT)


def test_evaluation_time_or_policy_version_mismatch_blocks_invalid_input():
    value = _input()
    time_mismatch = replace(value, evaluated_at_utc="2026-10-14T12:00:01Z")
    policy_mismatch = replace(value, policy_version="different-policy/v1")
    for candidate in (time_mismatch, policy_mismatch):
        _assert_code(
            decide_risk_v1(candidate), RiskDecisionStateV1.BLOCK,
            RiskReflexCodeV1.INVALID_INPUT,
        )


def test_invalid_requested_exposure_and_portfolio_state_block():
    value = _input()
    invalid_requested = decide_risk_v1(replace(
        value, position=replace(
            value.position, requested_exposure=MoneyValueV1("-1", "USD"),
        ),
    ))
    invalid_portfolio = decide_risk_v1(replace(
        value, portfolio=replace(
            value.portfolio, portfolio_value=MoneyValueV1("0", "USD"),
        ),
    ))
    _assert_code(
        invalid_requested, RiskDecisionStateV1.BLOCK,
        RiskReflexCodeV1.INVALID_REQUESTED_EXPOSURE,
    )
    _assert_code(
        invalid_portfolio, RiskDecisionStateV1.BLOCK,
        RiskReflexCodeV1.INVALID_PORTFOLIO_STATE,
    )


def test_source_critical_risk_is_propagated_and_blocks_inconsistent_enter():
    value = _input(risk_flags=(DecisionRiskFlagV1.AUTHORITY_SECURITY_HAZARD,))
    result = decide_risk_v1(value)
    _assert_code(result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.SOURCE_CRITICAL_RISK)
    assert result.source_risk_flags == (DecisionRiskFlagV1.AUTHORITY_SECURITY_HAZARD,)


def test_multiple_failures_preserve_all_detectable_codes_with_kill_switch_first():
    value = _input()
    broken = replace(
        value,
        system=replace(value.system, kill_switch_enabled=True),
        portfolio=replace(
            value.portfolio, daily_realized_pnl=MoneyValueV1("-1000", "USD"),
        ),
        market=replace(value.market, expected_slippage_bps=1000),
    )
    result = decide_risk_v1(broken)
    assert result.decision is RiskDecisionStateV1.BLOCK
    assert result.reflex_codes[0] is RiskReflexCodeV1.KILL_SWITCH_ACTIVE
    assert {
        RiskReflexCodeV1.KILL_SWITCH_ACTIVE,
        RiskReflexCodeV1.DAILY_LOSS_LIMIT,
        RiskReflexCodeV1.SLIPPAGE_TOO_HIGH,
    } <= set(result.blocking_codes)


def test_high_quality_enter_never_bypasses_duplicate_stale_or_liquidity_reflexes():
    value = _input()
    duplicate = replace(value, position=replace(value.position, position_exists=True))
    stale = replace(value, market=replace(
        value.market, quote_observed_at_utc="2026-10-14T11:00:00Z",
    ))
    unsafe = replace(value, market=replace(
        value.market, liquidity=MoneyValueV1("1", "USD"),
    ))
    assert decide_risk_v1(duplicate).decision is RiskDecisionStateV1.BLOCK
    assert decide_risk_v1(stale).decision is RiskDecisionStateV1.DEFER
    assert decide_risk_v1(unsafe).decision is RiskDecisionStateV1.BLOCK


def test_replay_restart_and_mapping_order_are_digest_exact():
    value = _input()
    policy = RiskPolicyV1()
    live = decide_risk_v1(value, policy=policy)
    replayed = replay_risk_decision_v1(
        value.to_dict(), policy_payload=dict(reversed(tuple(policy.to_dict().items()))),
    )
    assert live.risk_decision_digest == replayed.risk_decision_digest


def test_latency_is_outside_risk_digest():
    result = decide_risk_v1(_input())
    slower = replace(result, decision_latency_ms=result.decision_latency_ms + 100)
    assert slower.risk_decision_digest == result.risk_decision_digest


def test_untyped_input_or_policy_raises_explicit_error():
    with pytest.raises(RiskInputErrorV1):
        decide_risk_v1(object())
    with pytest.raises(RiskPolicyErrorV1):
        decide_risk_v1(_input(), policy=object())


def test_nan_inf_are_rejected_before_gate():
    value = _input()
    with pytest.raises(RiskInputErrorV1):
        replace(value.market, expected_slippage_bps=math.nan)
    with pytest.raises(RiskInputErrorV1):
        MoneyValueV1(math.inf, "USD")


def test_policy_can_fail_closed_missing_data_to_block():
    value = _input()
    missing = replace(value, market=replace(value.market, liquidity=None))
    policy = replace(
        RiskPolicyV1(), missing_liquidity_behavior=RiskDecisionStateV1.BLOCK,
    )
    result = decide_risk_v1(missing, policy=policy)
    _assert_code(result, RiskDecisionStateV1.BLOCK, RiskReflexCodeV1.LIQUIDITY_UNKNOWN)
