from __future__ import annotations

import json
import math

import pytest

from m3m3.decision.signal_contract_v1 import (
    SIGNAL_INPUT_SCHEMA_VERSION,
    SignalFusionInputV1,
    SignalNamespaceV1,
    SignalStatus,
    SignalValueV1,
)


NOW = "2026-10-14T12:00:00Z"
SOLANA_TOKEN = "So11111111111111111111111111111111111111112"
EVM_TOKEN = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"


def _score(value: float = 0.75, *, source: str = "fixture/v1") -> SignalValueV1:
    return SignalValueV1.available(
        normalized_score=value, confidence=0.9, quality=0.8,
        observed_at_utc=NOW, source=source,
    )


def test_signal_value_keeps_missing_distinct_from_known_neutral():
    missing = SignalValueV1.missing()
    neutral = _score(0.5)
    assert missing.status is SignalStatus.MISSING
    assert missing.normalized_score is None
    assert neutral.status is SignalStatus.AVAILABLE
    assert neutral.normalized_score == 0.5


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_signal_value_rejects_nan_and_infinity(bad):
    with pytest.raises(ValueError, match="finite"):
        _score(bad)
    with pytest.raises(ValueError, match="finite JSON scalar"):
        SignalValueV1.available(value=bad, observed_at_utc=NOW, source="fixture/v1")


def test_solana_identity_keeps_full_address_and_expected_display():
    value = SignalFusionInputV1("solana", "mainnet", SOLANA_TOKEN, NOW, "eval-sol")
    assert value.token_address == SOLANA_TOKEN
    assert value.token_display == "So11...1112"
    assert value.to_dict()["identity"]["token_address"] == SOLANA_TOKEN


def test_robinhood_evm_identity_keeps_full_address_and_expected_display():
    value = SignalFusionInputV1("robinhood", "mainnet", EVM_TOKEN, NOW, "eval-rh")
    assert value.token_address == EVM_TOKEN
    assert value.token_display == "0xaa...aaaa"
    assert value.to_dict()["identity"]["token_address"] == EVM_TOKEN


def test_input_roundtrip_is_exact_and_schema_versioned():
    original = SignalFusionInputV1(
        "solana", "mainnet", SOLANA_TOKEN, NOW, "eval-roundtrip", "SOL",
        wallet=SignalNamespaceV1(
            facts={"accumulating": SignalValueV1.available(
                value=True, observed_at_utc=NOW, source="wallet/v1"
            )},
            scores={"quality": _score()},
            extensions={"solana_slot": 42},
        ),
        source_versions={"wallet": "wallet/v1"},
    )
    encoded = original.to_json()
    restored = SignalFusionInputV1.from_json(encoded)
    assert restored == original
    assert restored.input_digest == original.input_digest
    assert json.loads(encoded)["schema_version"] == SIGNAL_INPUT_SCHEMA_VERSION


def test_signal_namespace_rejects_fact_score_name_collision():
    with pytest.raises(ValueError, match="both fact and score"):
        SignalNamespaceV1(facts={"same": _score()}, scores={"same": _score()})


def test_invalid_and_not_applicable_have_no_fabricated_value():
    invalid = SignalValueV1.invalid(source="holder/v1")
    not_applicable = SignalValueV1.not_applicable()
    assert invalid.value is invalid.normalized_score is None
    assert not_applicable.value is not_applicable.normalized_score is None
    assert invalid.status is SignalStatus.INVALID
    assert not_applicable.status is SignalStatus.NOT_APPLICABLE


def test_chain_specific_fields_live_only_in_namespace_extensions():
    value = SignalFusionInputV1(
        "solana", "mainnet", SOLANA_TOKEN, NOW, "eval-extension",
        security=SignalNamespaceV1(extensions={"mint_authority_present": False}),
    )
    assert "mint_authority_present" not in value.to_dict()["identity"]
    assert value.to_dict()["signals"]["security"]["extensions"] == {
        "mint_authority_present": False,
    }
