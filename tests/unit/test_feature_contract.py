from __future__ import annotations

from dataclasses import replace

import pytest

from m3m3.data_contract.features import (
    CORE_FEATURE_NAMES,
    FEATURE_CONTRACT_HASH,
    FEATURE_CONTRACT_ID,
    FEATURE_DEFINITIONS,
    FEATURE_REGISTRY,
    SUPPORTED_CHAINS,
    FeatureDefinition,
    FeatureRole,
    contract_hash,
    contract_manifest,
)


def test_core_registry_matches_approved_v1_feature_set():
    assert FEATURE_CONTRACT_ID == "m3m3-feature-contract/v1"
    assert CORE_FEATURE_NAMES == (
        "liquidity_usd", "holder_count", "volume_24h_usd", "volume_1h_usd",
        "buy_count_24h", "sell_count_24h", "swap_count_24h", "buy_tx_share_24h",
        "average_swap_usd_24h",
    )
    assert all(FEATURE_REGISTRY[name].role is FeatureRole.CORE for name in CORE_FEATURE_NAMES)


def test_registry_definitions_are_complete_and_core_is_cross_chain():
    required = {
        "canonical_name", "dtype", "unit", "role", "applicable_chains", "nullable",
        "zero_is_valid", "derivation", "derivation_version", "required_for_accept", "description",
    }
    for entry in contract_manifest()["features"]:
        assert required <= set(entry)
    assert all(FEATURE_REGISTRY[name].applicable_chains == SUPPORTED_CHAINS for name in CORE_FEATURE_NAMES)


def test_feature_definition_rejects_unsupported_chain():
    with pytest.raises(ValueError, match="supported chains"):
        FeatureDefinition(
            "invalid_chain_feature", "number", "USD", FeatureRole.OPTIONAL,
            frozenset({"ETH"}), True, True, None, None, False, "invalid",
        )


def test_contract_hash_is_deterministic_and_changes_with_semantic_change():
    assert contract_hash() == FEATURE_CONTRACT_HASH
    assert contract_hash() == contract_hash(tuple(reversed(FEATURE_DEFINITIONS)))
    changed = list(FEATURE_DEFINITIONS)
    changed[0] = replace(changed[0], description="Different semantic meaning.")
    assert contract_hash(changed) != FEATURE_CONTRACT_HASH
