from m3m3.ml.dataset.builder import DERIVED_FEATURES as BUILDER_DERIVED_FEATURES
from m3m3.ml.dataset.builder import FEATURES as BUILDER_FEATURES
from m3m3.ml.features.registry import (
    DERIVED_FEATURES,
    FEATURE_REGISTRY,
    FEATURES,
    availability_for,
    feature_metadata,
)


def test_registry_matches_dataset_feature_contract():
    assert tuple(BUILDER_FEATURES) == FEATURES
    assert tuple(BUILDER_DERIVED_FEATURES) == DERIVED_FEATURES
    assert set(FEATURE_REGISTRY) == set(FEATURES) | set(DERIVED_FEATURES)


def test_all_features_have_explicit_metadata():
    assert len(FEATURE_REGISTRY) == len(set(FEATURE_REGISTRY))
    for name, spec in FEATURE_REGISTRY.items():
        assert spec.name == name
        assert spec.nullable is True
        assert spec.source in {"gmgn", "derived"}
        assert spec.availability in {"universal", "chain_dependent", "provider_dependent"}


def test_derived_features_have_dependencies():
    for name in DERIVED_FEATURES:
        spec = feature_metadata(name)
        assert spec.kind == "derived"
        assert spec.source == "derived"
        assert spec.derived_from


def test_known_chain_and_provider_boundaries():
    assert availability_for("sol", "volume_1h").availability == "chain_dependent"
    assert availability_for("robinhood", "volume_1h").availability == "chain_dependent"
    assert availability_for("sol", "rug_ratio").availability == "provider_dependent"
    assert availability_for("robinhood", "rug_ratio").availability == "provider_dependent"
    assert availability_for("sol", "market_cap").availability == "universal"


def test_unknown_feature_and_chain_fail_loudly():
    try:
        feature_metadata("does_not_exist")
    except KeyError:
        pass
    else:
        raise AssertionError("unknown feature should raise KeyError")

    try:
        availability_for("ethereum", "market_cap")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown chain should raise ValueError")
