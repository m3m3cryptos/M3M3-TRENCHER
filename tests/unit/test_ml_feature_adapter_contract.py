"""Contract tests for canonical observation-to-ML-feature conversion."""
import math

from m3m3.ml.features import adapter_to_features
from m3m3.temporal import build_temporal


def test_adapter_maps_canonical_observation_fields_to_dataset_features():
    observation = {
        "normalized": {
            "identity": {"visiting_count": 7},
            "market": {
                "market_cap": 2000.0,
                "liquidity": 500.0,
                "price": 1.0,
                "volume_24h": 1000.0,
                "holder_count": 100,
            },
            "flow": {
                "buys_24h": 60,
                "sells_24h": 40,
                "buy_volume_24h": 600.0,
                "sell_volume_24h": 400.0,
                "volume_24h": 1000.0,
                "swaps_24h": 20,
                "volume_1h": 100.0,
            },
            "creator": {
                "creator_open_count": 4,
                "creator_created_count": 10,
                "top_10_holder_rate": 0.12,
                "twitter_name_change_history": [1, 2],
            },
            "wallets": {
                "creator_hold_rate": 0.03,
                "top_bundler_trader_percentage": 0.42,
                "bot_degen_rate": 0.2,
                "fresh_wallet_rate": 0.1,
                "top_entrapment_trader_percentage": 0.04,
                "smart_wallets": 3,
                "sniper_wallets": 2,
                "renowned_wallets": 1,
                "degen_call_count": 0,
                "top70_sniper_hold_rate": 0.08,
            },
            "launchpad": {"launchpad_progress": 0.7},
            "security": {"is_honeypot": 0, "renounced_mint": 1, "open_source": 1},
        },
        "derived": {"liquidity_to_market_cap": 0.25, "buy_pressure_24h": 0.6},
        "temporal": {
            "previous_snapshot": True,
            "market_cap_delta": 0.10,
            "liquidity_delta": 0.20,
            "volume_24h_delta": 0.50,
        },
    }

    features = adapter_to_features(observation)

    assert math.isclose(features["bundler_rate"], 0.42)
    assert math.isclose(features["creator_balance_rate"], 0.03)
    assert features["is_honeypot"] == 0
    assert features["owner_renounced"] == 1
    assert math.isclose(features["volume_change_pct"], 50.0)
    assert math.isclose(features["mc_multiple"], 1.10)


def test_adapter_does_not_substitute_5m_delta_for_24h_volume_change():
    features = adapter_to_features(
        {"normalized": {}, "derived": {}, "temporal": {"previous_snapshot": True, "volume_5m_delta": 9.0}}
    )

    assert features["volume_change_pct"] is None


def test_temporal_engine_keeps_24h_volume_delta_separate_from_5m_delta():
    current = {
        "normalized": {
            "market": {"market_cap": 2000.0, "liquidity": 500.0, "holder_count": 10, "price": 2.0},
            "flow": {"volume_1m": 10.0, "volume_5m": 20.0, "volume_1h": 100.0, "volume_24h": 300.0, "swaps_5m": 2},
            "wallets": {},
        },
        "derived": {},
    }
    previous = {
        "normalized": {
            "market": {"market_cap": 1000.0, "liquidity": 500.0, "holder_count": 10, "price": 1.0},
            "flow": {"volume_1m": 10.0, "volume_5m": 20.0, "volume_1h": 100.0, "volume_24h": 200.0, "swaps_5m": 2},
            "wallets": {},
        },
        "derived": {},
        "timestamp": "2026-09-12T00:00:00",
    }

    temporal = build_temporal(current, previous)

    assert math.isclose(temporal["volume_24h_delta"], 0.5)
    assert math.isclose(temporal["volume_5m_delta"], 0.0)
