from __future__ import annotations

from m3m3.normalization.discovery import normalize_discovery_token


def test_discovery_normalization_preserves_category_and_market_fields():
    payload = {
        "address": "So11111111111111111111111111111111111111112",
        "symbol": "TEST",
        "name": "Test Token",
        "market_cap": 25000,
        "liquidity": 10000,
        "price": 0.25,
        "holder_count": 42,
        "buys_24h": 12,
        "sells_24h": 4,
        "volume_24h": 5000,
        "buy_volume_24h": 3000,
        "sell_volume_24h": 1000,
        "_gmgn_category": "new_creation",
    }

    result = normalize_discovery_token(payload, "sol")

    assert result["chain"] == "sol"
    assert result["address"] == payload["address"]
    assert result["symbol"] == "TEST"
    assert result["market_cap"] == 25000.0
    assert result["liquidity"] == 10000.0
    assert result["gmgn_category"] == "new_creation"
    assert result["net_buy_24h"] == 2000.0
    assert result["buys_24h"] == 12


def test_discovery_normalization_accepts_nested_gmgn_shapes():
    payload = {
        "info": {
            "address": "0x1111111111111111111111111111111111111111",
            "symbol": "RH",
            "name": "Robin Hood",
        },
        "price": {
            "price": 2.5,
            "volume_24h": 8000,
            "buys_24h": 20,
            "sells_24h": 10,
        },
        "stat": {"holder_count": 100},
        "liquidity": 4000,
        "market_cap": 50000,
        "_gmgn_category": "near_completion",
    }

    result = normalize_discovery_token(payload, "robinhood")

    assert result["chain"] == "robinhood"
    assert result["address"].startswith("0x")
    assert result["symbol"] == "RH"
    assert result["price"] == 2.5
    assert result["holder_count"] == 100
    assert result["volume_24h"] == 8000.0
    assert result["gmgn_category"] == "near_completion"
