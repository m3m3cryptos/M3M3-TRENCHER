"""Read and validate CoinGecko Demo prices for an admitted-watch preflight."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
import http.client
import json
import math
import os
from pathlib import Path
import re
from urllib.parse import quote

from dotenv import dotenv_values

from m3m3.decision.signal_contract_v1 import canonical_digest, parse_utc
from m3m3.market_watch.admitted_v1 import (
    AdmittedWatchRateLimitedV1, COINGECKO_DEMO_BATCH_SIZE, COINGECKO_DEMO_PROVIDER,
    WatchedPriceV1, WatchedTokenV1,
)


DEMO_API_KEY_ENV = "COINGECKO_DEMO_API_KEY"
_DEMO_HOST = "api.coingecko.com"
_MAX_BODY = 256 * 1024


def _unique_members(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate CoinGecko response key")
        result[key] = value
    return result


def _decode_prices(body: bytes, tokens: tuple[WatchedTokenV1, ...]) -> tuple[WatchedPriceV1, ...]:
    try:
        payload = json.loads(body, object_pairs_hook=_unique_members)
    except (ValueError, RecursionError):
        raise OSError("COINGECKO_DEMO_INVALID_RESPONSE") from None
    data = payload.get("data") if isinstance(payload, dict) else None
    attributes = data.get("attributes") if isinstance(data, dict) and data.get("type") == "simple_token_price" else None
    if not isinstance(attributes, dict):
        raise OSError("COINGECKO_DEMO_INVALID_RESPONSE")
    prices = attributes.get("token_prices")
    timestamps = attributes.get("last_trade_timestamp", {})
    if not isinstance(prices, dict) or not isinstance(timestamps, dict):
        raise OSError("COINGECKO_DEMO_INVALID_RESPONSE")

    result = []
    for token in tokens:
        price = prices.get(token.address)
        stamp = timestamps.get(token.address)
        if not isinstance(price, str) or re.fullmatch(r"[0-9]{1,12}", str(stamp)) is None:
            continue
        try:
            epoch = int(stamp)
            if epoch <= 0:
                continue
            observed_at = datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
            digest = canonical_digest({
                "provider": CoinGeckoDemoPriceProviderV1.provider_id, "chain": token.chain,
                "network": token.network, "address": token.address, "price_usd": price,
                "last_trade_timestamp": str(epoch),
            })
            result.append(WatchedPriceV1(token, observed_at, Decimal(price), digest))
        except (InvalidOperation, OverflowError, OSError, ValueError):
            continue
    return tuple(result)


def _retry_after_seconds(value: str | None) -> int | None:
    if value is None:
        return None
    value = value.strip()
    if re.fullmatch(r"[0-9]{1,10}", value):
        return int(value)
    try:
        return max(0, math.ceil((parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()))
    except (TypeError, ValueError, OverflowError):
        return None


class CoinGeckoDemoPriceProviderV1:
    """Read the price and last-trade timestamp in one request for a single chain."""

    provider_id = COINGECKO_DEMO_PROVIDER

    def __init__(self, api_key: str, *, connection_factory=http.client.HTTPSConnection):
        if not isinstance(api_key, str) or re.fullmatch(r"[a-zA-Z0-9_-]{1,200}", api_key) is None:
            raise ValueError(f"{DEMO_API_KEY_ENV} must contain a valid API key")
        self._api_key = api_key
        self._connect = connection_factory

    @classmethod
    def from_local_settings(cls, repository_root: Path) -> CoinGeckoDemoPriceProviderV1:
        key = os.environ.get(DEMO_API_KEY_ENV)
        if not key:
            key = dotenv_values(repository_root / ".env", interpolate=False).get(DEMO_API_KEY_ENV) or ""
        return cls(key)

    def fetch_prices(self, *, tokens: tuple[WatchedTokenV1, ...]) -> tuple[WatchedPriceV1, ...]:
        if (
            not 1 <= len(tokens) <= COINGECKO_DEMO_BATCH_SIZE
            or len(set(tokens)) != len(tokens)
            or any(token.chain != tokens[0].chain for token in tokens)
        ):
            raise ValueError("CoinGecko Demo requires 1 to 30 distinct addresses on one chain")
        addresses = ",".join(quote(token.address, safe="") for token in tokens)
        route = (
            f"/api/v3/onchain/simple/networks/{tokens[0].chain}/token_price/{addresses}"
            "?include_last_trade_timestamp=true&include_inactive_source=true"
        )
        try:
            with closing(self._connect(_DEMO_HOST, timeout=8.0)) as connection:
                connection.request("GET", route, headers={
                    "Accept": "application/json", "x-cg-demo-api-key": self._api_key,
                })
                with closing(connection.getresponse()) as response:
                    if response.status == 429:
                        raise AdmittedWatchRateLimitedV1(_retry_after_seconds(response.getheader("Retry-After")))
                    if response.status != 200:
                        raise OSError(f"COINGECKO_DEMO_HTTP_{response.status}")
                    response_length = getattr(response, "length", None)
                    body = response.read(_MAX_BODY + 1)
        except (http.client.HTTPException, TimeoutError):
            raise OSError("COINGECKO_DEMO_REQUEST_FAILED") from None
        if len(body) > _MAX_BODY:
            raise OSError("COINGECKO_DEMO_RESPONSE_TOO_LARGE")
        if response_length is not None and len(body) < response_length:
            raise OSError("COINGECKO_DEMO_REQUEST_FAILED")
        return _decode_prices(body, tokens)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check timestamps in one CoinGecko Demo batch per chain")
    parser.add_argument("--solana", required=True, help="comma-separated public Solana token addresses")
    parser.add_argument("--robinhood", required=True, help="comma-separated public Robinhood token addresses")
    args = parser.parse_args(argv)
    groups = {}
    try:
        for chain in ("solana", "robinhood"):
            tokens = tuple(WatchedTokenV1(chain, "mainnet", address.strip())
                           for address in getattr(args, chain).split(","))
            if len(tokens) > COINGECKO_DEMO_BATCH_SIZE or len(set(tokens)) != len(tokens):
                raise ValueError(f"Invalid sample size or duplicate token address for {chain}")
            groups[chain] = tokens
        provider = CoinGeckoDemoPriceProviderV1(os.environ.get(DEMO_API_KEY_ENV, ""))
    except ValueError as error:
        parser.error(str(error))

    summaries = {}
    for chain, tokens in groups.items():
        try:
            prices = provider.fetch_prices(tokens=tokens)
        except AdmittedWatchRateLimitedV1 as error:
            summaries[chain] = {"status": "RATE_LIMITED", "retry_after_seconds": error.retry_after_seconds}
            break
        except OSError as error:
            reason = str(error)
            summaries[chain] = {
                "status": reason if reason.startswith("COINGECKO_DEMO_") else "TRANSPORT_ERROR",
            }
            continue
        received = datetime.now(timezone.utc)
        ages = [(received - parse_utc(price.source_observed_at_utc)).total_seconds() for price in prices]
        summaries[chain] = {
            "status": "RECEIVED", "requested": len(tokens), "matched_with_price_and_time": len(prices),
            "within_60_seconds": sum(0 <= age <= 60 for age in ages),
            "within_120_seconds": sum(0 <= age <= 120 for age in ages),
            "future_source_timestamps": sum(age < 0 for age in ages),
        }
    print(json.dumps(summaries, indent=2, sort_keys=True))
    return 0 if all(summaries.get(chain, {}).get("within_120_seconds", 0) for chain in groups) else 2


if __name__ == "__main__":
    raise SystemExit(main())
