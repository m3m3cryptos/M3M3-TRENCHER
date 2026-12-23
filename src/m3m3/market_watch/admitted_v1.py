"""Frozen contracts for admitted-outcome price follow-up."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from decimal import Decimal
import re
from typing import Protocol

from m3m3.events.solana_transaction_v1 import solana_address
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.evm.wallet_v1 import evm_address
from m3m3.market_watch.errors import MarketWatchRateLimitedError


FIXTURE_PROVIDER = "synthetic-fixture"
COINGECKO_DEMO_PROVIDER = "coingecko-demo"
COINGECKO_DEMO_BATCH_SIZE = 30
COINGECKO_DEMO_CREDIT_LIMIT = 10_000


@dataclass(frozen=True)
class AdmittedTokenWatchPolicyV1:
    cadence_seconds: int
    batch_size: int
    shared_requests_per_minute: int
    discovery_reserved_per_minute: int
    max_requests_total: int
    cooldown_seconds: int
    scope: str = field(default="admitted-due-outcome-horizons", kw_only=True)
    provider: str = field(default=FIXTURE_PROVIDER, kw_only=True)
    primary_window_seconds: int = field(default=60, kw_only=True)
    diagnostic_window_seconds: int = field(default=120, kw_only=True)

    def __post_init__(self) -> None:
        is_demo = self.provider == COINGECKO_DEMO_PROVIDER
        for name, minimum, maximum in (
            ("cadence_seconds", 1, 120),
            ("batch_size", 1, COINGECKO_DEMO_BATCH_SIZE if is_demo else 10),
            ("shared_requests_per_minute", 1, 10),
            ("discovery_reserved_per_minute", 0, 10),
            ("max_requests_total", 1, COINGECKO_DEMO_CREDIT_LIMIT if is_demo else 100_000),
            ("cooldown_seconds", 1, 3600),
        ):
            value = getattr(self, name)
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f"{name} must be a whole number between {minimum} and {maximum}")
        if self.discovery_reserved_per_minute > self.shared_requests_per_minute:
            raise ValueError("discovery reservation exceeds shared request budget")
        if is_demo and (self.shared_requests_per_minute, self.discovery_reserved_per_minute) != (2, 0):
            raise ValueError("CoinGecko Demo requires one request per chain per minute")
        if (
            self.scope != "admitted-due-outcome-horizons"
            or self.provider not in (FIXTURE_PROVIDER, COINGECKO_DEMO_PROVIDER)
            or type(self.primary_window_seconds) is not int or self.primary_window_seconds != 60
            or type(self.diagnostic_window_seconds) is not int or self.diagnostic_window_seconds != 120
        ):
            raise ValueError("unsupported admitted token watch contract")

    @property
    def watcher_requests_per_minute(self) -> int:
        return self.shared_requests_per_minute - self.discovery_reserved_per_minute

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True, order=True)
class WatchedTokenV1:
    chain: str
    network: str
    address: str

    def __post_init__(self) -> None:
        if self.network != "mainnet" or self.chain not in {"solana", "robinhood"}:
            raise ValueError("unsupported watched token chain/network")
        if not isinstance(self.address, str) or not 32 <= len(self.address) <= 44:
            raise ValueError("watched token address has invalid length")
        canonical = solana_address(self.address) if self.chain == "solana" else evm_address(self.address)
        if canonical != self.address:
            raise ValueError("watched token address must be canonical")


@dataclass(frozen=True)
class WatchedPriceV1:
    token: WatchedTokenV1
    source_observed_at_utc: str
    price_usd: Decimal
    source_digest: str

    def __post_init__(self) -> None:
        if not isinstance(self.token, WatchedTokenV1):
            raise ValueError("validated price identity required")
        object.__setattr__(self, "source_observed_at_utc", utc_timestamp(self.source_observed_at_utc))
        if not isinstance(self.price_usd, Decimal) or not self.price_usd.is_finite() or self.price_usd <= 0:
            raise ValueError("price must be a positive finite Decimal")
        if not isinstance(self.source_digest, str) or not re.fullmatch("[0-9a-f]{64}", self.source_digest):
            raise ValueError("source digest must be SHA-256")


class AdmittedWatchRateLimitedV1(MarketWatchRateLimitedError):
    def __init__(self, retry_after_seconds: int | None = None) -> None:
        if retry_after_seconds is not None and (
            type(retry_after_seconds) is not int or retry_after_seconds < 0
        ):
            raise ValueError("retry-after must be a nonnegative whole number")
        self.retry_after_seconds = retry_after_seconds
        super().__init__("price provider rate limited")


class AdmittedWatchProviderV1(Protocol):
    provider_id: str

    def fetch_prices(self, *, tokens: tuple[WatchedTokenV1, ...]) -> tuple[WatchedPriceV1, ...]:
        """Perform one bounded, same-chain request. Retries belong to the caller."""
        ...
