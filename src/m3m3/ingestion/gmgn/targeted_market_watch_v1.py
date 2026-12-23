"""Optional GMGN token/info acquisition adapter for targeted market watches."""
from __future__ import annotations

from datetime import datetime, timezone
import math
import time

from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1
from m3m3.market_watch.errors import MarketWatchRateLimitedError
from m3m3.storage.shadow_v1 import append_shadow_observation

from .client import GMGNClient
from .shadow_enrichment_v1 import is_rate_limited
from .v1 import normalize_gmgn_payload_v1

CHAIN_TO_GMGN = {"solana:mainnet": "sol", "sol": "sol",
                 "robinhood:mainnet": "robinhood", "robinhood": "robinhood"}


def _now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


class GMGNTokenInfoTargetedCollectorV1:
    """One bounded acquisition attempt; retries belong to existing GMGN tooling."""

    def __init__(self, shadow_connection, *, client=None, now=_now_utc,
                 min_interval=0.0, sleep=time.sleep, monotonic=time.monotonic):
        if (isinstance(min_interval, bool) or not isinstance(min_interval, (int, float))
                or not math.isfinite(min_interval) or not 0 <= min_interval <= 60):
            raise ValueError("minimum provider interval must be finite and between 0 and 60 seconds")
        self.connection = shadow_connection
        self.client = client or GMGNClient()
        self.now = now
        self.min_interval = float(min_interval)
        self.sleep = sleep
        self.monotonic = monotonic
        self._last_attempt_started = None

    def _pace(self):
        if self.min_interval <= 0:
            return
        now = float(self.monotonic())
        if not math.isfinite(now):
            raise ValueError("provider pacing clock is invalid")
        if self._last_attempt_started is not None:
            delay = self.min_interval - (now - self._last_attempt_started)
            if delay > 0:
                self.sleep(delay)
                now += delay
        self._last_attempt_started = now

    def acquire(self, watch, *, attempted_at_utc):
        if not isinstance(watch, TargetedMarketWatchV1):
            raise ValueError("validated targeted watch required")
        if watch.asset.kind != "TOKEN":
            raise ValueError("GMGN token/info requires a token asset")
        chain = CHAIN_TO_GMGN.get(watch.chain)
        if chain is None:
            raise ValueError("watch chain is unsupported by GMGN token/info adapter")
        self._pace()
        response = self.client.run([
            "token", "info", "--chain", chain,
            "--address", watch.asset.identifier, "--raw"])
        if response.returncode != 0:
            detail = " ".join((response.stderr or "provider failure").split())[:500]
            if is_rate_limited(detail):
                raise MarketWatchRateLimitedError("provider rate limited")
            raise RuntimeError("provider acquisition failed")
        captured = self.now()
        candidate = normalize_gmgn_payload_v1(
            response.payload, chain=chain, captured_at_utc=captured,
            ingested_at_utc=captured, endpoint="GMGN:token/info",
            raw_reference=(f"gmgn://token/info?chain={chain}"
                           f"&address={watch.asset.identifier}"))
        observation = candidate.observation
        if (observation.identity.address != watch.asset.identifier
                or observation.identity.chain != chain):
            raise ValueError("provider observation identity contradicts watch")
        append_shadow_observation(self.connection, candidate)
        self.connection.commit()
        return observation.identity.observation_id
