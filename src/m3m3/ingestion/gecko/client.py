"""Conservative GeckoTerminal Public API client.

This adapter is read-only and uses Provider Infrastructure V1. It performs no
trading, does not write SQLite, and does not participate in GMGN decisions.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from http.client import IncompleteRead
import json
import os
import socket
import sqlite3
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from m3m3.core.identity import canonical_chain
from m3m3.providers import (
    CachePolicy,
    ProviderBadResponse,
    ProviderBudget,
    ProviderBudgetExceeded,
    ProviderRateLimited,
    ProviderRuntime,
    ProviderTimeout,
    ProviderUnavailable,
    SemanticTTLCache,
)
from .shared_budget_v1 import BUDGET_ENV, PUBLIC_REQUESTS_PER_MINUTE, WINDOW_SECONDS, GeckoSharedBudgetV1


BASE_URL = "https://api.geckoterminal.com/api/v2"
API_VERSION = "20230203"
PUBLIC_CACHE_SECONDS = 60.0
SUPPORTED_VIEWS = ("new_pools", "trending_pools", "top_pools")
NETWORK_BY_CHAIN = {
    "sol": "solana",
    "robinhood": "robinhood",
}


@dataclass(frozen=True)
class GeckoFetch:
    chain: str
    network: str
    view: str
    page: int
    url: str
    payload: dict[str, Any]
    provider_source: str
    freshness: str
    cache_age_seconds: float | None
    observed_at_utc: str | None = None


def gecko_network(chain: str) -> str:
    canonical = canonical_chain(chain)
    try:
        return NETWORK_BY_CHAIN[canonical]
    except KeyError as exc:
        raise ValueError(f"Gecko Shadow V1 does not support chain {canonical!r}") from exc


class GeckoClient:
    """Minimal synchronous GeckoTerminal public API adapter."""

    def __init__(
        self,
        *,
        base_url: str = BASE_URL,
        timeout_seconds: float = 20.0,
        runtime: ProviderRuntime | None = None,
        opener: Callable[..., Any] = urlopen,
        wall_clock: Callable[[], str] | None = None,
        shared_budget: GeckoSharedBudgetV1 | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.opener = opener
        self.transfer = None
        budget_path = os.getenv(BUDGET_ENV)
        self.shared_budget = shared_budget or (GeckoSharedBudgetV1(budget_path) if budget_path else None)
        self.wall_clock = wall_clock or (lambda: datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"))
        self.runtime = runtime or ProviderRuntime(
            "geckoterminal",
            capabilities=SUPPORTED_VIEWS,
            budget=ProviderBudget(
                max_requests_per_window=PUBLIC_REQUESTS_PER_MINUTE,
                window_seconds=60.0,
            ),
            cache=SemanticTTLCache(
                {
                    operation: CachePolicy(
                        ttl_seconds=PUBLIC_CACHE_SECONDS,
                        stale_seconds=PUBLIC_CACHE_SECONDS * 2,
                    )
                    for operation in SUPPORTED_VIEWS
                }
            ),
        )

    @staticmethod
    def _path_for(view: str, network: str) -> str:
        if view == "new_pools":
            return f"/networks/{network}/new_pools"
        if view == "trending_pools":
            return f"/networks/{network}/trending_pools"
        if view == "top_pools":
            return f"/networks/{network}/pools"
        raise ValueError(f"unsupported Gecko view: {view}")

    def _url_for(self, view: str, network: str, page: int) -> str:
        query = urlencode(
            {
                "include": "base_token,quote_token,dex",
                "page": int(page),
            }
        )
        return f"{self.base_url}{self._path_for(view, network)}?{query}"

    def _request_json(self, url: str) -> dict[str, Any]:
        request = Request(
            url,
            headers={
                "Accept": f"application/json;version={API_VERSION}",
                "User-Agent": "M3M3-Trencher-Gecko-Shadow-V1",
            },
            method="GET",
        )
        if self.shared_budget is not None:
            try:
                reserved = self.shared_budget.reserve()
            except (OSError, sqlite3.Error) as exc:
                raise ProviderUnavailable("campaign GeckoTerminal budget unavailable") from exc
            if not reserved:
                raise ProviderBudgetExceeded("geckoterminal", WINDOW_SECONDS, "campaign shared budget")
        transfer = self.transfer
        if transfer is not None:
            transfer.requests += 1
        try:
            with self.opener(request, timeout=self.timeout_seconds) as response:
                raw = response.read()
                if transfer is not None:
                    transfer.received += len(raw)
        except IncompleteRead as exc:
            if transfer is not None:
                transfer.received += len(exc.partial)
            raise
        except HTTPError as exc:
            if exc.code == 429:
                retry_after = None
                try:
                    raw_retry = exc.headers.get("Retry-After")
                    retry_after = float(raw_retry) if raw_retry else None
                except (TypeError, ValueError):
                    retry_after = None
                if self.shared_budget is not None:
                    try:
                        self.shared_budget.pause(retry_after or WINDOW_SECONDS)
                    except (OSError, sqlite3.Error) as pause_error:
                        raise ProviderUnavailable("campaign GeckoTerminal cooldown unavailable") from pause_error
                raise ProviderRateLimited(
                    "GeckoTerminal returned HTTP 429",
                    retry_after_seconds=retry_after,
                ) from exc
            if exc.code in {408, 504}:
                raise ProviderTimeout(f"GeckoTerminal returned HTTP {exc.code}") from exc
            if 500 <= exc.code <= 599:
                raise ProviderUnavailable(f"GeckoTerminal returned HTTP {exc.code}") from exc
            raise ProviderBadResponse(f"GeckoTerminal returned HTTP {exc.code}") from exc
        except (TimeoutError, socket.timeout) as exc:
            raise ProviderTimeout("GeckoTerminal request timed out") from exc
        except URLError as exc:
            raise ProviderUnavailable("GeckoTerminal transport unavailable") from exc

        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProviderBadResponse("GeckoTerminal returned invalid JSON") from exc
        if not isinstance(payload, dict):
            raise ProviderBadResponse("GeckoTerminal response must be a JSON object")
        if "errors" in payload:
            raise ProviderBadResponse("GeckoTerminal response contains API errors")
        if not isinstance(payload.get("data"), list):
            raise ProviderBadResponse("GeckoTerminal pool response is missing data[]")
        return payload

    def fetch_pools(
        self,
        chain: str,
        view: str,
        *,
        page: int = 1,
    ) -> GeckoFetch:
        canonical = canonical_chain(chain)
        if view not in SUPPORTED_VIEWS:
            raise ValueError(f"unsupported Gecko view: {view}")
        if page < 1:
            raise ValueError("page must be >= 1")
        network = gecko_network(canonical)
        url = self._url_for(view, network, page)
        key = (canonical, network, int(page))

        def validated_read():
            payload = self._request_json(url)
            return payload, self.wall_clock()

        result = self.runtime.fetch(
            view,
            key,
            validated_read,
            allow_stale_on_pressure=False,
            allow_stale_on_error=False,
        )
        payload, observed_at = result.value
        return GeckoFetch(
            chain=canonical,
            network=network,
            view=view,
            page=int(page),
            url=url,
            payload=payload,
            provider_source=result.source,
            freshness=result.freshness,
            cache_age_seconds=result.cache_age_seconds,
            observed_at_utc=observed_at,
        )


__all__ = [
    "API_VERSION",
    "BASE_URL",
    "GeckoClient",
    "GeckoFetch",
    "NETWORK_BY_CHAIN",
    "PUBLIC_CACHE_SECONDS",
    "PUBLIC_REQUESTS_PER_MINUTE",
    "SUPPORTED_VIEWS",
    "gecko_network",
]
