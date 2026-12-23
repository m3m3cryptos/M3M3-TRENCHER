"""Shared infrastructure for read-only external data providers."""

from .budget import BudgetDecision, ProviderBudget
from .cache import CacheLookup, CachePolicy, SemanticTTLCache
from .contracts import (
    FRESHNESS_STATES,
    ProviderAuthFailure,
    ProviderBadResponse,
    ProviderBudgetExceeded,
    ProviderCapabilityMatrix,
    ProviderCooldownActive,
    ProviderError,
    ProviderFetchResult,
    ProviderRateLimited,
    ProviderMalformedResponse,
    ProviderQuotaExceeded,
    ProviderTimeout,
    ProviderUnavailable,
    RetryPolicy,
    UnsupportedProviderCapability,
)
from .health import ProviderHealth
from .runtime import ProviderRuntime
from .singleflight import SingleFlight

__all__ = [
    "BudgetDecision",
    "CacheLookup",
    "CachePolicy",
    "FRESHNESS_STATES",
    "ProviderAuthFailure",
    "ProviderBadResponse",
    "ProviderBudget",
    "ProviderBudgetExceeded",
    "ProviderCapabilityMatrix",
    "ProviderCooldownActive",
    "ProviderError",
    "ProviderFetchResult",
    "ProviderHealth",
    "ProviderRateLimited",
    "ProviderMalformedResponse",
    "ProviderQuotaExceeded",
    "ProviderRuntime",
    "ProviderTimeout",
    "ProviderUnavailable",
    "RetryPolicy",
    "SemanticTTLCache",
    "SingleFlight",
    "UnsupportedProviderCapability",
]
