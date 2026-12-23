"""Provider infrastructure contracts.

These contracts are intentionally read-provider oriented. They model source
capabilities, typed failures, cache/freshness states and retry policy without
performing network I/O or trading actions.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable


FRESHNESS_STATES = ("FRESH", "STALE", "EXPIRED", "UNKNOWN")


class ProviderError(RuntimeError):
    """Base class for typed provider failures."""

    kind = "UNKNOWN"

    def __init__(self, message: str = "", *, retry_after_seconds: float | None = None):
        super().__init__(message or self.kind)
        self.retry_after_seconds = retry_after_seconds


class ProviderRateLimited(ProviderError):
    kind = "RATE_LIMITED"


class ProviderTimeout(ProviderError):
    kind = "TIMEOUT"


class ProviderUnavailable(ProviderError):
    kind = "UNAVAILABLE"


class ProviderBadResponse(ProviderError):
    kind = "BAD_RESPONSE"


class ProviderAuthFailure(ProviderError):
    """A read-only provider rejected or could not authenticate the request."""

    kind = "AUTH_FAILURE"


class ProviderMalformedResponse(ProviderError):
    """The provider returned data that cannot satisfy its public contract."""

    kind = "MALFORMED_RESPONSE"


class ProviderQuotaExceeded(ProviderError):
    """The provider reports an exhausted account/project quota."""

    kind = "QUOTA_EXCEEDED"


class UnsupportedProviderCapability(ProviderError):
    kind = "UNSUPPORTED_CAPABILITY"

    def __init__(self, provider: str, capability: str):
        super().__init__(f"{provider} does not support capability {capability!r}")
        self.provider = provider
        self.capability = capability


class ProviderBudgetExceeded(ProviderError):
    """Local scheduler/budget rejection. No upstream request was sent."""

    kind = "LOCAL_BUDGET"

    def __init__(self, provider: str, wait_seconds: float, reason: str):
        super().__init__(
            f"{provider} provider budget unavailable for {wait_seconds:.6f}s ({reason})"
        )
        self.provider = provider
        self.wait_seconds = max(0.0, float(wait_seconds))
        self.reason = reason


class ProviderCooldownActive(ProviderError):
    """An upstream rate-limit cooldown suppressed this request locally."""

    kind = "RATE_LIMIT_COOLDOWN"

    def __init__(self, provider: str, operation: str, wait_seconds: float):
        super().__init__(
            f"{provider} {operation} cooldown active for {wait_seconds:.6f}s",
            retry_after_seconds=wait_seconds,
        )
        self.provider = provider
        self.operation = operation
        self.wait_seconds = max(0.0, float(wait_seconds))


@dataclass(frozen=True)
class RetryPolicy:
    """Explicit retry contract for read-only provider adapters.

    V1 deliberately does not auto-apply retries inside ProviderRuntime. Adapters
    must opt in so retry behavior remains visible and cannot accidentally wrap
    money-moving operations in the future.
    """

    max_attempts: int = 1
    base_delay_seconds: float = 0.5
    max_delay_seconds: float = 8.0
    retryable_failure_kinds: frozenset[str] = frozenset(
        {"RATE_LIMITED", "TIMEOUT", "UNAVAILABLE"}
    )

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.base_delay_seconds < 0 or self.max_delay_seconds < 0:
            raise ValueError("retry delays must be >= 0")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError("max_delay_seconds must be >= base_delay_seconds")

    def should_retry(self, failure_kind: str, attempt_number: int) -> bool:
        """Return whether another attempt may follow this failed attempt."""
        return (
            attempt_number < self.max_attempts
            and str(failure_kind) in self.retryable_failure_kinds
        )

    def delay_seconds(
        self,
        attempt_number: int,
        *,
        retry_after_seconds: float | None = None,
    ) -> float:
        if attempt_number < 1:
            raise ValueError("attempt_number must be >= 1")
        exponential = min(
            self.max_delay_seconds,
            self.base_delay_seconds * (2 ** (attempt_number - 1)),
        )
        if retry_after_seconds is None:
            return exponential
        return max(exponential, max(0.0, float(retry_after_seconds)))


@dataclass(frozen=True)
class ProviderFetchResult:
    """One provider read with explicit provenance/freshness semantics."""

    provider: str
    operation: str
    value: Any
    source: str
    freshness: str
    cache_age_seconds: float | None = None
    refresh_error: ProviderError | None = None

    def __post_init__(self) -> None:
        if self.freshness not in FRESHNESS_STATES:
            raise ValueError(f"unsupported freshness state: {self.freshness}")


class ProviderCapabilityMatrix:
    """Small registry of which read capabilities each provider exposes."""

    def __init__(self) -> None:
        self._providers: dict[str, frozenset[str]] = {}

    def register(self, provider: str, capabilities: Iterable[str]) -> None:
        name = str(provider).strip()
        if not name:
            raise ValueError("provider name cannot be blank")
        self._providers[name] = frozenset(
            capability for capability in map(str, capabilities) if capability
        )

    def supports(self, provider: str, capability: str) -> bool:
        return str(capability) in self._providers.get(str(provider), frozenset())

    def providers_for(self, capability: str) -> tuple[str, ...]:
        wanted = str(capability)
        return tuple(
            sorted(
                provider
                for provider, capabilities in self._providers.items()
                if wanted in capabilities
            )
        )

    def capabilities_for(self, provider: str) -> frozenset[str]:
        return self._providers.get(str(provider), frozenset())

    def snapshot(self) -> dict[str, tuple[str, ...]]:
        return {
            provider: tuple(sorted(capabilities))
            for provider, capabilities in sorted(self._providers.items())
        }


__all__ = [
    "FRESHNESS_STATES",
    "ProviderBadResponse",
    "ProviderAuthFailure",
    "ProviderBudgetExceeded",
    "ProviderCapabilityMatrix",
    "ProviderCooldownActive",
    "ProviderError",
    "ProviderFetchResult",
    "ProviderRateLimited",
    "ProviderMalformedResponse",
    "ProviderQuotaExceeded",
    "ProviderTimeout",
    "ProviderUnavailable",
    "RetryPolicy",
    "UnsupportedProviderCapability",
]
