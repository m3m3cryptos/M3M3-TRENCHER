"""Bounded, optional GMGN read-only enrichment for feature evidence.

Only ``token/info`` and ``token/security`` are permitted here.  The provider
never accepts signing material and never invokes swap, order or follow-wallet
operations.  Provider aggregates without a demonstrable point-in-time cutoff
remain evidence-only and are not projected into decision history.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
import subprocess
from threading import BoundedSemaphore, Event, Lock
import time
from typing import Any, Callable, Mapping

from m3m3.events.feature_evidence_v1 import digest
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.providers.acquisition_limit import AcquisitionLimit, POLL_SECONDS
from m3m3.providers.budget import BudgetDecision
from m3m3.providers import (
    CachePolicy, ProviderAuthFailure, ProviderBudget, ProviderBudgetExceeded, ProviderCooldownActive,
    ProviderError, ProviderFetchResult, ProviderMalformedResponse, ProviderQuotaExceeded,
    ProviderRateLimited, ProviderRuntime, ProviderTimeout, ProviderUnavailable,
    RetryPolicy, SemanticTTLCache,
)

from .client import GMGNCancelled, GMGNClient
from .extractors import extract_creator, extract_market, extract_security, extract_wallets
from .parser import unwrap_data


READ_ONLY_CAPABILITIES = frozenset({"token_info", "token_security"})
CHAIN_ARGUMENTS = {"solana": "sol"}
MAX_GMGN_REQUESTS_PER_MINUTE = 120


def validate_gmgn_request_budget(value: int) -> None:
    if type(value) is not int or not 1 <= value <= MAX_GMGN_REQUESTS_PER_MINUTE:
        raise ValueError(f"GMGN request budget must be 1..{MAX_GMGN_REQUESTS_PER_MINUTE} per minute")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _non_null(value: Mapping[str, Any]) -> dict[str, Any]:
    return {str(key): item for key, item in value.items() if item is not None}


def _timestamp(value: Any) -> str | None:
    try:
        if isinstance(value, bool) or value is None:
            return None
        if isinstance(value, (int, float)):
            number = float(value)
            if number > 10_000_000_000:
                number /= 1000.0
            parsed = datetime.fromtimestamp(number, tz=timezone.utc)
        elif isinstance(value, str) and value.strip():
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            return None
        return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    except (OSError, OverflowError, TypeError, ValueError):
        return None


@dataclass(frozen=True)
class GMGNComponentEvidenceV1:
    """Optional facts and their independent projection into decision history.

    PARTIAL describes the normalized provider facts. A None payload means
    those facts may enrich an evidence snapshot without supplying its decision
    input. GMGN security deliberately leaves the chain-specific payload to RPC.
    """

    payload: Mapping[str, Any] | None
    normalized_values: Mapping[str, Any]
    availability: str
    quality: float
    endpoint_families: tuple[str, ...]
    reason_codes: tuple[str, ...]
    observed_at_utc: str
    source_cutoff_utc: str
    raw_references: tuple[str, ...]
    from_cache: bool = False


@dataclass(frozen=True)
class _GMGNObservation:
    payload: dict[str, Any]
    observed_at_utc: str


@dataclass(frozen=True)
class GMGNAcquisitionV1:
    components: Mapping[str, GMGNComponentEvidenceV1] = field(default_factory=dict)
    failures: Mapping[str, str] = field(default_factory=dict)


class GMGNEvidenceProviderV1:
    """Conservative GMGN enrichment boundary with independent health state."""

    def __init__(
        self, *, client: GMGNClient | None = None,
        enabled: bool | None = None, max_requests_per_minute: int = 6,
        min_interval_seconds: float = 1.0, max_concurrency: int = 1,
        timeout_seconds: float = 12.0, cooldown_seconds: float = 60.0,
        cache_ttl_seconds: float = 300.0, cache_stale_seconds: float = 1800.0,
        cache_max_entries: int = 128,
        retry_policy: RetryPolicy | None = None,
        monotonic_clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], str] = _utc_now,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not 1 <= max_concurrency <= 2:
            raise ValueError("GMGN concurrency must be 1..2")
        validate_gmgn_request_budget(max_requests_per_minute)
        if timeout_seconds <= 0 or cooldown_seconds < 0:
            raise ValueError("GMGN timeout/cooldown must be bounded")
        self.enabled = bool(os.getenv("GMGN_API_KEY")) if enabled is None else bool(enabled)
        self.client = client or GMGNClient(timeout_seconds=max(1, int(timeout_seconds)))
        self.cooldown_seconds = float(cooldown_seconds)
        self.retry_policy = retry_policy or RetryPolicy(
            max_attempts=2, base_delay_seconds=0.5, max_delay_seconds=2.0,
            retryable_failure_kinds=frozenset({"TIMEOUT", "UNAVAILABLE"}),
        )
        self._monotonic_clock = monotonic_clock
        self._wall_clock = wall_clock
        self._sleep = sleep
        self._cooldown_until = 0.0
        self._semaphore = BoundedSemaphore(max_concurrency)
        self._coverage: Counter[str] = Counter()
        self._lock = Lock()
        self.runtime = ProviderRuntime(
            "gmgn", capabilities=READ_ONLY_CAPABILITIES,
            budget=ProviderBudget(
                min_interval_seconds=min_interval_seconds,
                max_requests_per_window=max_requests_per_minute,
                window_seconds=60.0, clock=monotonic_clock,
            ),
            cache=SemanticTTLCache({
                "token_info": CachePolicy(cache_ttl_seconds, cache_stale_seconds),
                "token_security": CachePolicy(cache_ttl_seconds, cache_stale_seconds),
            }, max_entries=cache_max_entries, clock=monotonic_clock),
            monotonic_clock=monotonic_clock,
        )

    def _preflight(self, operation: str) -> None:
        if not self.enabled:
            self.runtime.health.record_suppressed("MISSING_API_KEY")
            raise ProviderUnavailable("GMGN optional read-only provider disabled")
        remaining = self._cooldown_until - float(self._monotonic_clock())
        if remaining > 0:
            raise ProviderCooldownActive("gmgn", operation, remaining)

    @staticmethod
    def _failure(response: Any) -> ProviderError:
        text = " ".join(str(getattr(response, "stderr", "") or "").split()).upper()
        if "401" in text or "403" in text or "UNAUTHORIZED" in text or "FORBIDDEN" in text:
            return ProviderAuthFailure("GMGN read-only authentication rejected")
        if "429" in text or "RATE LIMIT" in text or "RATE_LIMIT" in text:
            return ProviderRateLimited("GMGN read-only endpoint rate limited")
        if "QUOTA" in text or "CREDIT" in text:
            return ProviderQuotaExceeded("GMGN read-only quota exhausted")
        return ProviderUnavailable("GMGN read-only endpoint unavailable")

    def _run_once(
        self, operation: str, chain: str, address: str, limit: AcquisitionLimit,
    ) -> dict[str, Any]:
        chain_arg = CHAIN_ARGUMENTS.get(chain)
        if chain_arg is None:
            raise ProviderUnavailable("GMGN chain capability unavailable")
        args = ["token", "info" if operation == "token_info" else "security",
                "--chain", chain_arg, "--address", address, "--raw"]
        try:
            while not self._semaphore.acquire(
                timeout=min(POLL_SECONDS, limit.remaining("gmgn", self._monotonic_clock)),
            ):
                pass
            try:
                remaining = limit.remaining("gmgn", self._monotonic_clock)
                response = self.client.run(
                    args,
                    **({"timeout_seconds": remaining} if limit.deadline is not None else {}),
                    **({"cancelled": limit.cancelled} if limit.cancelled is not None else {}),
                )
            finally:
                self._semaphore.release()
        except GMGNCancelled as exc:
            raise ProviderBudgetExceeded("gmgn", 0, "acquisition_stopped") from exc
        except subprocess.TimeoutExpired as exc:
            raise ProviderTimeout("GMGN read-only request timed out") from exc
        except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError) as exc:
            raise ProviderMalformedResponse("GMGN returned malformed JSON") from exc
        except OSError as exc:
            raise ProviderUnavailable("GMGN CLI unavailable") from exc
        if response.returncode != 0:
            raise self._failure(response)
        if not isinstance(response.payload, dict):
            raise ProviderMalformedResponse("GMGN response must be an object")
        value = unwrap_data(response.payload)
        if isinstance(value.get("token"), dict):
            value = value["token"]
        if not value:
            raise ProviderMalformedResponse("GMGN response object is empty")
        returned = value.get("address") or value.get("token_address")
        if returned is not None and str(returned).lower() != address.lower():
            raise ProviderMalformedResponse("GMGN response token identity mismatch")
        return dict(value)

    def _loader(
        self, operation: str, chain: str, address: str, limit: AcquisitionLimit,
    ) -> Callable[[], _GMGNObservation]:
        def load() -> _GMGNObservation:
            attempt = 1
            while True:
                try:
                    payload = self._run_once(operation, chain, address, limit)
                    limit.remaining("gmgn", self._monotonic_clock)
                    return _GMGNObservation(payload, utc_timestamp(self._wall_clock()))
                except ProviderRateLimited:
                    self._cooldown_until = max(
                        self._cooldown_until,
                        float(self._monotonic_clock()) + self.cooldown_seconds,
                    )
                    raise
                except ProviderQuotaExceeded:
                    self._cooldown_until = max(
                        self._cooldown_until,
                        float(self._monotonic_clock()) + max(300.0, self.cooldown_seconds),
                    )
                    raise
                except ProviderError as exc:
                    # Time-boxed campaign requests use one budget slot per CLI call.
                    if limit.deadline is not None or not self.retry_policy.should_retry(exc.kind, attempt):
                        raise
                    self.runtime.health.record_retry()
                    delay = self.retry_policy.delay_seconds(
                        attempt, retry_after_seconds=exc.retry_after_seconds,
                    )
                    if delay:
                        limit.sleep(delay, "gmgn", self._monotonic_clock, self._sleep)
                    attempt += 1
        return load

    def _fetch(
        self, operation: str, chain: str, address: str, limit: AcquisitionLimit = AcquisitionLimit(),
    ) -> ProviderFetchResult:
        def check_limit() -> float:
            return limit.remaining("gmgn", self._monotonic_clock)

        def preflight() -> None:
            check_limit()
            self._preflight(operation)

        def pace(decision: BudgetDecision) -> bool:
            if decision.reason != "min_interval" or decision.wait_seconds >= check_limit():
                return False
            limit.sleep(decision.wait_seconds, "gmgn", self._monotonic_clock, self._sleep)
            return True

        check_limit()
        result = self.runtime.fetch(
            operation, (chain, address), self._loader(operation, chain, address, limit),
            allow_stale_on_pressure=True, allow_stale_on_error=True,
            preflight=preflight,
            wait_for_budget=pace if limit.deadline is not None else None,
            wait_for_flight=(
                Event.wait if limit.deadline is None and limit.cancelled is None else
                lambda done: limit.wait(done, "gmgn", self._monotonic_clock)
            ),
        )
        check_limit()
        return result

    def _provenance(
        self, endpoint: str, result: ProviderFetchResult,
    ) -> dict[str, Any]:
        status = self.runtime.status()
        health = status["health"]
        health_ref = digest({
            "provider": "gmgn", "requests_started": health["requests_started"],
            "successes": health["successes"], "failures": health["failures"],
            "cache_hits": health["cache_hits"],
        })
        return {
            "provider": "GMGN", "auth_mode": "X-APIKEY+timestamp+client_id",
            "signed_auth": "OUT_OF_SCOPE", "endpoint_families": [endpoint],
            "freshness": result.freshness, "cache_age_seconds": result.cache_age_seconds,
            "evidence_source": result.source,
            "provider_health_ref": health_ref,
        }

    @staticmethod
    def _component(
        *, payload: Mapping[str, Any] | None, values: Mapping[str, Any],
        quality: float, endpoint: str, reasons: tuple[str, ...], result: ProviderFetchResult,
    ) -> GMGNComponentEvidenceV1:
        observation = result.value
        if result.freshness == "STALE":
            reasons += ("STALE_BUT_VALID_CACHE",)
        if result.refresh_error is not None:
            reasons += (f"PROVIDER_{result.refresh_error.kind}",)
            payload, quality = None, 0.0
        return GMGNComponentEvidenceV1(
            payload=payload, normalized_values=dict(values),
            availability="DEGRADED" if result.refresh_error is not None else "PARTIAL",
            quality=quality, endpoint_families=(endpoint,), reason_codes=reasons,
            observed_at_utc=observation.observed_at_utc,
            source_cutoff_utc=observation.observed_at_utc,
            raw_references=(digest({
                "provider": "GMGN", "endpoint_family": endpoint,
                "normalized_payload": {key: value for key, value in values.items() if key != "gmgn_provenance"},
            }),),
            from_cache=result.source != "LIVE",
        )

    def acquire(
        self, *, chain: str, address: str, evaluated_at_utc: str,
        deadline_monotonic: float | None = None,
        cancelled: Callable[[], bool] | None = None,
    ) -> GMGNAcquisitionV1:
        if chain not in CHAIN_ARGUMENTS:
            return GMGNAcquisitionV1(failures={"provider": "UNSUPPORTED_CHAIN"})
        limit = AcquisitionLimit(deadline_monotonic, cancelled)
        components: dict[str, GMGNComponentEvidenceV1] = {}
        failures: dict[str, str] = {}
        try:
            info_result = self._fetch("token_info", chain, address, limit)
            if info_result.refresh_error is not None:
                failures["token/info"] = info_result.refresh_error.kind
            info = info_result.value.payload
            market = _non_null(extract_market(info))
            wallets = _non_null(extract_wallets(info))
            creator = _non_null(extract_creator(info))
            info_provenance = self._provenance("token/info", info_result)
            holder_values: dict[str, Any] = {"gmgn_provenance": info_provenance}
            if "holder_count" in market:
                holder_values["holder_count"] = market["holder_count"]
            holder_provider_fields = {
                key: wallets[key] for key in (
                    "fresh_wallet_rate", "top_bundler_trader_percentage",
                    "top_rat_trader_percentage", "top_10_holder_rate",
                    "top70_sniper_hold_rate", "private_vault_hold_rate",
                ) if key in wallets
            }
            if holder_provider_fields:
                holder_values["gmgn_provider_fields"] = holder_provider_fields
            if len(holder_values) > 1:
                payload = ({"holder_count": holder_values["holder_count"]}
                           if "holder_count" in holder_values else None)
                components["holder"] = self._component(
                    payload=payload, values=holder_values,
                    quality=0.6 if payload else 0.45, endpoint="token/info",
                    reasons=("GMGN_OPTIONAL_ENRICHMENT", "HOLDER_LEVEL_1_COUNT_ONLY")
                    if payload else ("GMGN_OPTIONAL_ENRICHMENT", "PROVIDER_FIELDS_EVIDENCE_ONLY"),
                    result=info_result,
                )

            wallet_provider_fields = {key: value for key, value in wallets.items() if value is not None}
            smart = wallets.get("smart_wallets")
            if wallet_provider_fields:
                wallet_payload = ({"known_quality_wallet_count": smart}
                                  if type(smart) is int and smart >= 0 else None)
                wallet_values = {
                    "gmgn_provenance": info_provenance,
                    "gmgn_wallet_tags": wallet_provider_fields,
                    **(wallet_payload or {}),
                }
                components["wallet"] = self._component(
                    payload=wallet_payload, values=wallet_values,
                    quality=0.5, endpoint="token/info",
                    reasons=("GMGN_OPTIONAL_ENRICHMENT", "GMGN_PROVIDER_WALLET_LABELS"),
                    result=info_result,
                )

            creator_address = creator.get("creator_address")
            if isinstance(creator_address, str) and creator_address.strip():
                unsafe_history = _non_null({
                    key: creator.get(key) for key in (
                        "creator_open_count", "creator_created_count", "creator_ath_token",
                        "creator_ath_mc", "creator_ath_creation_timestamp",
                    )
                })
                developer_values = {
                    "chain": chain, "address": creator_address,
                    "creator_identity": creator_address,
                    "creator_identity_type": "gmgn_provider_reported_creator",
                    "gmgn_provenance": info_provenance,
                }
                reasons = ["GMGN_OPTIONAL_ENRICHMENT", "CREATOR_IDENTITY_AVAILABLE"]
                if unsafe_history:
                    developer_values["provider_reported_history"] = unsafe_history
                    reasons.extend(("POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"))
                components["developer"] = self._component(
                    payload=None, values=developer_values,
                    quality=0.45, endpoint="token/info", reasons=tuple(reasons), result=info_result,
                )

            fund_from, fund_at = creator.get("fund_from"), _timestamp(creator.get("fund_from_ts"))
            if isinstance(fund_from, str) and fund_from.strip() and fund_at is not None:
                if fund_at <= min(utc_timestamp(evaluated_at_utc), info_result.value.observed_at_utc):
                    lineage_payload = {
                        "relation_count": 1, "related_wallet_count": 1,
                        "funding_path_count": 1, "same_source_count": None,
                        "synchronized_count": None, "source_wallet": fund_from,
                        "relation_observed_at_utc": fund_at,
                    }
                    lineage_values = {**lineage_payload, "gmgn_provenance": info_provenance}
                    components["lineage"] = self._component(
                        payload=lineage_payload, values=lineage_values,
                        quality=0.55, endpoint="token/info",
                        reasons=("GMGN_OPTIONAL_ENRICHMENT", "EXPLICIT_FUNDING_RELATION"),
                        result=info_result,
                    )
                else:
                    failures["lineage"] = "POST_T_UNSAFE"
        except ProviderError as exc:
            failures["token/info"] = exc.kind

        try:
            security_result = self._fetch("token_security", chain, address, limit)
            if security_result.refresh_error is not None:
                failures["token/security"] = security_result.refresh_error.kind
            security = _non_null(extract_security(security_result.value.payload))
            if security:
                security_values = {
                    "chain": chain, "gmgn_security": security,
                    "gmgn_provenance": self._provenance("token/security", security_result),
                }
                components["security"] = self._component(
                    payload=None, values=security_values,
                    quality=0.6, endpoint="token/security",
                    reasons=("GMGN_OPTIONAL_ENRICHMENT", "SECURITY_COMPLEMENTS_PRIMARY_RPC"),
                    result=security_result,
                )
        except ProviderError as exc:
            failures["token/security"] = exc.kind

        with self._lock:
            self._coverage.update(components.keys())
        return GMGNAcquisitionV1(components=components, failures=failures)

    def status(self) -> dict[str, Any]:
        value = self.runtime.status()
        health = value["health"]
        with self._lock:
            coverage = dict(sorted(self._coverage.items()))
        remaining = max(0.0, self._cooldown_until - float(self._monotonic_clock()))
        return {
            **value,
            "enabled": self.enabled,
            "status": (
                "DISABLED" if not self.enabled else
                "DEGRADED" if health["consecutive_failures"] or remaining else "AVAILABLE"
            ),
            "auth_mode": "READ_ONLY_X_APIKEY",
            "signed_auth": "OUT_OF_SCOPE",
            "endpoint_families": ("token/info", "token/security"),
            "cooldown_seconds_remaining": remaining,
            "cooldown_suppressed": health["suppression_kinds"].get("RATE_LIMIT_COOLDOWN", 0),
            "singleflight_hits": value["singleflight_coalesced"],
            "enrichment_coverage": coverage,
        }


__all__ = [
    "GMGNAcquisitionV1", "GMGNComponentEvidenceV1", "GMGNEvidenceProviderV1",
    "READ_ONLY_CAPABILITIES",
]
