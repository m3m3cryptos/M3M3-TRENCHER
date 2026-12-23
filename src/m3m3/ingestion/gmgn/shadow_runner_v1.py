"""Continuous, non-invasive GMGN shadow V1 collection runner.

This module intentionally uses the discovery transport only.  It never calls
the legacy acquisition, adapter, tracking, ML, signal, risk or trading paths.
All persisted state belongs to the versioned ``shadow_v1_*`` SQLite tables.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import re
import time
from typing import Callable, Iterable

from m3m3.campaign import channel_bytes_v1 as counters
from m3m3.campaign.candidate_register_v1 import REGISTER_ENV, gmgn_candidate, record
from m3m3.core.config import (
    CYCLE_INTERVAL_SECONDS,
    DATA_DIR,
    MAX_TOKENS_PER_CYCLE,
    REQUEST_DELAY_SECONDS,
)
from m3m3.data_contract import QualityState
from m3m3.ingestion.market_provider_v1 import (
    MarketProviderStatusV1,
    MarketProviderWarningCodeV1,
)
from m3m3.storage.shadow_v1 import (
    append_shadow_observation,
    emit_all_discovery_providers_unavailable_v1,
    emit_market_provider_warning_v1,
    open_shadow_v1,
    record_market_provider_cycle_v1,
    summarize_shadow_campaign,
)

from .client import GMGNClient
from .discovery import CHAINS, discover_chain
from .v1 import GMGN_V1_PARSER_VERSION, normalize_gmgn_payload_v1


DEFAULT_SHADOW_DB = DATA_DIR / "shadow" / "m3m3_shadow_v1.db"
DEFAULT_LOG_FILE = DATA_DIR / "shadow" / "m3m3_shadow_v1.log"
MIN_CYCLE_INTERVAL_SECONDS = 30
DEFAULT_FAILURE_BACKOFF_SECONDS = 60
MAX_FAILURE_BACKOFF_SECONDS = 3600


@dataclass
class CycleResult:
    """Counts and non-sensitive diagnostics from one discovery cycle."""

    persisted: int = 0
    quality_counts: dict[str, int] = field(
        default_factory=lambda: {state.value: 0 for state in QualityState}
    )
    errors: int = 0
    rate_limited: bool = False
    rate_limit_message: str | None = None
    attempts: int = 0
    successes: int = 0
    auth_failures: int = 0


class _UtcFormatter(logging.Formatter):
    converter = time.gmtime


def utc_now_iso() -> str:
    """Return a timezone-aware timestamp for V1 observation provenance."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _safe_error(exc: BaseException) -> str:
    """Keep operational diagnostics useful without writing secret-like values."""
    text = " ".join(str(exc).split())[:1000]
    return re.sub(
        r"(?i)(api[_-]?key|authorization|bearer|token)\s*([=:])\s*\S+",
        r"\1\2[REDACTED]",
        text,
    )


def is_rate_limited(message: str) -> bool:
    """Match the existing GMGN 429/rate-limit semantics without importing scanner."""
    text = message.upper()
    return "429" in text or "RATE_LIMIT" in text or "RATE LIMIT" in text


def is_auth_failure(message: str) -> bool:
    text = message.upper()
    return any(marker in text for marker in (
        "GMGN_API_KEY IS REQUIRED", "HTTP 401", "HTTP 403",
        "UNAUTHORIZED", "FORBIDDEN",
    ))


def rate_limit_wait_seconds(message: str) -> int:
    """Honor a provider reset hint; otherwise use the existing 60-second cooldown."""
    match = re.search(r"~\s*(\d+)s\s+remaining", message, re.IGNORECASE)
    return (int(match.group(1)) + 5) if match else DEFAULT_FAILURE_BACKOFF_SECONDS


def failure_backoff_seconds(failures: int) -> int:
    """Use the existing bounded 60, 120, 240... failure-backoff progression."""
    return min(
        MAX_FAILURE_BACKOFF_SECONDS,
        DEFAULT_FAILURE_BACKOFF_SECONDS * (2 ** min(max(1, failures) - 1, 6)),
    )


def configure_logging(log_file: Path, *, level: str = "INFO") -> logging.Logger:
    """Create console and file logging under the isolated shadow directory."""
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("m3m3.gmgn.shadow_v1")
    logger.setLevel(getattr(logging, level.upper()))
    logger.propagate = False
    if logger.handlers:
        return logger
    formatter = _UtcFormatter("%(asctime)sZ %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S")
    stream = logging.StreamHandler()
    stream.setFormatter(formatter)
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(stream)
    logger.addHandler(file_handler)
    return logger


def _campaign_line(connection, errors: int, chains: tuple[str, ...] = CHAINS) -> str:
    summary = summarize_shadow_campaign(connection)
    by_chain = summary["by_chain"]
    chain_count = lambda chain: sum(by_chain.get(chain, {}).values())
    quality = summary["quality_state_counts"]
    labels = {"sol": "SOL", "robinhood": "Robinhood"}
    chain_counts = " ".join(f"{labels[chain]}_observations={chain_count(chain)}" for chain in chains)
    return (
        "SHADOW_V1_STATUS "
        f"observations={summary['total_observations']} "
        f"ACCEPT={quality['ACCEPT']} DEGRADED={quality['DEGRADED']} REJECT={quality['REJECT']} "
        f"errors={errors} unique_tokens={summary['unique_tokens']} "
        f"{chain_counts}"
    )


def _stop_requested(stop_file: Path | None) -> bool:
    return stop_file is not None and stop_file.is_file()


def _sleep_with_stop_check(
    seconds: float,
    *,
    stop_file: Path | None,
    sleep: Callable[[float], None],
) -> bool:
    """Permit the Windows campaign stop script to request a clean close."""
    deadline = time.monotonic() + seconds
    while True:
        if _stop_requested(stop_file):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        sleep(min(5.0, remaining))


def run_shadow_cycle(
    connection,
    *,
    client: GMGNClient | None = None,
    chains: Iterable[str] = CHAINS,
    limit: int = MAX_TOKENS_PER_CYCLE,
    request_delay_seconds: float = REQUEST_DELAY_SECONDS,
    logger: logging.Logger | None = None,
    sleep: Callable[[float], None] = time.sleep,
    cycle_index: int = 0,
) -> CycleResult:
    """Collect one discovery pass and append only V1 evidence to shadow storage."""
    client = client or GMGNClient()
    selected_chains = tuple(chains)
    result = CycleResult()
    for index, chain in enumerate(selected_chains):
        result.attempts += 1
        transfer = counters.discovery_transfer(counters.GMGN)
        if isinstance(client, GMGNClient):
            client.transfer = transfer
        try:
            _, tokens = discover_chain(chain, client=client, limit=limit)
        except Exception as exc:  # One chain must not stop the other chain.
            if transfer is not None:
                transfer.append()
            result.errors += 1
            detail = _safe_error(exc)
            if is_rate_limited(detail):
                result.rate_limited = True
                result.rate_limit_message = str(exc)
            if is_auth_failure(detail):
                result.auth_failures += 1
            if logger:
                logger.warning("discovery_error chain=%s detail=%s", chain, detail)
            continue

        result.successes += 1

        captured_at = utc_now_iso()
        raw_reference = f"gmgn://market/trenches?chain={chain}&type=new_creation"
        candidate_ids = {}
        candidates = []
        collect = bool(os.getenv(REGISTER_ENV))
        # ``extract_tokens`` aggregates provider categories, while GMGN's
        # limit applies to a category. Enforce the configured campaign budget
        # again locally so one request cannot expand the shadow workload.
        for rank, token in enumerate(tokens[:limit], 1):
            try:
                candidate = normalize_gmgn_payload_v1(
                    token,
                    chain=chain,
                    captured_at_utc=captured_at,
                    ingested_at_utc=utc_now_iso(),
                    endpoint="GMGN:market/trenches",
                    raw_reference=raw_reference,
                )
                candidates.append((rank, candidate))
            except Exception as exc:  # A malformed token remains an isolated error.
                result.errors += 1
                if logger:
                    logger.warning("token_error chain=%s detail=%s", chain, _safe_error(exc))
        write_started = time.monotonic()
        for rank, candidate in candidates:
            try:
                append_shadow_observation(connection, candidate, **({"transfer": transfer} if transfer else {}))
                if collect:
                    candidate_ids[rank] = (candidate.observation.identity.observation_id, candidate.raw_hash)
                result.persisted += 1
                result.quality_counts[candidate.quality.state.value] += 1
            except Exception as exc:
                result.errors += 1
                if logger:
                    logger.warning("token_error chain=%s detail=%s", chain, _safe_error(exc))
        connection.commit()
        if transfer is not None:
            transfer.append(committed=True)
        write_seconds = time.monotonic() - write_started
        if logger and write_seconds >= 0.1:
            logger.info("market_write role=gmgn_trenches pid=%s chain=%s rows=%s seconds=%.3f",
                        os.getpid(), chain, len(candidates), write_seconds)
        if collect:
            record(lambda: [
                gmgn_candidate(token, cycle=cycle_index, chain=chain, received=captured_at, rank=rank,
                               cap=limit, observation=candidate_ids.get(rank))
                for rank, token in enumerate(tokens, 1)
            ], count=len(tokens), operation="gmgn_discovery")
        if index < len(selected_chains) - 1 and request_delay_seconds > 0:
            sleep(request_delay_seconds)
    status = (
        MarketProviderStatusV1.AVAILABLE
        if result.errors == 0 and result.successes
        else MarketProviderStatusV1.DEGRADED
        if result.successes
        else MarketProviderStatusV1.UNAVAILABLE
    )
    recorded_at = utc_now_iso()
    record_market_provider_cycle_v1(
        connection,
        provider_name="gmgn_discovery",
        provider_version=GMGN_V1_PARSER_VERSION,
        status=status.value,
        attempts=result.attempts,
        successes=result.successes,
        failures=result.errors,
        auth_failures=result.auth_failures,
        rate_limits=int(result.rate_limited),
        observations=result.persisted,
        recorded_at_utc=recorded_at,
    )
    warning = (
        MarketProviderWarningCodeV1.GMGN_AUTH_FAILED
        if result.auth_failures
        else MarketProviderWarningCodeV1.GMGN_RATE_LIMITED
        if result.rate_limited
        else MarketProviderWarningCodeV1.GMGN_PROVIDER_DEGRADED
        if result.errors
        else None
    )
    if warning is not None:
        emit_market_provider_warning_v1(
            connection,
            provider_name="gmgn_discovery",
            code=warning.value,
            cycle=cycle_index,
            recorded_at_utc=recorded_at,
            context={"failures": result.errors},
        )
    emit_all_discovery_providers_unavailable_v1(
        connection, cycle=cycle_index, recorded_at_utc=recorded_at,
    )
    connection.commit()
    return result


def run_forever(
    *,
    db_path: Path = DEFAULT_SHADOW_DB,
    log_file: Path = DEFAULT_LOG_FILE,
    interval_seconds: int = CYCLE_INTERVAL_SECONDS,
    request_delay_seconds: float = REQUEST_DELAY_SECONDS,
    limit: int = MAX_TOKENS_PER_CYCLE,
    once: bool = False,
    chains: tuple[str, ...] = CHAINS,
    client: GMGNClient | None = None,
    stop_file: Path | None = None,
    sleep: Callable[[float], None] = time.sleep,
    logger: logging.Logger | None = None,
) -> int:
    """Run V1 shadow collection until Ctrl+C, closing SQLite cleanly on exit."""
    if interval_seconds < MIN_CYCLE_INTERVAL_SECONDS:
        raise ValueError(f"interval_seconds must be at least {MIN_CYCLE_INTERVAL_SECONDS}")
    if request_delay_seconds < 0:
        raise ValueError("request_delay_seconds must not be negative")
    if not 1 <= limit <= MAX_TOKENS_PER_CYCLE:
        raise ValueError(f"limit must be between 1 and {MAX_TOKENS_PER_CYCLE}")

    if not chains or set(chains) - set(CHAINS):
        raise ValueError("chains must be a non-empty subset of GMGN shadow chains")
    logger = logger or configure_logging(log_file)
    connection = open_shadow_v1(db_path)
    errors = 0
    failure_streak = 0
    started = utc_now_iso()
    logger.info(
        "shadow_v1_started db=%s chains=%s limit=%s interval_seconds=%s request_delay_seconds=%s",
        db_path, ",".join(chains), limit, interval_seconds, request_delay_seconds,
    )
    cycle_index = 0
    try:
        while True:
            if _stop_requested(stop_file):
                logger.info("shadow_v1_stop_requested source=stop_file")
                return 0
            cycle = run_shadow_cycle(
                connection,
                client=client,
                chains=chains,
                limit=limit,
                request_delay_seconds=request_delay_seconds,
                logger=logger,
                sleep=sleep,
                cycle_index=cycle_index,
            )
            errors += cycle.errors
            logger.info(
                "shadow_v1_cycle persisted=%s accept=%s degraded=%s reject=%s cycle_errors=%s",
                cycle.persisted,
                cycle.quality_counts["ACCEPT"], cycle.quality_counts["DEGRADED"],
                cycle.quality_counts["REJECT"], cycle.errors,
            )
            logger.info(_campaign_line(connection, errors, chains))
            if once:
                return 0
            cycle_index += 1
            if cycle.errors:
                failure_streak += 1
                wait_seconds = (
                    rate_limit_wait_seconds(cycle.rate_limit_message or "")
                    if cycle.rate_limited
                    else failure_backoff_seconds(failure_streak)
                )
                logger.warning(
                    "shadow_v1_backoff seconds=%s reason=%s",
                    wait_seconds,
                    "rate_limit" if cycle.rate_limited else "discovery_or_token_error",
                )
            else:
                failure_streak = 0
                wait_seconds = interval_seconds
            if _sleep_with_stop_check(max(interval_seconds, wait_seconds), stop_file=stop_file, sleep=sleep):
                logger.info("shadow_v1_stop_requested source=stop_file")
                return 0
    except KeyboardInterrupt:
        logger.info("shadow_v1_stop_requested")
        return 0
    finally:
        connection.commit()
        connection.close()
        logger.info("shadow_v1_stopped started_at=%s stopped_at=%s", started, utc_now_iso())


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the isolated M3M3 GMGN shadow V1 campaign")
    parser.add_argument("--db", type=Path, default=DEFAULT_SHADOW_DB, help="Shadow SQLite target")
    parser.add_argument("--log-file", type=Path, default=DEFAULT_LOG_FILE, help="Shadow campaign log")
    parser.add_argument("--interval", type=int, default=CYCLE_INTERVAL_SECONDS, help="Seconds between cycles (minimum 30)")
    parser.add_argument("--request-delay", type=float, default=REQUEST_DELAY_SECONDS, help="Seconds between chain discovery calls")
    parser.add_argument("--limit", type=int, default=MAX_TOKENS_PER_CYCLE, help="Maximum discovery rows per chain")
    parser.add_argument("--chains", nargs="+", choices=CHAINS, default=CHAINS)
    parser.add_argument("--once", action="store_true", help="Run one short cycle and exit")
    parser.add_argument("--stop-file", type=Path, help="Optional cooperative-stop signal file")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return run_forever(
            db_path=args.db,
            log_file=args.log_file,
            interval_seconds=args.interval,
            request_delay_seconds=args.request_delay,
            limit=args.limit,
            stop_file=args.stop_file,
            once=args.once,
            chains=tuple(args.chains),
        )
    except ValueError as exc:
        build_parser().error(str(exc))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
