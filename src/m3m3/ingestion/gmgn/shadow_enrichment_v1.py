"""Conservative GMGN token/info enrichment for the isolated V1 shadow campaign.

It reads addresses previously collected from ``GMGN:market/trenches`` and
appends a separate ``GMGN:token/info`` observation.  It never joins, replaces
or changes the meaning of either source's observations.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from pathlib import Path
import re
import sqlite3
import time
from typing import Callable, Iterable

from m3m3.core.config import MAX_TOKENS_PER_CYCLE, REQUEST_DELAY_SECONDS
from m3m3.data_contract import QualityState
from m3m3.ingestion.market_provider_v1 import (
    MarketProviderStatusV1,
    MarketProviderWarningCodeV1,
)
from m3m3.storage.shadow_v1 import (
    append_shadow_observation,
    emit_market_provider_warning_v1,
    open_shadow_v1,
    record_market_provider_cycle_v1,
)

from .client import GMGNClient
from .discovery import CHAINS
from .shadow_runner_v1 import (
    DEFAULT_LOG_FILE,
    DEFAULT_SHADOW_DB,
    MIN_CYCLE_INTERVAL_SECONDS,
    configure_logging,
    failure_backoff_seconds,
    is_auth_failure,
    is_rate_limited,
    rate_limit_wait_seconds,
    utc_now_iso,
)
from .v1 import GMGN_V1_PARSER_VERSION, normalize_gmgn_payload_v1


DEFAULT_ENRICHMENT_LOG_FILE = DEFAULT_LOG_FILE.with_name("m3m3_shadow_v1_enrichment.log")
DEFAULT_ENRICHMENT_INTERVAL_SECONDS = 300
DEFAULT_TOKENS_PER_CHAIN = 5
MIN_REQUEST_DELAY_SECONDS = 2.0


@dataclass
class EnrichmentCycleResult:
    """Per-cycle results, kept separate from the trenches collector counters."""

    selected: int = 0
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


def _safe_error(exc: BaseException) -> str:
    text = " ".join(str(exc).split())[:1000]
    return re.sub(
        r"(?i)(api[_-]?key|authorization|bearer|token)\s*([=:])\s*\S+",
        r"\1\2[REDACTED]",
        text,
    )


def select_trench_targets(connection, chain: str, *, limit: int) -> list[str]:
    """Prefer recent trench tokens that have not yet received token/info evidence."""
    rows = connection.execute(
        """
        SELECT trenches.address,
               MAX(trenches.captured_at_utc) AS latest_trenches_at,
               MAX(info.captured_at_utc) AS latest_token_info_at
        FROM shadow_v1_observations AS trenches
        LEFT JOIN shadow_v1_observations AS info
          ON info.chain=trenches.chain
         AND info.address=trenches.address
         AND info.source_identifier='GMGN:token/info'
        WHERE trenches.chain=?
          AND trenches.source_identifier='GMGN:market/trenches'
        GROUP BY trenches.address
        ORDER BY
          CASE WHEN MAX(info.captured_at_utc) IS NULL THEN 0 ELSE 1 END,
          MAX(info.captured_at_utc) ASC,
          MAX(trenches.captured_at_utc) DESC
        LIMIT ?
        """,
        (chain, limit),
    ).fetchall()
    return [str(row["address"]) for row in rows if row["address"]]


def run_enrichment_cycle(
    connection,
    *,
    client: GMGNClient | None = None,
    chains: Iterable[str] = CHAINS,
    tokens_per_chain: int = DEFAULT_TOKENS_PER_CHAIN,
    request_delay_seconds: float = REQUEST_DELAY_SECONDS,
    logger=None,
    sleep: Callable[[float], None] = time.sleep,
    cycle_index: int = 0,
) -> EnrichmentCycleResult:
    """Fetch and append explicit token/info evidence for recent trench tokens."""
    client = client or GMGNClient()
    result = EnrichmentCycleResult()
    selected_chains = tuple(chains)
    for chain_index, chain in enumerate(selected_chains):
        targets = select_trench_targets(connection, chain, limit=tokens_per_chain)
        result.selected += len(targets)
        for target_index, address in enumerate(targets):
            result.attempts += 1
            try:
                response = client.run([
                    "token", "info", "--chain", chain, "--address", address, "--raw",
                ])
                if response.returncode != 0:
                    raise RuntimeError(response.stderr or f"GMGN token/info exit={response.returncode}")
                candidate = normalize_gmgn_payload_v1(
                    response.payload,
                    chain=chain,
                    captured_at_utc=utc_now_iso(),
                    ingested_at_utc=utc_now_iso(),
                    endpoint="GMGN:token/info",
                    raw_reference=f"gmgn://token/info?chain={chain}&address={address}",
                )
                # Commit the raw evidence, observation and features together before
                # any provider call or inter-request delay can block this writer.
                with connection:
                    append_shadow_observation(connection, candidate)
                result.persisted += 1
                result.successes += 1
                result.quality_counts[candidate.quality.state.value] += 1
            except Exception as exc:  # One token must not block the rest of the campaign.
                result.errors += 1
                detail = _safe_error(exc)
                if is_rate_limited(detail):
                    result.rate_limited = True
                    result.rate_limit_message = str(exc)
                if is_auth_failure(detail):
                    result.auth_failures += 1
                if logger:
                    code = getattr(exc, "sqlite_errorcode", 0)
                    if code & 0xFF == sqlite3.SQLITE_BUSY:
                        logger.warning(
                            "token_info_error operation=append_shadow_observation sqlite_errorcode=%s "
                            "sqlite_errorname=%s chain=%s address=%s detail=%s",
                            code, exc.sqlite_errorname, chain, address, detail,
                        )
                    else:
                        logger.warning("token_info_error chain=%s address=%s detail=%s", chain, address, detail)
            if target_index < len(targets) - 1 and request_delay_seconds:
                sleep(request_delay_seconds)
        if chain_index < len(selected_chains) - 1 and targets and request_delay_seconds:
            sleep(request_delay_seconds)
    status = (
        MarketProviderStatusV1.AVAILABLE
        if result.errors == 0
        else MarketProviderStatusV1.DEGRADED
        if result.successes
        else MarketProviderStatusV1.UNAVAILABLE
    )
    recorded_at = utc_now_iso()
    record_market_provider_cycle_v1(
        connection,
        provider_name="gmgn_enrichment",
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
            provider_name="gmgn_enrichment",
            code=warning.value,
            cycle=cycle_index,
            recorded_at_utc=recorded_at,
            context={"failures": result.errors},
        )
    connection.commit()
    return result


def _source_counts(connection) -> dict[str, int]:
    return {
        str(row["source_identifier"]): int(row["count"])
        for row in connection.execute(
            "SELECT source_identifier, COUNT(*) AS count FROM shadow_v1_observations GROUP BY source_identifier"
        )
    }


def _stop_requested(stop_file: Path | None) -> bool:
    return stop_file is not None and stop_file.is_file()


def _sleep_with_stop_check(
    seconds: float,
    *,
    stop_file: Path | None,
    sleep: Callable[[float], None],
) -> bool:
    """Permit a campaign-wide cooperative stop without killing SQLite writers."""
    deadline = time.monotonic() + seconds
    while True:
        if _stop_requested(stop_file):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        sleep(min(5.0, remaining))


def run_forever(
    *,
    db_path: Path = DEFAULT_SHADOW_DB,
    log_file: Path = DEFAULT_ENRICHMENT_LOG_FILE,
    chains: Iterable[str] = CHAINS,
    tokens_per_chain: int = DEFAULT_TOKENS_PER_CHAIN,
    interval_seconds: int = DEFAULT_ENRICHMENT_INTERVAL_SECONDS,
    request_delay_seconds: float = REQUEST_DELAY_SECONDS,
    once: bool = False,
    client: GMGNClient | None = None,
    stop_file: Path | None = None,
    sleep: Callable[[float], None] = time.sleep,
    logger=None,
) -> int:
    """Run conservative token/info enrichment until Ctrl+C, without stopping trenches."""
    selected_chains = tuple(str(chain).lower() for chain in chains)
    if not selected_chains or set(selected_chains) - set(CHAINS):
        raise ValueError(f"chains must be a non-empty subset of {', '.join(CHAINS)}")
    if interval_seconds < MIN_CYCLE_INTERVAL_SECONDS:
        raise ValueError(f"interval_seconds must be at least {MIN_CYCLE_INTERVAL_SECONDS}")
    if request_delay_seconds < MIN_REQUEST_DELAY_SECONDS:
        raise ValueError(f"request_delay_seconds must be at least {MIN_REQUEST_DELAY_SECONDS}")
    if not 1 <= tokens_per_chain <= MAX_TOKENS_PER_CYCLE:
        raise ValueError(f"tokens_per_chain must be between 1 and {MAX_TOKENS_PER_CYCLE}")

    logger = logger or configure_logging(log_file)
    connection = open_shadow_v1(db_path)
    errors = failure_streak = 0
    started = utc_now_iso()
    cycle_index = 0
    logger.info(
        "shadow_v1_token_info_started db=%s chains=%s tokens_per_chain=%s interval_seconds=%s request_delay_seconds=%s",
        db_path, ",".join(selected_chains), tokens_per_chain, interval_seconds, request_delay_seconds,
    )
    try:
        while True:
            if _stop_requested(stop_file):
                logger.info("shadow_v1_token_info_stop_requested source=stop_file")
                return 0
            cycle = run_enrichment_cycle(
                connection,
                client=client,
                chains=selected_chains,
                tokens_per_chain=tokens_per_chain,
                request_delay_seconds=request_delay_seconds,
                logger=logger,
                sleep=sleep,
                cycle_index=cycle_index,
            )
            errors += cycle.errors
            logger.info(
                "shadow_v1_token_info_cycle selected=%s persisted=%s accept=%s degraded=%s reject=%s cycle_errors=%s",
                cycle.selected, cycle.persisted, cycle.quality_counts["ACCEPT"],
                cycle.quality_counts["DEGRADED"], cycle.quality_counts["REJECT"], cycle.errors,
            )
            logger.info("shadow_v1_token_info_sources=%s errors=%s", _source_counts(connection), errors)
            if once:
                return 0
            cycle_index += 1
            if cycle.errors:
                failure_streak += 1
                backoff = (
                    rate_limit_wait_seconds(cycle.rate_limit_message or "")
                    if cycle.rate_limited
                    else failure_backoff_seconds(failure_streak)
                )
                logger.warning(
                    "shadow_v1_token_info_backoff seconds=%s reason=%s",
                    backoff, "rate_limit" if cycle.rate_limited else "token_info_error",
                )
            else:
                failure_streak = 0
                backoff = interval_seconds
            if _sleep_with_stop_check(max(interval_seconds, backoff), stop_file=stop_file, sleep=sleep):
                logger.info("shadow_v1_token_info_stop_requested source=stop_file")
                return 0
    except KeyboardInterrupt:
        logger.info("shadow_v1_token_info_stop_requested")
        return 0
    finally:
        connection.commit()
        connection.close()
        logger.info("shadow_v1_token_info_stopped started_at=%s stopped_at=%s", started, utc_now_iso())


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run conservative M3M3 GMGN token/info shadow enrichment")
    parser.add_argument("--db", type=Path, default=DEFAULT_SHADOW_DB, help="Existing shadow SQLite target")
    parser.add_argument("--log-file", type=Path, default=DEFAULT_ENRICHMENT_LOG_FILE, help="Enrichment log target")
    parser.add_argument("--chains", nargs="+", default=list(CHAINS), choices=CHAINS, help="Chains to enrich")
    parser.add_argument("--tokens-per-chain", type=int, default=DEFAULT_TOKENS_PER_CHAIN, help="Recent trench tokens to enrich per chain")
    parser.add_argument("--interval", type=int, default=DEFAULT_ENRICHMENT_INTERVAL_SECONDS, help="Seconds between enrichment cycles")
    parser.add_argument("--request-delay", type=float, default=REQUEST_DELAY_SECONDS, help="Seconds between GMGN requests (minimum 2)")
    parser.add_argument("--once", action="store_true", help="Run one conservative cycle and exit")
    parser.add_argument("--stop-file", type=Path, help="Optional cooperative-stop signal file")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return run_forever(
            db_path=args.db,
            log_file=args.log_file,
            chains=args.chains,
            tokens_per_chain=args.tokens_per_chain,
            interval_seconds=args.interval,
            request_delay_seconds=args.request_delay,
            stop_file=args.stop_file,
            once=args.once,
        )
    except ValueError as exc:
        build_parser().error(str(exc))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
