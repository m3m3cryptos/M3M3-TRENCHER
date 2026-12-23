"""Isolated GeckoTerminal NEW/TRENDING/TOP shadow collector."""
from __future__ import annotations

import argparse
from concurrent.futures import Future
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sqlite3
from threading import Thread
import time
from typing import Callable, Iterable

from m3m3.providers import ProviderError
from m3m3.campaign import channel_bytes_v1 as counters
from m3m3.campaign.candidate_register_v1 import REGISTER_ENV, gecko_candidate, record
from m3m3.ingestion.market_provider_v1 import (
    MarketProviderInvalidObservationV1,
    MarketProviderStatusV1,
    MarketProviderWarningCodeV1,
)
from m3m3.storage.gecko_shadow_v1 import (
    append_gecko_observation,
    open_gecko_shadow_v1,
    summarize_gecko_shadow_v1,
)
from m3m3.storage.shadow_v1 import (
    append_shadow_observation_idempotent,
    emit_all_discovery_providers_unavailable_v1,
    emit_market_provider_warning_v1,
    ensure_shadow_v1_schema,
    record_market_provider_cycle_v1,
)

from .client import GeckoClient, GeckoFetch, SUPPORTED_VIEWS
from .canonical_v1 import GECKO_PROVIDER_VERSION, normalize_gecko_pool_v1
from .normalizer import normalize_pool_payload


DEFAULT_DB = Path("data/prospective/gecko_shadow_v1.sqlite3")
DEFAULT_LOG = Path("data/prospective/gecko_shadow_v1.jsonl")
DEFAULT_INTERVAL_SECONDS = 30
DEFAULT_REQUEST_DELAY_SECONDS = 12.5
DEFAULT_LIMIT_PER_VIEW = 20
DEFAULT_CHAINS = ("sol", "robinhood")
CONTINUOUS_CONTEXT_VIEWS = ("trending_pools", "top_pools")
MIN_CONTINUOUS_INTERVAL_SECONDS = 30


def _stop_requested(stop_file: Path | None) -> bool:
    return stop_file is not None and stop_file.is_file()


def _sleep_with_stop_check(
    seconds: float,
    *,
    stop_file: Path | None,
    sleep: Callable[[float], None],
) -> bool:
    deadline = time.monotonic() + seconds
    while True:
        if _stop_requested(stop_file):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        sleep(min(1.0, remaining))


class _StopRequested(Exception):
    """Leave the unfinished cycle and close the worker's SQLite connection."""


def _check_stop(stop_file: Path | None) -> None:
    if _stop_requested(stop_file):
        raise _StopRequested


def _fetch_pools(client: GeckoClient, chain: str, view: str, stop_file: Path | None) -> GeckoFetch:
    if stop_file is None:
        return client.fetch_pools(chain, view, page=1)

    # urllib may still be waiting on DNS or a socket at shutdown. Only this
    # read runs off-thread. All persistence stays on the worker's main thread.
    result: Future[GeckoFetch] = Future()

    def fetch() -> None:
        try:
            _check_stop(stop_file)
            result.set_result(client.fetch_pools(chain, view, page=1))
        except BaseException as error:
            result.set_exception(error)

    reader = Thread(target=fetch, name="gecko-http", daemon=True)
    reader.start()
    while reader.is_alive():
        _check_stop(stop_file)
        reader.join(timeout=0.25)
    _check_stop(stop_file)
    return result.result()


def _begin_write(connection: sqlite3.Connection, stop_file: Path | None) -> None:
    if stop_file is None or connection.in_transaction:
        return
    # Preserve the connection's lock budget while allowing a stop between waits.
    timeout_ms = connection.execute("PRAGMA busy_timeout").fetchone()[0]
    deadline = time.monotonic() + timeout_ms / 1000
    connection.execute(f"PRAGMA busy_timeout = {min(timeout_ms, 250)}")
    try:
        while True:
            _check_stop(stop_file)
            try:
                connection.execute("BEGIN IMMEDIATE")
                return
            except sqlite3.OperationalError as error:
                if error.sqlite_errorcode != sqlite3.SQLITE_BUSY or time.monotonic() >= deadline:
                    raise
    finally:
        connection.execute(f"PRAGMA busy_timeout = {timeout_ms}")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass
class GeckoCycleResult:
    fetches: int = 0
    persisted: int = 0
    canonical_persisted: int = 0
    duplicates: int = 0
    skipped_resources: int = 0
    errors: int = 0
    rate_limited: int = 0
    invalid_observations: int = 0
    provenance_missing: int = 0
    by_chain_view: dict[str, int] = field(default_factory=dict)
    failure_kinds: dict[str, int] = field(default_factory=dict)


def _record_failure(result: GeckoCycleResult, kind: str) -> None:
    result.errors += 1
    result.failure_kinds[kind] = result.failure_kinds.get(kind, 0) + 1
    if kind == "RATE_LIMITED":
        result.rate_limited += 1


def continuous_pairs(cycle_index: int, chains: tuple[str, ...] = DEFAULT_CHAINS) -> tuple[tuple[str, str], ...]:
    """Prioritize NEW on every cycle and rotate slower context views."""
    if type(cycle_index) is not int or cycle_index < 0:
        raise ValueError("cycle_index must be a nonnegative exact integer")
    context = CONTINUOUS_CONTEXT_VIEWS[
        cycle_index % len(CONTINUOUS_CONTEXT_VIEWS)
    ]
    return tuple((chain, view) for view in ("new_pools", context) for chain in chains)


def run_cycle(
    connection,
    *,
    client: GeckoClient | None = None,
    chains: Iterable[str] = DEFAULT_CHAINS,
    views: Iterable[str] = SUPPORTED_VIEWS,
    pairs: Iterable[tuple[str, str]] | None = None,
    limit_per_view: int = DEFAULT_LIMIT_PER_VIEW,
    request_delay_seconds: float = DEFAULT_REQUEST_DELAY_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    logger: logging.Logger | None = None,
    canonical_output: bool = False,
    cycle_index: int = 0,
    stop_file: Path | None = None,
) -> GeckoCycleResult:
    if limit_per_view < 1:
        raise ValueError("limit_per_view must be >= 1")
    if request_delay_seconds < 0:
        raise ValueError("request_delay_seconds must be >= 0")

    client = client or GeckoClient()
    combinations = (
        list(pairs)
        if pairs is not None
        else [(chain, view) for chain in tuple(chains) for view in tuple(views)]
    )
    for chain, view in combinations:
        if chain not in DEFAULT_CHAINS:
            raise ValueError(f"unsupported Gecko shadow chain: {chain}")
        if view not in SUPPORTED_VIEWS:
            raise ValueError(f"unsupported Gecko shadow view: {view}")
    result = GeckoCycleResult()
    if canonical_output:
        ensure_shadow_v1_schema(connection)

    for index, (chain, view) in enumerate(combinations):
        observations = ()
        duplicate_ids = set()
        failure = None
        transfer = counters.discovery_transfer(counters.GECKO)
        if isinstance(client, GeckoClient):
            client.transfer = transfer
        try:
            _check_stop(stop_file)
            fetched = _fetch_pools(client, chain, view, stop_file)
            result.fetches += 1
            observed_at = fetched.observed_at_utc or utc_now_iso()
            observations = normalize_pool_payload(
                fetched.payload,
                chain=fetched.chain,
                network=fetched.network,
                view=fetched.view,
                observed_at_utc=observed_at,
                raw_reference=fetched.url,
            )
            selected = observations[:limit_per_view]
            result.skipped_resources += max(0, len(observations) - len(selected))
            write_started = time.monotonic()
            if selected:
                _begin_write(connection, stop_file)
            writer_acquired = time.monotonic()
            available_at = max((observed_at, utc_now_iso()), key=lambda value: datetime.fromisoformat(value.replace("Z", "+00:00")))
            for observation in selected:
                _check_stop(stop_file)
                inserted = append_gecko_observation(
                    connection,
                    observation,
                    raw_payload=fetched.payload, **({"transfer": transfer} if transfer else {}),
                    provider_source=fetched.provider_source,
                    freshness=fetched.freshness,
                    cache_age_seconds=fetched.cache_age_seconds,
                    reuse_validated_fetch=fetched.observed_at_utc is not None and fetched.provider_source != "LIVE",
                )
                result.persisted += int(inserted)
                result.duplicates += int(not inserted)
                if not inserted:
                    duplicate_ids.add(observation.observation_id)
                if canonical_output:
                    previous = connection.execute(
                        "SELECT ingested_at_utc FROM shadow_v1_observations WHERE observation_id=?",
                        (observation.observation_id,),
                    ).fetchone()
                    result.canonical_persisted += int(
                        append_shadow_observation_idempotent(
                            connection,
                            normalize_gecko_pool_v1(
                                observation, raw_payload=fetched.payload,
                                available_at_utc=available_at if previous is None else previous[0],
                            ), **({"transfer": transfer} if transfer else {}),
                        )
                    )
            _check_stop(stop_file)
            connection.commit()
            write_seconds = time.monotonic() - writer_acquired
            wait_seconds = writer_acquired - write_started
            if logger and max(wait_seconds, write_seconds) >= 0.1:
                logger.info("market_write role=gecko_native pid=%s chain=%s rows=%s wait_seconds=%.3f seconds=%.3f",
                            os.getpid(), chain, len(selected), wait_seconds, write_seconds)
            result.by_chain_view[f"{fetched.chain}:{view}"] = len(selected)
        except _StopRequested:
            connection.rollback()
            failure = "STOP_REQUESTED"
            raise
        except ProviderError as exc:
            connection.rollback()
            failure = exc.kind
            _record_failure(result, exc.kind)
            if logger:
                logger.warning(
                    "gecko_shadow_fetch_failed chain=%s view=%s kind=%s",
                    chain,
                    view,
                    exc.kind,
                )
        except MarketProviderInvalidObservationV1:
            connection.rollback()
            failure = "INVALID_OBSERVATION"
            _record_failure(result, "INVALID")
            result.invalid_observations += 1
            result.provenance_missing += 1
            if logger:
                logger.warning(
                    "gecko_shadow_invalid_observation chain=%s view=%s code=%s",
                    chain,
                    view,
                    MarketProviderWarningCodeV1.SOURCE_PROVENANCE_MISSING.value,
                )
        except Exception:
            connection.rollback()
            failure = "DISCOVERY_PERSISTENCE_ERROR"
            _check_stop(stop_file)
            _record_failure(result, "UNKNOWN")
            if logger:
                logger.exception(
                    "gecko_shadow_unexpected_failure chain=%s view=%s",
                    chain,
                    view,
                )
        finally:
            if transfer is not None:
                transfer.append(committed=failure is None, full_payload=bool(observations))
            if observations and os.getenv(REGISTER_ENV):
                def candidate_rows():
                    received = utc_now_iso()
                    return [
                        gecko_candidate(row, cycle=cycle_index, received=received, rank=rank,
                                        cap=limit_per_view, duplicate=row.observation_id in duplicate_ids, failure=failure)
                        for rank, row in enumerate(observations, 1)
                    ]

                record(candidate_rows, count=len(observations), operation="gecko_discovery")

        if index < len(combinations) - 1 and request_delay_seconds > 0:
            if stop_file is None:
                sleep(request_delay_seconds)
            elif _sleep_with_stop_check(request_delay_seconds, stop_file=stop_file, sleep=sleep):
                raise _StopRequested

    if canonical_output:
        _begin_write(connection, stop_file)
        successful_reads = len(result.by_chain_view)
        status = (
            MarketProviderStatusV1.AVAILABLE
            if result.errors == 0 and successful_reads
            else MarketProviderStatusV1.INVALID
            if result.invalid_observations and successful_reads == 0
            else MarketProviderStatusV1.DEGRADED
            if successful_reads
            else MarketProviderStatusV1.UNAVAILABLE
        )
        recorded_at = utc_now_iso()
        record_market_provider_cycle_v1(
            connection,
            provider_name="gecko_dex",
            provider_version=GECKO_PROVIDER_VERSION,
            status=status.value,
            attempts=len(combinations),
            successes=successful_reads,
            failures=result.errors,
            auth_failures=0,
            rate_limits=result.rate_limited,
            observations=result.canonical_persisted,
            recorded_at_utc=recorded_at,
        )
        if result.errors:
            emit_market_provider_warning_v1(
                connection,
                provider_name="gecko_dex",
                code=MarketProviderWarningCodeV1.NATIVE_DISCOVERY_FAILED.value,
                cycle=cycle_index,
                recorded_at_utc=recorded_at,
                context={"failure_kinds": dict(sorted(result.failure_kinds.items()))},
            )
        if result.provenance_missing:
            emit_market_provider_warning_v1(
                connection,
                provider_name="gecko_dex",
                code=MarketProviderWarningCodeV1.SOURCE_PROVENANCE_MISSING.value,
                cycle=cycle_index,
                recorded_at_utc=recorded_at,
                context={"invalid_observations": result.invalid_observations},
            )
        emit_all_discovery_providers_unavailable_v1(
            connection, cycle=cycle_index, recorded_at_utc=recorded_at,
        )
        connection.commit()

    return result


def configure_logger(path: Path) -> logging.Logger:
    path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(f"m3m3.gecko_shadow.{path}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        handler = logging.FileHandler(path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
    return logger


def _log_cycle(logger: logging.Logger, result: GeckoCycleResult, summary: dict) -> None:
    logger.info(
        json.dumps(
            {
                "timestamp": utc_now_iso(),
                "event_type": "GECKO_SHADOW_CYCLE",
                "cycle": {
                    "fetches": result.fetches,
                    "persisted": result.persisted,
                    "canonical_persisted": result.canonical_persisted,
                    "duplicates": result.duplicates,
                    "skipped_resources": result.skipped_resources,
                    "errors": result.errors,
                    "rate_limited": result.rate_limited,
                    "invalid_observations": result.invalid_observations,
                    "provenance_missing": result.provenance_missing,
                    "failure_kinds": result.failure_kinds,
                    "by_chain_view": result.by_chain_view,
                },
                "summary": summary,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
    )


def run_forever(
    *,
    db_path: Path = DEFAULT_DB,
    log_path: Path = DEFAULT_LOG,
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
    request_delay_seconds: float = DEFAULT_REQUEST_DELAY_SECONDS,
    limit_per_view: int = DEFAULT_LIMIT_PER_VIEW,
    once: bool = False,
    chains: tuple[str, ...] = DEFAULT_CHAINS,
    client: GeckoClient | None = None,
    sleep: Callable[[float], None] = time.sleep,
    stop_file: Path | None = None,
    canonical_output: bool = False,
) -> int:
    if interval_seconds < MIN_CONTINUOUS_INTERVAL_SECONDS:
        raise ValueError(
            f"interval_seconds must be >= {MIN_CONTINUOUS_INTERVAL_SECONDS}"
        )
    if not chains or set(chains) - set(DEFAULT_CHAINS):
        raise ValueError("chains must be a non-empty subset of Gecko shadow chains")
    # Keep Solana's discovery cadence and leave the omitted request slots
    # available to other users of the shared GeckoTerminal budget.
    omitted_delay = request_delay_seconds if not once and chains == ("sol",) else 0
    logger = configure_logger(log_path)
    connection = open_gecko_shadow_v1(db_path)
    cycle_index = 0
    try:
        if stop_file is not None:
            # Full-history summary queries can outlive the shutdown deadline.
            connection.set_progress_handler(lambda: _stop_requested(stop_file), 50_000)
        while True:
            if _stop_requested(stop_file):
                return 0
            result = run_cycle(
                connection,
                client=client,
                chains=chains,
                pairs=None if once else continuous_pairs(cycle_index, chains),
                limit_per_view=limit_per_view,
                request_delay_seconds=request_delay_seconds + omitted_delay,
                sleep=sleep,
                logger=logger,
                canonical_output=canonical_output,
                cycle_index=cycle_index,
                stop_file=stop_file,
            )
            _check_stop(stop_file)
            _log_cycle(logger, result, summarize_gecko_shadow_v1(connection))
            if once:
                return 0 if result.errors == 0 else 2
            cycle_index += 1
            if _sleep_with_stop_check(
                interval_seconds + omitted_delay,
                stop_file=stop_file,
                sleep=sleep,
            ):
                return 0
    except sqlite3.OperationalError as error:
        if error.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT and _stop_requested(stop_file):
            return 0
        raise
    except (_StopRequested, KeyboardInterrupt):
        return 0
    finally:
        connection.close()


def status(db_path: Path) -> dict:
    connection = open_gecko_shadow_v1(db_path)
    try:
        return summarize_gecko_shadow_v1(connection)
    finally:
        connection.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    for name in ("once", "run"):
        command = sub.add_parser(name)
        command.add_argument("--db", type=Path, default=DEFAULT_DB)
        command.add_argument("--log", type=Path, default=DEFAULT_LOG)
        command.add_argument("--interval", type=int, default=DEFAULT_INTERVAL_SECONDS)
        command.add_argument(
            "--request-delay",
            type=float,
            default=DEFAULT_REQUEST_DELAY_SECONDS,
        )
        command.add_argument(
            "--limit-per-view",
            type=int,
            default=DEFAULT_LIMIT_PER_VIEW,
        )
        command.add_argument("--stop-file", type=Path)
        command.add_argument("--chains", nargs="+", choices=DEFAULT_CHAINS, default=DEFAULT_CHAINS)
        command.add_argument(
            "--canonical-output", action="store_true",
            help="Also append provider-neutral shadow_v1 observations for fusion",
        )

    status_parser = sub.add_parser("status")
    status_parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "status":
        print(json.dumps(status(args.db), indent=2, sort_keys=True))
        return 0
    try:
        return run_forever(
            db_path=args.db,
            log_path=args.log,
            interval_seconds=args.interval,
            request_delay_seconds=args.request_delay,
            limit_per_view=args.limit_per_view,
            once=args.command == "once",
            chains=tuple(args.chains),
            stop_file=args.stop_file,
            canonical_output=args.canonical_output,
        )
    except ValueError as exc:
        parser.error(str(exc))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
