"""Bounded manager-thread acquisition from the durable admitted capture queue."""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import Callable

from m3m3.decision.signal_contract_v1 import parse_utc
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.market_watch.admitted_v1 import (
    AdmittedTokenWatchPolicyV1, AdmittedWatchProviderV1, AdmittedWatchRateLimitedV1,
    COINGECKO_DEMO_PROVIDER, FIXTURE_PROVIDER, WatchedPriceV1, WatchedTokenV1,
)
from m3m3.market_watch.targeted_v1 import next_scheduled_due


_PENDING_STATES = ("DISCOVERED", "WAITING_REFERENCE", "WAITING_HORIZON", "OBSERVABLE")


def shifted(when: str, seconds: int) -> str:
    return utc_timestamp((parse_utc(when) + timedelta(seconds=seconds)).isoformat())


@dataclass(frozen=True)
class _Horizon:
    task_id: str
    target_at: str


class AdmittedTokenWatchV1:
    """A single pacing owner across chains using the manager's existing SQLite writer."""

    def __init__(
        self, connection: sqlite3.Connection, queues: dict[str, Path], *,
        policy: AdmittedTokenWatchPolicyV1, provider: AdmittedWatchProviderV1 | None,
        queue_limit: int, clock: Callable[[], str], acquisition_open: Callable[[], bool],
        frozen: bool = False,
    ):
        if not frozen and (provider is None or provider.provider_id != policy.provider):
            raise ValueError("admitted token watch provider mismatch")
        self.db = connection
        self.queues = queues
        self.policy = policy
        self.provider = provider
        self.queue_limit = queue_limit
        self.clock = clock
        self._acquisition_open = acquisition_open
        self._frozen = frozen
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS admitted_watch_request_v1 (
                request_id INTEGER PRIMARY KEY,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                tokens_json TEXT NOT NULL,
                status TEXT NOT NULL,
                retry_at TEXT,
                details_json TEXT
            );
            CREATE INDEX IF NOT EXISTS admitted_watch_request_status_v1
                ON admitted_watch_request_v1(status,request_id);
            CREATE TABLE IF NOT EXISTS admitted_watch_schedule_v1 (
                chain TEXT, network TEXT, address TEXT, next_due TEXT NOT NULL,
                PRIMARY KEY(chain,network,address)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS admitted_watch_price_v1 (
                chain TEXT NOT NULL, network TEXT NOT NULL, address TEXT NOT NULL,
                observed_at TEXT NOT NULL, available_at TEXT NOT NULL,
                price_usd TEXT NOT NULL, source_digest TEXT NOT NULL,
                request_id INTEGER NOT NULL,
                UNIQUE(chain,network,address,observed_at)
            );
            CREATE TABLE IF NOT EXISTS admitted_watch_coverage_v1 (
                task_id TEXT PRIMARY KEY, within_primary INTEGER NOT NULL,
                target_at TEXT NOT NULL, observed_at TEXT NOT NULL, available_at TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS admitted_watch_coverage_totals_v1 (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                within_primary INTEGER NOT NULL, within_diagnostic INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO admitted_watch_coverage_totals_v1 VALUES(1,0,0);
            CREATE TABLE IF NOT EXISTS admitted_watch_provider_v1 (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), provider TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS admitted_watch_chain_pacing_v1 (
                chain TEXT PRIMARY KEY, started_at TEXT NOT NULL
            ) WITHOUT ROWID;
        """)
        # The reserved request consumed budget before the crash. Its outcome is
        # unknown, so retain the reservation, per-token cadence and cooldown.
        with self.db:
            prior = self.db.execute("SELECT provider FROM admitted_watch_provider_v1 WHERE singleton=1").fetchone()
            if prior is None:
                legacy = self.db.execute("SELECT 1 FROM admitted_watch_request_v1 LIMIT 1").fetchone()
                if legacy and policy.provider != FIXTURE_PROVIDER:
                    raise ValueError("ADMITTED_WATCH_PROVIDER_IDENTITY_MISMATCH")
                self.db.execute("INSERT INTO admitted_watch_provider_v1 VALUES(1,?)", (policy.provider,))
            elif prior[0] != policy.provider:
                raise ValueError("ADMITTED_WATCH_PROVIDER_IDENTITY_MISMATCH")
            self.db.execute("""UPDATE admitted_watch_request_v1 SET status='INTERRUPTED'
                                WHERE status='RESERVED'""")

    def acquisition_open(self) -> bool:
        return not self._frozen and self._acquisition_open()

    def freeze(self) -> dict:
        self._frozen = True
        return self.cycle()

    def _due_work(self, now: str):
        lower = shifted(now, -self.policy.diagnostic_window_seconds)
        groups = defaultdict(list)
        invalid = 0
        limited_chains = []
        for chain, path in self.queues.items():
            if not path.is_file():
                continue
            with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=1)) as queue:
                # A single read snapshot keeps a concurrent state transition
                # from appearing twice or falling between the indexed ranges.
                queue.execute("BEGIN")
                rows = []
                for state in (*_PENDING_STATES, "MISSING_INPUT"):
                    rows.extend(queue.execute("""
                        SELECT task_id,chain,network,token_address,target_at_utc
                        FROM prospective_capture_task_v1 INDEXED BY pce_task_ready
                        WHERE state=? AND target_at_utc BETWEEN ? AND ?
                        ORDER BY target_at_utc,token_address,task_id LIMIT ?
                    """, (state, lower, lower if state == "MISSING_INPUT" else now, self.queue_limit + 1)))
            if len(rows) > self.queue_limit:
                limited_chains.append(chain)
            rows.sort(key=lambda row: (row[4], row[3], row[0]))
            for task_id, task_chain, network, address, target_at in rows[:self.queue_limit]:
                try:
                    token = WatchedTokenV1(task_chain, network, address)
                    if token.chain != chain:
                        raise ValueError("capture chain mismatch")
                except ValueError:
                    invalid += 1
                    continue
                groups[token].append(_Horizon(task_id, target_at))
        return groups, invalid, limited_chains

    def _reserve(self, when: str, tokens: tuple[WatchedTokenV1, ...], due: dict) -> int:
        keys = [(token.chain, token.network, token.address) for token in tokens]
        with self.db:
            cursor = self.db.execute("""
                INSERT INTO admitted_watch_request_v1(started_at,tokens_json,status,retry_at)
                VALUES(?,?,'RESERVED',?)
            """, (when, json.dumps(keys), shifted(when, self.policy.cooldown_seconds)))
            self.db.executemany("""
                INSERT INTO admitted_watch_schedule_v1 VALUES(?,?,?,?)
                ON CONFLICT(chain,network,address) DO UPDATE SET next_due=excluded.next_due
            """, ((*key, next_scheduled_due(due[token], when, self.policy.cadence_seconds))
                  for token, key in zip(tokens, keys)))
            if self.policy.provider == COINGECKO_DEMO_PROVIDER:
                self.db.execute("""INSERT INTO admitted_watch_chain_pacing_v1 VALUES(?,?)
                    ON CONFLICT(chain) DO UPDATE SET started_at=excluded.started_at""",
                    (tokens[0].chain, when),
                )
        return cursor.lastrowid

    def _outstanding(self, groups: dict) -> tuple[dict, int]:
        task_ids = [horizon.task_id for horizons in groups.values() for horizon in horizons]
        covered = set()
        for start in range(0, len(task_ids), 500):
            page = task_ids[start:start + 500]
            placeholders = ",".join("?" for _ in page)
            covered.update(row[0] for row in self.db.execute(
                f"SELECT task_id FROM admitted_watch_coverage_v1 WHERE task_id IN ({placeholders})", page,
            ))
        outstanding = {
            token: [horizon for horizon in horizons if horizon.task_id not in covered]
            for token, horizons in groups.items()
        }
        return {token: horizons for token, horizons in outstanding.items() if horizons}, len(covered)

    def _eligible_horizons(self, horizons: list[_Horizon], price: WatchedPriceV1, when: str):
        earliest = shifted(when, -self.policy.diagnostic_window_seconds)
        return tuple(horizon for horizon in horizons
                     if earliest <= horizon.target_at <= price.source_observed_at_utc <= when)

    def _record_coverage(self, horizons: tuple[_Horizon, ...], observed: str, available: str) -> None:
        primary_floor = shifted(available, -self.policy.primary_window_seconds)
        for horizon in horizons:
            primary = int(horizon.target_at >= primary_floor)
            inserted = self.db.execute(
                "INSERT OR IGNORE INTO admitted_watch_coverage_v1 VALUES(?,?,?,?,?)",
                (horizon.task_id, primary, horizon.target_at, observed, available),
            ).rowcount
            if inserted:
                self.db.execute("""UPDATE admitted_watch_coverage_totals_v1 SET
                    within_primary=within_primary+?, within_diagnostic=within_diagnostic+1
                    WHERE singleton=1""", (primary,))

    def _finish(self, request_id: int, now: str, status: str, *, retry_at=None, details=None) -> None:
        self.db.execute("""UPDATE admitted_watch_request_v1
            SET finished_at=?,status=?,retry_at=?,details_json=? WHERE request_id=?""",
            (now, status, retry_at, None if details is None else json.dumps(details), request_id))

    def _fetch(self, tokens: tuple[WatchedTokenV1, ...], due: dict, groups: dict, *, started: str) -> int:
        request_id = self._reserve(started, tokens, due)
        if not self.acquisition_open():
            with self.db:
                self._finish(request_id, utc_timestamp(self.clock()), "STOPPED_BEFORE_DISPATCH")
            return request_id
        try:
            result = self.provider.fetch_prices(tokens=tokens)
        except AdmittedWatchRateLimitedV1 as exc:
            finished = utc_timestamp(self.clock())
            with self.db:
                self._finish(request_id, finished, "RATE_LIMITED", retry_at=shifted(
                    max(started, finished), max(self.policy.cooldown_seconds, exc.retry_after_seconds or 0),
                ))
            return request_id
        except OSError:
            finished = utc_timestamp(self.clock())
            with self.db:
                self._finish(request_id, finished, "FAILED")
            return request_id
        finished = utc_timestamp(self.clock())
        if not self.acquisition_open() or finished < started:
            with self.db:
                self._finish(request_id, finished, "DISCARDED")
            return request_id
        by_token = defaultdict(list)
        bad_rows = 0
        if not isinstance(result, tuple) or len(result) > len(tokens):
            result = ()
            bad_rows += 1
        for price in result:
            if isinstance(price, WatchedPriceV1) and price.token in tokens:
                by_token[price.token].append(price)
            else:
                bad_rows += 1
        details = {"invalid_rows": bad_rows, "tokens": []}
        with self.db:
            for token in tokens:
                prices = by_token[token]
                receipt = {"chain": token.chain, "network": token.network, "address": token.address}
                details["tokens"].append(receipt)
                if len(prices) != 1:
                    receipt["status"] = "MISSING" if not prices else "AMBIGUOUS"
                    continue
                price = prices[0]
                receipt["observed_at_utc"] = price.source_observed_at_utc
                if price.source_observed_at_utc > finished:
                    receipt["status"] = "FUTURE_SOURCE_TIME"
                    continue
                receipt["provider_delay_seconds"] = (parse_utc(finished) - parse_utc(
                    price.source_observed_at_utc)).total_seconds()
                prior = self.db.execute("""SELECT available_at,price_usd,source_digest
                    FROM admitted_watch_price_v1 WHERE chain=? AND network=? AND address=? AND observed_at=?""",
                    (token.chain, token.network, token.address, price.source_observed_at_utc)).fetchone()
                if prior is not None and (Decimal(prior[1]) != price.price_usd or prior[2] != price.source_digest):
                    receipt["status"] = "CONFLICTING_SOURCE_TIME"
                    continue
                available = finished if prior is None else prior[0]
                eligible = self._eligible_horizons(groups[token], price, available)
                if not eligible:
                    receipt["status"] = (
                        "STALE" if price.source_observed_at_utc < groups[token][0].target_at else "WINDOW_ELAPSED"
                    )
                    continue
                if prior is None:
                    self.db.execute("INSERT INTO admitted_watch_price_v1 VALUES(?,?,?,?,?,?,?,?)", (
                        token.chain, token.network, token.address, price.source_observed_at_utc,
                        available, str(price.price_usd), price.source_digest, request_id,
                    ))
                self._record_coverage(eligible, price.source_observed_at_utc, available)
                oldest_target = eligible[0].target_at
                receipt.update(
                    status="STORED" if prior is None else "ALREADY_STORED", horizons_covered=len(eligible),
                    oldest_target_at_utc=oldest_target, available_at_utc=available,
                    source_horizon_delay_seconds=(parse_utc(price.source_observed_at_utc) - parse_utc(
                        oldest_target)).total_seconds(),
                    available_horizon_delay_seconds=(parse_utc(available) - parse_utc(oldest_target)).total_seconds(),
                )
            self._finish(request_id, finished, "RECEIVED", details=details)
        return request_id

    def _retry_deadline(self) -> str | None:
        return self.db.execute("""SELECT MAX(retry_at) FROM (
            SELECT retry_at FROM (SELECT retry_at FROM admitted_watch_request_v1
                WHERE status='RATE_LIMITED' ORDER BY request_id DESC LIMIT 1)
            UNION ALL SELECT retry_at FROM (SELECT retry_at FROM admitted_watch_request_v1
                WHERE status='INTERRUPTED' ORDER BY request_id DESC LIMIT 1))
            """).fetchone()[0]

    def _demo_batches(self, ready, due, groups, now, spent):
        # A durable slot per chain keeps one chain's backlog from consuming the
        # other's budget. Dispatch stays serial on the manager's SQLite writer.
        last_starts = dict(self.db.execute("SELECT chain,started_at FROM admitted_watch_chain_pacing_v1"))
        requested = []
        blocked_by = None
        previous_finish = now
        for chain in dict.fromkeys(token.chain for token in ready):
            started = utc_timestamp(self.clock())
            if not self.acquisition_open():
                blocked_by = "FROZEN"
                break
            if started < previous_finish:
                blocked_by = "CLOCK_BEHIND"
                break
            if spent >= self.policy.max_requests_total:
                blocked_by = "TOTAL_REQUEST_LIMIT"
                break
            retry_at = self._retry_deadline()
            if retry_at is not None and started < retry_at:
                blocked_by = "COOLDOWN"
                break
            if chain in last_starts and started < shifted(last_starts[chain], 60):
                blocked_by = "PACING"
                continue
            earliest = shifted(started, -self.policy.diagnostic_window_seconds)
            batch = tuple(token for token in ready if token.chain == chain
                          and groups[token][-1].target_at >= earliest)[:self.policy.batch_size]
            if not batch:
                blocked_by = "WINDOW_ELAPSED"
                continue
            spent = self._fetch(batch, due, groups, started=started)
            requested.extend(batch)
            finished = self.db.execute(
                "SELECT finished_at FROM admitted_watch_request_v1 WHERE request_id=?", (spent,),
            ).fetchone()[0]
            previous_finish = max(started, finished)
        return tuple(requested), spent, blocked_by

    def cycle(self) -> dict:
        now = utc_timestamp(self.clock())
        groups, invalid, limited = self._due_work(now)
        groups, awaiting_capture = self._outstanding(groups)
        due = {}
        for token, horizons in groups.items():
            row = self.db.execute("""
                SELECT next_due FROM admitted_watch_schedule_v1 WHERE chain=? AND network=? AND address=?
            """, (token.chain, token.network, token.address)).fetchone()
            first_target = horizons[0].target_at
            due[token] = first_target if row is None else max(first_target, row[0])
        ready = sorted((token for token in groups if due[token] <= now), key=lambda token: (due[token], token))
        rate = self.policy.watcher_requests_per_minute
        recent = self.db.execute("""SELECT request_id,started_at,finished_at FROM admitted_watch_request_v1
                                    ORDER BY request_id DESC LIMIT 1""").fetchone()
        spent, last_request_at, last_finish_at = (0, None, None) if recent is None else recent
        retry_at = self._retry_deadline()
        demo = self.policy.provider == COINGECKO_DEMO_PROVIDER
        pacing_at = None if demo or rate == 0 or last_request_at is None else shifted(
            last_request_at, (60 + rate - 1) // rate)
        reason = None
        if not self.acquisition_open():
            reason = "FROZEN"
        elif last_finish_at is not None and now < last_finish_at:
            reason = "CLOCK_BEHIND"
        elif spent >= self.policy.max_requests_total:
            reason = "TOTAL_REQUEST_LIMIT"
        elif not rate:
            reason = "DISCOVERY_RESERVATION"
        elif retry_at is not None and now < retry_at:
            reason = "COOLDOWN"
        elif pacing_at is not None and now < pacing_at:
            reason = "PACING"
        tokens = ()
        if demo and ready and reason is None:
            tokens, spent, reason = self._demo_batches(ready, due, groups, now, spent)
            retry_at = self._retry_deadline()
        elif ready and reason is None:
            started = utc_timestamp(self.clock())
            if not self.acquisition_open():
                reason = "FROZEN"
            elif started < now:
                reason = "CLOCK_BEHIND"
            else:
                earliest = shifted(started, -self.policy.diagnostic_window_seconds)
                active = [token for token in ready if groups[token][-1].target_at >= earliest]
                if active:
                    tokens = tuple(token for token in active if token.chain == active[0].chain)[:self.policy.batch_size]
                    spent = self._fetch(tokens, due, groups, started=started)
                    pacing_at = shifted(started, (60 + rate - 1) // rate)
                else:
                    reason = "WINDOW_ELAPSED"
        unserved = set(ready).difference(tokens)
        still_pending, newly_covered = self._outstanding({token: groups[token] for token in tokens})
        return {
            **self._provider_health(now, requested=bool(tokens), retry_at=retry_at, pacing_at=pacing_at),
            "selection_as_of_utc": now,
            "provider": self.policy.provider,
            "capacity_verified": False,
            "watcher_requests_per_minute": rate,
            "discovery_reserved_per_minute": self.policy.discovery_reserved_per_minute,
            "requests_reserved_total": spent,
            "selection_blocked_by": reason,
            "due_tokens": len(ready),
            "due_horizons": sum(len(groups[token]) for token in ready),
            "outstanding_tokens": len(groups) - len(tokens) + len(still_pending),
            "outstanding_horizons": sum(map(len, groups.values())) - newly_covered,
            "horizons_covered_awaiting_capture": awaiting_capture + newly_covered,
            "invalid_identity_horizons": invalid,
            "selection_truncated_chains": limited,
            "budget_unserved_tokens": len(unserved),
            "budget_unserved_horizons": sum(len(groups[token]) for token in unserved),
            "oldest_unserved_due_at_utc": min((due[token] for token in unserved), default=None),
            "requested_tokens": len(tokens),
        }

    def _provider_health(self, now: str, *, requested: bool, retry_at: str | None, pacing_at: str | None) -> dict:
        last_request = self.db.execute("""SELECT started_at,finished_at,status,retry_at,details_json
            FROM admitted_watch_request_v1 ORDER BY request_id DESC LIMIT 1""").fetchone()
        last_limit = self.db.execute("""SELECT finished_at,retry_at FROM admitted_watch_request_v1
            WHERE status='RATE_LIMITED' ORDER BY request_id DESC LIMIT 1""").fetchone()
        latest = self.db.execute("""SELECT observed_at,available_at FROM admitted_watch_price_v1
            ORDER BY rowid DESC LIMIT 1""").fetchone()
        primary, diagnostic = self.db.execute(
            "SELECT within_primary,within_diagnostic FROM admitted_watch_coverage_totals_v1",
        ).fetchone()
        return {
            "as_of_utc": max(now, last_request[1]) if requested and last_request[1] else now,
            "covered_horizons_60s": primary,
            "covered_horizons_120s": diagnostic,
            "retry_not_before_utc": max(filter(None, (retry_at, pacing_at, last_request[3] if last_request else None)),
                                        default=None),
            "last_request": None if last_request is None else {
                "started_at_utc": last_request[0], "finished_at_utc": last_request[1],
                "status": last_request[2], "retry_at_utc": last_request[3],
                "details": json.loads(last_request[4]) if last_request[4] is not None else None,
            },
            "last_429_at_utc": None if last_limit is None else last_limit[0],
            "last_429_retry_at_utc": None if last_limit is None else last_limit[1],
            "last_observation": None if latest is None else {
                "source_observed_at_utc": latest[0], "available_at_utc": latest[1],
                "provider_delay_seconds": (parse_utc(latest[1]) - parse_utc(latest[0])).total_seconds(),
            },
        }
