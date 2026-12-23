"""Opt-in fixed-horizon scheduling and replay for Solana shadow reference prices."""
from __future__ import annotations

from collections import Counter, defaultdict, deque
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
import json
import logging
from math import ceil
import sqlite3

from m3m3.campaign import channel_bytes_v1 as counters
from m3m3.campaign import discard_sample_v1 as sample
from m3m3.campaign import liquidity_loss_v1 as liquidity
from m3m3.campaign import market_originals_v1 as originals
from m3m3.campaign.campaign_heartbeat_v1 import ORIGINALS_REJECTED, ORIGINALS_REJECTION_MARKER
from m3m3.campaign.outcome_reference_v1 import (
    MAX_POOLS, POINTS, SOURCE, OutcomeReferenceV1, _finite, _offset, _price_mark, boolean_marks, readonly,
)
from m3m3.decision.signal_contract_v1 import canonical_json, parse_utc
from m3m3.ingestion.gecko.shared_budget_v1 import PUBLIC_REQUESTS_PER_MINUTE


DEFAULT_REQUESTS_PER_HOUR = 60
# The shared campaign limit is 5/min, below GeckoTerminal's documented
# approximate public limit of 10/min (https://api.geckoterminal.com/docs/index.html).
MAX_REQUESTS_PER_HOUR = PUBLIC_REQUESTS_PER_MINUTE * 60
SAMPLE_POOL_SLOTS = 3
WATCH_CADENCE_SECONDS = 300
POLL_SECONDS = 2
REJECTION_STREAK = 5
REJECTION_WINDOW = 20
REJECTION_THRESHOLD = 12  # 60% of a full window of nonempty 2xx price entities.
# Allow for the provider's 8-second timeout and one worker poll when waiting.
BATCH_WAIT_MARGIN_SECONDS = 8 + POLL_SECONDS
WINDOWS = {point: window for point, window in POINTS.items()
           if not point.startswith("watch_") or window[0] % WATCH_CADENCE_SECONDS == 0}

SCHEMA_V2 = """
CREATE INDEX IF NOT EXISTS reference_expiry_v2 ON points(expires,due);
CREATE INDEX IF NOT EXISTS reference_starts_v2 ON requests(started_at);
CREATE INDEX IF NOT EXISTS reference_identity_v2 ON cohorts(token,kind);
CREATE TABLE IF NOT EXISTS reference_cancellations_v2 (token TEXT UNIQUE NOT NULL, registered_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS reference_slots_v2 (
    id INTEGER PRIMARY KEY, selected_at TEXT NOT NULL, cohort_frontier INTEGER NOT NULL,
    cancellation_frontier INTEGER NOT NULL, known_close_cutoff TEXT, decision TEXT NOT NULL, request_id INTEGER UNIQUE
);
CREATE TABLE IF NOT EXISTS reference_response_inputs_v2 (
    request_id INTEGER PRIMARY KEY, cancellation_frontier INTEGER NOT NULL, known_close_cutoff TEXT
);
"""


def point_valid(due, expires, observed, available, *, cancelled_at=None, cutoff=None):
    """Availability must precede every applicable terminal boundary."""
    return (due < observed <= available < expires
            and (cancelled_at is None or available < cancelled_at)
            and (cutoff is None or available < cutoff))


def price_mark_v2(data, pool, side, token, error, *, reject_bool=False):
    price, reason = _price_mark(data, pool, side, token, error, reject_bool=reject_bool)
    if reason == "AVAILABLE":
        reserve = _finite(data[pool].get("reserve_in_usd"), reject_bool=reject_bool)
        if reserve is None or reserve < 0:
            return None, "INVALID_LIQUIDITY"
    return price, reason


def slot_seconds(requests_per_hour):
    # Round up to SQLite's timestamp precision so spacing also enforces the
    # half-open rolling hour at rates that do not divide 3600 evenly.
    return ceil(3_600_000_000 / requests_per_hour) / 1_000_000


@dataclass(frozen=True)
class Batch:
    pools: tuple[str, ...]
    sample_only: bool


def plan_batch(rows, now, interval, *, sample_only_allowed, cutoff=None, strict_sample_priority=False,
               primary_imminent=False, prioritize_reference_liquidity=False):
    """Plan one deterministic pool batch from registered, due, unmarked points."""
    if primary_imminent:
        rows = [row for row in rows if row[0] != sample.PROVISIONAL]
    ranked = [[], [], [], []]
    for kind, _, point, _, _, pool, *_ in rows:
        priority = (2 if kind == sample.PROVISIONAL else 0 if point == "entry"
                    else 3 if point.startswith("watch_") else 1)
        ranked[priority].append(pool)
    entries, exits, draws, watches = (tuple(dict.fromkeys(group)) for group in ranked)
    primary = tuple(dict.fromkeys(entries + exits))
    primary_pools = set(primary + watches)
    if not sample_only_allowed and not primary_pools:
        return None
    if strict_sample_priority:
        pools = tuple(dict.fromkeys(primary + draws + watches))[:MAX_POOLS]
    else:
        head_pools = set(primary[:MAX_POOLS - SAMPLE_POOL_SLOTS])
        reserve = tuple(pool for pool in draws if pool not in head_pools)[:SAMPLE_POOL_SLOTS]
        reserved = set(reserve)
        fixed = tuple(pool for pool in primary if pool not in reserved)[:MAX_POOLS - len(reserve)]
        picked = set(fixed + reserve)
        ordered = tuple(pool for pool in primary if pool in picked)
        pools = tuple(dict.fromkeys(ordered + reserve + draws + watches))[:MAX_POOLS]
    if not sample_only_allowed and pools and not primary_pools.intersection(pools):
        # A capped sample-only request can still piggyback on a due watch.
        pools = pools[:MAX_POOLS - 1] + watches[:1]
    if not pools:
        return None
    fixed_rows = [row for row in rows if not row[2].startswith("watch_")] if prioritize_reference_liquidity else []
    first_expiry = min(row[4] for row in fixed_rows or rows)
    if cutoff is not None:
        first_expiry = min(first_expiry, cutoff)
    ready_pool_count = len({row[5] for row in fixed_rows}.intersection(pools)) if fixed_rows else len(pools)
    if ready_pool_count < MAX_POOLS and first_expiry > _offset(now, interval + BATCH_WAIT_MARGIN_SECONDS):
        return None
    return Batch(pools, not primary_pools.intersection(pools))


def _wait_reason(rows, sample_only_allowed, primary_imminent=False):
    if primary_imminent and any(row[0] == sample.PROVISIONAL for row in rows):
        return "PRIMARY_POINT_IMMINENT"
    if not sample_only_allowed and all(row[0] == sample.PROVISIONAL for row in rows):
        return "SAMPLE_ONLY_BUDGET"
    return "WAIT_FOR_BATCH"


def _frontier(db, table):
    return db.execute(f"SELECT COALESCE(MAX(rowid),0) FROM {table}").fetchone()[0]


def _live(db, at, cohort_frontier, cancellation_frontier, *, replay=False):
    credit_filter = "" if replay else """AND NOT EXISTS (
        SELECT 1 FROM marks m WHERE (m.kind,m.token,m.point)=(p.kind,p.token,p.point)
    )"""
    return db.execute(f"""
        SELECT p.kind,p.token,p.point,p.due,p.expires,c.pool,c.side,c.registered_at
        FROM points p JOIN cohorts c USING(kind,token)
        LEFT JOIN reference_cancellations_v2 x ON p.kind=? AND x.token=p.token AND x.rowid<=?
        WHERE p.expires>? AND p.due<=? AND c.pool IS NOT NULL AND c.rowid<=? AND c.registered_at<=?
          AND x.token IS NULL {credit_filter}
        ORDER BY p.expires,p.due,p.kind,p.token,p.point
        """, (sample.PROVISIONAL, cancellation_frontier, at, at, cohort_frontier, at))


def _cancellations(db, frontier):
    return dict(db.execute("SELECT token,registered_at FROM reference_cancellations_v2 WHERE rowid<=?", (frontier,)))


def _primary_imminent(db, rows, at, next_slot, frontier):
    if (not any(row[0] == sample.PROVISIONAL for row in rows)
            or any(row[0] != sample.PROVISIONAL and not row[2].startswith("watch_") for row in rows)):
        return False
    return db.execute("""
        SELECT 1 FROM points p JOIN cohorts c USING(kind,token)
        WHERE p.kind IN ('admitted','decided') AND p.point NOT LIKE 'watch_%' AND c.pool IS NOT NULL
          AND c.rowid<=? AND c.registered_at<=? AND p.due>? AND p.due<? LIMIT 1
        """, (frontier, at, at, next_slot)).fetchone() is not None


def lookup_hourly_cap(prioritized):
    return liquidity.PRIORITIZED_LOOKUPS_PER_HOUR if prioritized else liquidity.MAX_LOOKUPS_PER_HOUR


def combined_slot_seconds(price_interval, prioritized):
    # Keep price pacing intact. Lookups can use idle time between price
    # starts, within the same rolling hourly budget and shared permit gate.
    return min(price_interval, 60 / PUBLIC_REQUESTS_PER_MINUTE) if prioritized else price_interval


def _lookup_plan(db, rows, at, interval, frontier, cutoff, *, sample_slot, prioritized=False):
    target = liquidity.lookup_target(
        db, rows, at, sample.PROVISIONAL, sample_allowed=sample_slot and not prioritized, cutoff=cutoff,
        finish_before=_offset(at, BATCH_WAIT_MARGIN_SECONDS) if prioritized else None,
    )
    if target is None:
        return None
    next_slot = _offset(at, interval + BATCH_WAIT_MARGIN_SECONDS)
    last_price_slot = cutoff is not None and cutoff <= next_slot
    if any(row[0] in ("admitted", "decided") and not row[2].startswith("watch_")
           and (last_price_slot or row[4] <= next_slot)
           and (row[1], row[2], row[5]) != (target[1], target[2], target[4])
           and (not prioritized or not liquidity.latest_attempt_is_anchored_zero(db, row, at)) for row in rows):
        return None
    if cutoff is not None:
        next_slot = min(next_slot, cutoff)
    if prioritized:
        # A fixed point that opens before the next price slot can still use
        # that slot if its response window remains open.
        return None if db.execute("""
            SELECT 1 FROM points p JOIN cohorts c USING(kind,token)
            WHERE p.kind IN ('admitted','decided') AND p.point NOT LIKE 'watch_%' AND c.pool IS NOT NULL
              AND c.rowid<=? AND c.registered_at<=? AND p.due>? AND p.due<=? AND p.expires<=? LIMIT 1
            """, (frontier, at, at, next_slot, next_slot)).fetchone() else target
    if db.execute("""
        SELECT 1 FROM points p JOIN cohorts c USING(kind,token)
        WHERE p.kind IN ('admitted','decided') AND p.point NOT LIKE 'watch_%' AND c.pool IS NOT NULL
          AND c.rowid<=? AND c.registered_at<=? AND p.due>? AND p.due<=? LIMIT 1
        """, (frontier, at, at, next_slot)).fetchone():
        return None
    return target


def _adjudicate(rows, pools, data, error, observed, available, cancellations, cutoff, *, reject_bool=False):
    pools = set(pools)
    for row in rows:
        kind, token, point, due, expires, pool, side, _ = row
        if pool not in pools:
            continue
        price, reason = price_mark_v2(data, pool, side, token, error, reject_bool=reject_bool)
        if reason == "AVAILABLE" and not point_valid(
            due, expires, observed, available,
            cancelled_at=cancellations.get(token) if kind == sample.PROVISIONAL else None, cutoff=cutoff,
        ):
            reason = "RESPONSE_OUTSIDE_WINDOW"
        yield row, reason, price


class OutcomeReferenceV2(OutcomeReferenceV1):
    windows = WINDOWS

    def __init__(self, path, market, bridge, ledger, requests_per_hour=DEFAULT_REQUESTS_PER_HOUR, *,
                 campaign_start=None, strict_sample_priority=False, capture_market_originals=False,
                 originals_version=originals.VERSION,
                 liquidity_loss_verification=False, prioritize_reference_liquidity=False,
                 fetch_token_pools=liquidity.fetch_token_pools, **options):
        if type(requests_per_hour) is not int or not 1 <= requests_per_hour <= MAX_REQUESTS_PER_HOUR:
            raise ValueError(f"reference price request budget must be 1..{MAX_REQUESTS_PER_HOUR} per hour")
        super().__init__(path, market, bridge, ledger, requests_per_hour / 60, **options)
        self.requests_per_hour = requests_per_hour
        self.interval = slot_seconds(requests_per_hour)
        self.campaign_start = campaign_start
        self.capture_market_originals = capture_market_originals
        if originals_version not in (originals.VERSION, originals.LEGACY_VERSION):
            raise ValueError("INVALID_MARKET_ORIGINALS_VERSION")
        self.originals_version = originals_version
        self.strict_sample_priority = strict_sample_priority
        self.liquidity_loss_verification = liquidity_loss_verification
        if prioritize_reference_liquidity and not liquidity_loss_verification:
            raise ValueError("prioritized reference liquidity requires liquidity loss verification")
        self.prioritize_reference_liquidity = prioritize_reference_liquidity
        self.fetch_token_pools = fetch_token_pools
        self._shared_pause_request = None
        self._interrupted_pause = None
        self.rejected_originals = Counter()
        self._rejection_streak = 0
        self._rejection_window = deque(maxlen=REJECTION_WINDOW)
        self.originals_blocked = False

    def _observe_original(self, status, size, reason):
        # Keep all diagnostic reasons, including provider errors. Only a
        # nonempty 2xx price entity is a trial for either loss detector.
        if reason is not None:
            self.rejected_originals[reason] += 1
        if status is None or not 200 <= status < 300 or not size:
            return
        rejected = reason is not None
        self._rejection_streak = self._rejection_streak + 1 if rejected else 0
        self._rejection_window.append(rejected)
        high_loss = (len(self._rejection_window) == REJECTION_WINDOW
                     and sum(self._rejection_window) >= REJECTION_THRESHOLD)
        if self.originals_blocked or (self._rejection_streak < REJECTION_STREAK and not high_loss):
            return
        # A later good body cannot recover lost evidence. The marker gives
        # live readers an immediate signal even between manager cycles.
        self.originals_blocked = True
        marker = self.path.parent / ORIGINALS_REJECTION_MARKER
        try:
            if not marker.exists():
                marker.parent.mkdir(parents=True, exist_ok=True)
                marker.touch()
        except OSError:
            logging.getLogger(__name__).error(ORIGINALS_REJECTED)

    def _open(self):
        db = super()._open()
        try:
            db.executescript(SCHEMA_V2)
            present = sample.table_exists(db, originals.TABLE)
            if present != self.capture_market_originals and (
                present or db.execute("SELECT 1 FROM requests LIMIT 1").fetchone()
            ):
                raise ValueError("REFERENCE_V2_ORIGINALS_POLICY_MISMATCH")
            current = self.capture_market_originals and self.originals_version == originals.VERSION
            omissions = sample.table_exists(db, originals.OMISSIONS)
            if (present and omissions != current) or (omissions and not present):
                raise ValueError("REFERENCE_V2_ORIGINALS_POLICY_MISMATCH")
            if self.capture_market_originals:
                if current:
                    page_size, = db.execute("PRAGMA page_size").fetchone()
                    limit = originals.STORE_MAX_BYTES // page_size
                    if db.execute(f"PRAGMA max_page_count={limit}").fetchone() != (limit,):
                        raise ValueError("REFERENCE_STORE_CAPACITY")
                db.executescript(originals.SCHEMA)
                if current:
                    db.executescript(originals.OMISSION_SCHEMA)
                self.rejected_originals.clear()
                self._rejection_streak = 0
                self._rejection_window.clear()
                for _, status, size, reason in originals.capture_history(db, version=self.originals_version):
                    self._observe_original(status, size, reason)
            if self.liquidity_loss_verification:
                db.executescript(liquidity.SCHEMA)
            elif sample.table_exists(db, "reference_liquidity_lookups_v1"):
                raise ValueError("REFERENCE_V2_UNFROZEN_LIQUIDITY_LOOKUPS")
            return db
        except BaseException:
            db.close()
            raise

    def _record_sample_cancellations(self, db):
        now = self.clock()
        db.execute("""
            INSERT OR IGNORE INTO reference_cancellations_v2(token,registered_at)
            SELECT token,? FROM cohorts WHERE kind IN ('admitted','decided')
            UNION SELECT token,? FROM discard_sample_published
            """, (now, now))

    def tick(self, db, *, final_at=None):
        if final_at is not None:
            self._finalize(db, final_at)
            return
        now = self.clock()
        cutoff = self.close_cutoff
        if self.stop_requested.is_set() or (cutoff is not None and now >= cutoff):
            return
        if self._interrupted_pause is not None:
            request, observed = self._interrupted_pause
            if not self._pause_shared(request, observed) or now < _offset(observed, 60):
                return
            self._interrupted_pause = None
        latest_price = db.execute("""
            SELECT r.id,r.started_at,s.http_code,s.observed_at FROM requests r LEFT JOIN responses s ON s.request_id=r.id
            ORDER BY r.id DESC LIMIT 1
            """).fetchone()
        latest = latest_price
        combined_interval = combined_slot_seconds(self.interval, self.prioritize_reference_liquidity)
        lookups = 0
        hour_ago = _offset(now, -3600)
        if self.liquidity_loss_verification:
            latest_lookup = db.execute("""
                SELECT -id,started_at,http_code,observed_at FROM reference_liquidity_lookups_v1 ORDER BY id DESC LIMIT 1
                """).fetchone()
            if latest_lookup and (latest is None or latest_lookup[1] > latest[1]):
                latest = latest_lookup
            lookups = db.execute("SELECT COUNT(*) FROM reference_liquidity_lookups_v1 WHERE started_at>?",
                                 (hour_ago,)).fetchone()[0]
        if latest:
            request_id, started, code, observed = latest
            if code == 429 and not self._pause_shared(request_id, observed):
                return
            if now < _offset(started, max(combined_interval, 60) if code == 429 else combined_interval):
                return
        used = db.execute("SELECT COUNT(*) FROM requests WHERE started_at>?", (hour_ago,)).fetchone()[0]
        if used + lookups >= self.requests_per_hour:
            return
        with db:
            if self.sample_register is not None:
                self._record_sample_cancellations(db)
        cohort_frontier = _frontier(db, "cohorts")
        cancel_frontier = _frontier(db, "reference_cancellations_v2")
        rows = list(_live(db, now, cohort_frontier, cancel_frontier))
        if not rows:
            return
        sample_slot = self._sample_slot(db, now)
        imminent = self.strict_sample_priority and _primary_imminent(
            db, rows, now, _offset(now, self.interval), cohort_frontier,
        )
        batch = plan_batch(rows, now, self.interval, sample_only_allowed=sample_slot, cutoff=cutoff,
                           strict_sample_priority=self.strict_sample_priority, primary_imminent=imminent,
                           prioritize_reference_liquidity=self.prioritize_reference_liquidity)
        inputs = (now, cohort_frontier, cancel_frontier, cutoff)
        if (self.liquidity_loss_verification and lookups < lookup_hourly_cap(self.prioritize_reference_liquidity)
                and not imminent):
            target = _lookup_plan(db, rows, now, combined_interval, cohort_frontier, cutoff, sample_slot=sample_slot,
                                  prioritized=self.prioritize_reference_liquidity)
            if target is not None:
                if not self._liquidity_lookup(db, inputs, target):
                    with db:
                        self._record_slot(db, inputs, _wait_reason(rows, sample_slot, imminent) if batch is None
                                          else "SHARED_PERMIT_DEFERRED")
                return
        if (self.prioritize_reference_liquidity and latest_price
                and now < _offset(latest_price[1], self.interval)):
            return
        if batch is None:
            with db:
                self._record_slot(db, inputs, _wait_reason(rows, sample_slot, imminent))
            return
        if self.stop_requested.is_set():
            return
        if self.shared_budget is not None and not self.shared_budget.reserve():
            with db:
                self._record_slot(db, inputs, "SHARED_PERMIT_DEFERRED")
            return
        started = self.clock()
        if self.stop_requested.is_set() or (self.close_cutoff is not None and started >= self.close_cutoff):
            return
        if self.capture_market_originals:
            originals.endpoint_path(batch.pools)  # Reject unsafe input before journaling the request.
        with db:
            request_id = db.execute("INSERT INTO requests(started_at,pools_json) VALUES(?,?)",
                                    (started, json.dumps(batch.pools))).lastrowid
            self._record_slot(db, inputs, "REQUEST", request_id)
            if batch.sample_only:
                db.execute("INSERT INTO discard_sample_requests VALUES(?,?)", (request_id, started))
        if not self.capture_market_originals:
            self._record_response(db, request_id, batch, rows, started, None)
            return
        original = originals.Original(version=self.originals_version)
        committed = False
        try:
            committed = self._record_response(db, request_id, batch, rows, started, original)
            if committed:
                reason = originals.NON_JSON if original.omitted else None
                self._observe_original(original.status, len(original.body), reason)
        except (originals.IncompleteOriginal, originals.UnsafeOriginal) as exc:
            # The request and slot are already durable. Never synthesize a
            # response or retry outside normal scheduler and shared limits.
            logging.getLogger(__name__).warning(
                "Reference request %s interrupted: %s (HTTP %s, %s bytes)",
                request_id, exc, original.status, len(original.body),
            )
            if original.status == 429:
                # No response row can carry the cooldown. Retry a busy shared
                # budget on subsequent ticks and enforce the local pause too.
                self._interrupted_pause = request_id, self.clock()
                self._pause_shared(*self._interrupted_pause)
            with db:
                db.execute(f"INSERT INTO {originals.INTERRUPTIONS} VALUES(?,?,?,?)",
                           (request_id, original.status, len(original.body), str(exc)))
            self._observe_original(original.status, len(original.body), str(exc))
        finally:
            counters.Transfer(self.path.parent / "logs", counters.PRICE, 1, len(original.body)).append(
                committed=committed and not original.omitted,
            )

    def _record_response(self, db, request_id, batch, rows, started, original):
        data, error, code = self.fetch(batch.pools, original=original) if original else self.fetch(batch.pools)
        observed = self.clock()
        if original is not None:
            original.validate(error)
        if code == 429:
            self._pause_shared(request_id, observed)
        if self._close_time_expired():
            return False
        # A publication or admission can arrive while the HTTP request is in flight.
        if self.sample_register is not None:
            while self.intake(db):
                if self._close_time_expired():
                    raise TimeoutError("reference response intake budget exhausted")
        raw = json.dumps(data, sort_keys=True, separators=(",", ":"))
        cancel_frontier = _frontier(db, "reference_cancellations_v2")
        cancellations = _cancellations(db, cancel_frontier)
        available = self.clock()
        cutoff = self.close_cutoff
        with db:
            db.execute("INSERT INTO responses VALUES(?,?,?,?,?,?,?)", (
                request_id, observed, available, sha256(raw.encode()).hexdigest(), raw, error, code,
            ))
            if original is not None:
                original.insert(db, request_id, batch.pools, started, observed, available)
            db.execute("INSERT INTO reference_response_inputs_v2 VALUES(?,?,?)", (request_id, cancel_frontier, cutoff))
            for row, reason, price in _adjudicate(
                rows, batch.pools, data, error, observed, available, cancellations, cutoff,
                reject_bool=self.capture_market_originals,
            ):
                db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?)", (*row[:3], request_id, reason, observed, code))
                if reason == "AVAILABLE":
                    self._mark(db, row, reason, available, request_id=request_id, price=price, observed=observed, code=code)
        return True

    def _liquidity_lookup(self, db, inputs, target):
        kind, token, point, request, pool, expires = target
        if self.stop_requested.is_set():
            return False
        if self.shared_budget is not None and not self.shared_budget.reserve():
            return False
        started = self.clock()
        if (self.stop_requested.is_set() or started >= expires
                or (self.close_cutoff is not None and started >= self.close_cutoff)):
            return False
        with db:
            slot_id = self._record_slot(db, inputs, "LIQUIDITY_LOOKUP")
            inserted = db.execute("""
                INSERT INTO reference_liquidity_lookups_v1
                    (token,pool,started_at,kind,point,zero_request_id,slot_id) VALUES(?,?,?,?,?,?,?)
                """, (token, pool, started, kind, point, request, slot_id))
        lookup = inserted.lastrowid
        transfer = (counters.Transfer(self.path.parent / "logs", counters.LIQUIDITY, requests=1)
                    if self.capture_market_originals else None)
        if transfer and self.fetch_token_pools is liquidity.fetch_token_pools:
            raw, error, code = self.fetch_token_pools(token, transfer=transfer)
        else:
            raw, error, code = self.fetch_token_pools(token)
            if transfer and raw is not None:
                transfer.received = len(raw.encode())
        observed = self.clock()
        if code == 429:
            self._pause_shared(-lookup, observed)
        committed = False
        try:
            if not self._close_time_expired():
                with db:
                    db.execute("""
                        UPDATE reference_liquidity_lookups_v1 SET observed_at=?,raw=?,digest=?,error=?,http_code=? WHERE id=?
                        """, (observed, raw, sha256(raw.encode()).hexdigest() if raw is not None else None,
                              error, code, lookup))
                committed = True
        finally:
            if transfer:
                transfer.kept = len(raw.encode()) if raw is not None else 0
                transfer.append(committed=committed, full_payload=raw is not None)
        return True

    def _sample_slot(self, db, now):
        return bool(self.sample_requests_per_hour and db.execute(
            "SELECT COUNT(*) FROM discard_sample_requests WHERE started_at>?", (_offset(now, -3600),),
        ).fetchone()[0] < self.sample_requests_per_hour)

    def _pause_shared(self, request_id, observed):
        if self.shared_budget is None or self._shared_pause_request == request_id:
            return True
        try:
            self.shared_budget.pause_until(parse_utc(observed).timestamp() + 60)
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", 0) & 0xFF not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            self.busy_retries += 1
            return False
        self._shared_pause_request = request_id
        return True

    @staticmethod
    def _record_slot(db, inputs, decision, request_id=None):
        return db.execute("INSERT INTO reference_slots_v2 VALUES(NULL,?,?,?,?,?,?)",
                          (*inputs, decision, request_id)).lastrowid

    def _finalize(self, db, cutoff):
        with db:
            if self.sample_register is not None:
                self._record_sample_cancellations(db)
            cancellations = _cancellations(db, _frontier(db, "reference_cancellations_v2"))
            # A recovered close may supply a cutoff that was unknown to an earlier poll.
            for kind, token, point, due, expires, observed, available in db.execute("""
                SELECT m.kind,m.token,m.point,p.due,p.expires,s.observed_at,s.available_at
                FROM marks m JOIN points p USING(kind,token,point) JOIN responses s ON s.request_id=m.request_id
                WHERE m.reason='AVAILABLE'
                """).fetchall():
                if not point_valid(due, expires, observed, available, cutoff=cutoff,
                                   cancelled_at=cancellations.get(token) if kind == sample.PROVISIONAL else None):
                    db.execute("UPDATE marks SET reason='RESPONSE_OUTSIDE_WINDOW',price_usd=NULL "
                               "WHERE (kind,token,point)=(?,?,?)", (kind, token, point))
            for row in self._pending(db, cutoff, all_points=True):
                if self._close_time_expired():
                    raise TimeoutError("reference finalization budget exhausted")
                attempt = db.execute("""
                    SELECT request_id,reason,observed_at,http_code FROM attempts
                    WHERE (kind,token,point)=(?,?,?) ORDER BY request_id DESC LIMIT 1
                    """, row[:3]).fetchone()
                reason, request, observed, code = _terminal(row, cutoff, cancellations, attempt)
                self._mark(db, row, reason, cutoff, request_id=request, observed=observed, code=code)

    def report(self):
        result = {"worker_error": self.error, "worker_running": self.worker.is_alive(), "busy_retries": self.busy_retries,
                  "source": SOURCE, "scheduler": "v2", "request_budget_per_hour": self.requests_per_hour,
                  "windows_seconds": self.windows}
        if self.capture_market_originals:
            result["rejected_originals"] = dict(self.rejected_originals)
            if self.originals_blocked or (self.path.parent / ORIGINALS_REJECTION_MARKER).exists():
                result["originals_blockers"] = [ORIGINALS_REJECTED]
        if self.sample_register is not None:
            result.update(sample_only_requests_per_hour=self.sample_requests_per_hour, sample_windows_seconds=sample.WINDOWS)
        if self.close_cutoff is not None and not result["worker_running"] and self.error is None and self.path.is_file():
            with closing(readonly(self.path)) as db:
                if self.capture_market_originals and self.originals_version == originals.VERSION:
                    result["omitted_originals"], = db.execute(f"SELECT count(*) FROM {originals.OMISSIONS}").fetchone()
                result["scheduler_evidence"] = close_evidence(
                    db, self.close_cutoff, self.campaign_start,
                    liquidity_loss_verification=self.liquidity_loss_verification,
                    reject_bool=self.capture_market_originals,
                )
        return result


def _terminal(row, cutoff, cancellations, attempt):
    kind, token, _, due, expires, pool, _, registered = row
    if kind == sample.PROVISIONAL and token in cancellations:
        return "ADMITTED_OR_DECIDED", None, None, None
    if due >= cutoff:
        return "NOT_MATURED", None, None, None
    if not pool:
        return "NO_POOL_AT_T", None, None, None
    if attempt:
        request, reason, observed, code = attempt
        return reason, request, observed, code
    if registered >= expires:
        return "INTAKE_AFTER_WINDOW", None, None, None
    if expires > cutoff:
        return "WINDOW_OPEN_AT_CLOSE", None, None, None
    return ("SAMPLE_BUDGET_SKIPPED" if kind == sample.PROVISIONAL else "BUDGET_SKIPPED"), None, None, None


def close_evidence(db, cutoff, campaign_start, *, liquidity_loss_verification=False, reject_bool=False):
    """Summarize the same temporal pairs used by the worker and replay."""
    cancellations = _cancellations(db, _frontier(db, "reference_cancellations_v2"))
    eligible, valid, causes, fixed = Counter(), set(), Counter(), []
    digest = sha256()
    for sql in (
        "SELECT * FROM cohorts ORDER BY rowid",
        "SELECT * FROM reference_cancellations_v2 ORDER BY rowid",
        "SELECT * FROM reference_slots_v2 ORDER BY id",
        "SELECT * FROM reference_response_inputs_v2 ORDER BY request_id",
        "SELECT * FROM requests ORDER BY id",
        "SELECT request_id,observed_at,available_at,digest,error,http_code FROM responses ORDER BY request_id",
        "SELECT * FROM attempts ORDER BY kind,token,point,request_id",
    ):
        for row in db.execute(sql):
            digest.update(canonical_json(row).encode() + b"\n")
    has_sample = sample.table_exists(db, "discard_sample_published")
    invalid = boolean_marks(db) if reject_bool else {}
    for row in db.execute("""
        SELECT p.kind,p.token,p.point,p.due,p.expires,m.reason,m.request_id,m.price_usd,m.observed_at,
               m.http_code,m.recorded_at,s.available_at,c.pool,c.side
        FROM points p LEFT JOIN cohorts c USING(kind,token) LEFT JOIN marks m USING(kind,token,point)
        LEFT JOIN responses s ON s.request_id=m.request_id
        ORDER BY p.kind,p.token,p.point
        """):
        (kind, token, point, due, expires, reason, request, price, observed, code, recorded,
         available, pool, side) = row
        if reason is None:
            raise ValueError("REFERENCE_V2_MISSING_TERMINAL_MARK")
        digest.update(canonical_json((kind, token, point, due, expires, reason, request, price,
                                     observed, code, recorded)).encode() + b"\n")
        cancelled_at = cancellations.get(token) if kind == sample.PROVISIONAL else None
        cohort = sample.COHORT if kind == sample.PROVISIONAL else kind
        if reason == "AVAILABLE":
            reason = invalid.get((request, pool, side), reason)
        if (reason == "AVAILABLE" and _finite(price, reject_bool=reject_bool) is not None
                and price > 0 and available is not None
                and point_valid(due, expires, observed, available, cancelled_at=cancelled_at, cutoff=cutoff)):
            valid.add((kind, token, point))
        else:
            causes[cohort, point, "RESPONSE_OUTSIDE_WINDOW" if reason == "AVAILABLE" else reason] += 1
        if point.startswith("exit_") and due < cutoff and cancelled_at is None:
            eligible[cohort, point] += 1
            fixed.append((kind, token, point, cohort))
    pairs = Counter((cohort, point) for kind, token, point, cohort in fixed
                    if (kind, token, "entry") in valid and (kind, token, point) in valid)
    hours, throttles_by_hour, rolling = Counter(), Counter(), deque()
    peak = throttles = requests = interrupted = 0
    origin = parse_utc(campaign_start or db.execute("SELECT MIN(started_at) FROM requests").fetchone()[0] or cutoff)
    for started, response, code in db.execute("""
        SELECT r.started_at,s.request_id,s.http_code FROM requests r LEFT JOIN responses s ON s.request_id=r.id
        WHERE r.started_at<? ORDER BY r.started_at,r.id
        """, (cutoff,)):
        elapsed = (parse_utc(started) - origin).total_seconds()
        hour = int(elapsed // 3600)
        hours[hour] += 1
        boundary = _offset(started, -3600)
        while rolling and rolling[0] <= boundary:
            rolling.popleft()
        rolling.append(started)
        peak = max(peak, len(rolling))
        requests += 1
        throttles += code == 429
        throttles_by_hour[hour] += code == 429
        interrupted += response is None
    hours_elapsed = (parse_utc(cutoff) - origin).total_seconds() / 3600
    result = {
        "status": "COMPLETE", "scheduler": "v2", "cutoff_utc": cutoff, "input_output_digest": digest.hexdigest(),
        "requests": requests, "requests_per_hour": [hours[hour] for hour in range(ceil(hours_elapsed))],
        "mean_requests_per_hour": requests / hours_elapsed if hours_elapsed > 0 else None,
        "peak_rolling_hour_requests": peak, "http_429s": throttles, "interrupted_requests": interrupted,
        "http_429s_per_hour": [throttles_by_hour[hour] for hour in range(ceil(hours_elapsed))],
        "coverage_target": 0.95,
        "batch_decisions": dict(db.execute("SELECT decision,COUNT(*) FROM reference_slots_v2 GROUP BY decision")),
        "coverage": [dict(cohort=cohort, horizon_seconds=horizon, eligible=n, pairs=total,
                          coverage=total / n if n else None)
                     for cohort in ("admitted", "decided", *((sample.COHORT,) if has_sample else ()))
                     for horizon in sample.HORIZONS
                     for point in (f"exit_{horizon}",)
                     for n, total in ((eligible[cohort, point], pairs[cohort, point]),)],
        "skipped_by_cause": [dict(cohort=cohort, point=point, cause=cause, count=count)
                             for (cohort, point, cause), count in sorted(causes.items())],
    }
    if liquidity_loss_verification:
        lookup_digest = sha256()
        for row in db.execute("SELECT * FROM reference_liquidity_lookups_v1 ORDER BY id"):
            lookup_digest.update(canonical_json(row).encode() + b"\n")
        result["liquidity_lookup_digest"] = lookup_digest.hexdigest()
    return result


class ReferenceLookupScheduleMismatch(ValueError):
    """The recorded lookup schedule violates the frozen reference policy."""


def replay_scheduler(db, cutoff, campaign_start, requests_per_hour, sample_requests_per_hour, *,
                     strict_sample_priority=False, liquidity_loss_verification=False,
                     prioritize_reference_liquidity=False, capture_market_originals=False,
                     originals_version=originals.VERSION):
    """Rebuild each granted batch and its marks from the archived input frontiers."""
    credits, last_attempt, attempts = {}, {}, {}
    starts, sample_starts, lookup_starts = deque(), deque(), deque()
    interval = slot_seconds(requests_per_hour)
    combined_interval = combined_slot_seconds(interval, prioritize_reference_liquidity)
    next_slot = None
    last_price_start = None
    sample_requests = {}
    lookup_requests = {}
    if sample.table_exists(db, originals.TABLE) != capture_market_originals:
        raise ValueError("REFERENCE_V2_ORIGINALS_POLICY_MISMATCH")
    expect_omissions = capture_market_originals and originals_version == originals.VERSION
    if sample.table_exists(db, originals.OMISSIONS) != expect_omissions:
        raise ValueError("REFERENCE_V2_ORIGINALS_POLICY_MISMATCH")
    if capture_market_originals:
        originals.verify_market_originals(db, version=originals_version)
    if sample.table_exists(db, "reference_liquidity_lookups_v1") != liquidity_loss_verification:
        raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_POLICY_MISMATCH")
    if liquidity_loss_verification:
        lookup_requests = {row[0]: row[1:] for row in db.execute("""
            SELECT slot_id,started_at,observed_at,http_code,kind,token,point,zero_request_id,pool
            FROM reference_liquidity_lookups_v1
            """)}
    if sample.table_exists(db, "discard_sample_requests"):
        sample_requests = dict(db.execute("SELECT request_id,started_at FROM discard_sample_requests"))
    cohort_head = _frontier(db, "cohorts")
    cancel_head = _frontier(db, "reference_cancellations_v2")
    publications = _cancellations(db, cancel_head)
    if sample.table_exists(db, "discard_sample_published") and publications.keys() != {
        token for token, in db.execute("SELECT token FROM cohorts WHERE kind IN ('admitted','decided') "
                                      "UNION SELECT token FROM discard_sample_published")
    }:
        raise ValueError("REFERENCE_V2_CANCELLATION_MISMATCH")
    previous_cohorts = previous_cancellations = 0
    expected_requests = db.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
    previous_selected = None
    for (slot, selected, cohorts, cancelled, slot_cutoff, decision, request, started, raw_pools,
         observed, available, digest, raw, error, code, response_cancelled, response_cutoff) in db.execute("""
        SELECT i.id,i.selected_at,i.cohort_frontier,i.cancellation_frontier,i.known_close_cutoff,
               i.decision,i.request_id,r.started_at,r.pools_json,s.observed_at,s.available_at,s.digest,s.data_json,s.error,s.http_code,
               j.cancellation_frontier,j.known_close_cutoff
        FROM reference_slots_v2 i LEFT JOIN requests r ON i.request_id=r.id
        LEFT JOIN responses s ON r.id=s.request_id LEFT JOIN reference_response_inputs_v2 j ON r.id=j.request_id
        ORDER BY i.id
        """):
        lookup = lookup_requests.pop(slot, None)
        for history in (starts, sample_starts, lookup_starts):
            while history and history[0] <= _offset(selected, -3600):
                history.popleft()
        if liquidity_loss_verification:
            if len(starts) >= requests_per_hour:
                raise ReferenceLookupScheduleMismatch("REFERENCE_V2_COMBINED_ROLLING_BUDGET_MISMATCH")
            if lookup is not None and len(lookup_starts) >= lookup_hourly_cap(prioritize_reference_liquidity):
                raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_ROLLING_BUDGET_MISMATCH")
            if next_slot is not None and selected < next_slot:
                raise ReferenceLookupScheduleMismatch("REFERENCE_V2_COMBINED_PACING_MISMATCH")
        if ((previous_selected is not None and selected < previous_selected)
                or (next_slot is not None and selected < next_slot)
                or (slot_cutoff is not None and selected >= slot_cutoff)
                or not previous_cohorts <= cohorts <= cohort_head
                or not previous_cancellations <= cancelled <= cancel_head):
            raise ValueError("REFERENCE_V2_REQUEST_CLOCK_OR_FRONTIER_MISMATCH")
        previous_selected, previous_cohorts, previous_cancellations = selected, cohorts, cancelled
        if len(starts) >= requests_per_hour:
            raise ValueError("REFERENCE_V2_ROLLING_BUDGET_MISMATCH")
        rows = [row for row in _live(db, selected, cohorts, cancelled, replay=True) if row[:3] not in credits]
        sample_slot = bool(sample_requests_per_hour and len(sample_starts) < sample_requests_per_hour)
        imminent = strict_sample_priority and _primary_imminent(db, rows, selected, _offset(selected, interval), cohorts)
        batch = plan_batch(rows, selected, interval, sample_only_allowed=sample_slot, cutoff=slot_cutoff,
                           strict_sample_priority=strict_sample_priority, primary_imminent=imminent,
                           prioritize_reference_liquidity=prioritize_reference_liquidity)
        target = None
        if (not imminent and (lookup is not None or (
                prioritize_reference_liquidity and decision == "REQUEST"
                and len(lookup_starts) < lookup_hourly_cap(True)))):
            target = _lookup_plan(db, rows, selected, combined_interval, cohorts, slot_cutoff, sample_slot=sample_slot,
                                  prioritized=prioritize_reference_liquidity)
        if prioritize_reference_liquidity and decision == "REQUEST" and target is not None:
            raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_PRIORITY_MISMATCH")
        if decision != "REQUEST":
            if decision == "LIQUIDITY_LOOKUP":
                if (lookup is None or imminent or target is None or lookup[3:] != target[:5]
                        or lookup[0] >= target[-1]):
                    raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_TARGET_MISMATCH")
                expected = "LIQUIDITY_LOOKUP"
            else:
                expected = _wait_reason(rows, sample_slot, imminent) if batch is None else "SHARED_PERMIT_DEFERRED"
            if not rows or request is not None or decision != expected:
                raise ValueError("REFERENCE_V2_DEFERRAL_MISMATCH")
            if lookup is not None:
                lookup_start, lookup_observed, lookup_code = lookup[:3]
                if ((decision != "LIQUIDITY_LOOKUP" and batch is not None) or imminent or lookup_start < selected
                        or (slot_cutoff is not None and lookup_start >= slot_cutoff)
                        or (lookup_observed is not None and lookup_observed < lookup_start)
                        or (lookup_code == 429 and lookup_observed is None)):
                    raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_SLOT_MISMATCH")
                starts.append(lookup_start)
                lookup_starts.append(lookup_start)
                # The worker cannot select another slot until the lookup call returns.
                next_slot = max(_offset(lookup_start, max(combined_interval, 60) if lookup_code == 429 else combined_interval),
                                lookup_observed or lookup_start)
            continue
        if lookup is not None:
            raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_SLOT_MISMATCH")
        if started is None or started < selected:
            raise ValueError("REFERENCE_V2_REQUEST_CLOCK_OR_FRONTIER_MISMATCH")
        if (prioritize_reference_liquidity and last_price_start is not None
                and selected < _offset(last_price_start, interval)):
            raise ReferenceLookupScheduleMismatch("REFERENCE_V2_PRICE_PACING_MISMATCH")
        last_price_start = started
        expected_requests -= 1
        starts.append(started)
        next_slot = _offset(started, max(combined_interval, 60) if code == 429 else combined_interval)
        if batch is None or json.loads(raw_pools) != list(batch.pools) or (
            sample_requests.pop(request, None) != (started if batch.sample_only else None)
        ):
            raise ValueError("REFERENCE_V2_BATCH_MISMATCH")
        if batch.sample_only:
            sample_starts.append(started)
        if observed is None:
            continue  # The worker may have stopped between the request and its response commit.
        if (raw is None or digest != sha256(raw.encode()).hexdigest() or not started <= observed <= available
                or response_cancelled is None or not cancelled <= response_cancelled <= cancel_head):
            raise ValueError("REFERENCE_V2_RESPONSE_MISMATCH")
        previous_cancellations = response_cancelled
        for row, reason, price in _adjudicate(rows, batch.pools, json.loads(raw), error, observed, available,
                                             _cancellations(db, response_cancelled), response_cutoff,
                                             reject_bool=capture_market_originals):
            key = row[:3]
            attempts[(*key, request)] = (reason, observed, code)
            last_attempt[key] = (request, reason, observed, code)
            if reason == "AVAILABLE":
                credits[key] = (request, price, observed, available, code)
    if lookup_requests:
        raise ReferenceLookupScheduleMismatch("REFERENCE_V2_LOOKUP_SLOT_MISMATCH")
    for kind, token, point, request, reason, observed, code in db.execute("SELECT * FROM attempts"):
        if attempts.pop((kind, token, point, request), None) != (reason, observed, code):
            raise ValueError("REFERENCE_V2_ATTEMPT_MISMATCH")
    if attempts or sample_requests or expected_requests:
        raise ValueError("REFERENCE_V2_MISSING_ATTEMPT_OR_SAMPLE_REQUEST")
    window_counts = Counter()
    for values in db.execute("""
        SELECT p.kind,p.token,p.point,p.due,p.expires,c.pool,c.side,c.registered_at,
               m.reason,m.request_id,m.price_usd,m.observed_at,m.http_code,m.recorded_at,c.t
        FROM points p JOIN cohorts c USING(kind,token) LEFT JOIN marks m USING(kind,token,point)
        """):
        row, stored, origin = values[:8], values[8:-1], values[-1]
        kind, token, point, due, expires = row[:5]
        window = (sample.WINDOWS if kind == sample.PROVISIONAL else WINDOWS).get(point)
        if window is None or (due, expires) != (_offset(origin, window[0]), _offset(origin, sum(window))):
            raise ValueError("REFERENCE_V2_WINDOW_MISMATCH")
        window_counts[kind, token] += 1
        credit = credits.get(row[:3])
        if credit is None:
            reason, request, observed, code = _terminal(row, cutoff, publications, last_attempt.get(row[:3]))
            expected = (reason, request, None, observed, code, cutoff)
        else:
            request, price, observed, available, code = credit
            if point_valid(due, expires, observed, available, cutoff=cutoff,
                           cancelled_at=publications.get(token) if kind == sample.PROVISIONAL else None):
                expected = ("AVAILABLE", request, price, observed, code, available)
            else:
                expected = ("RESPONSE_OUTSIDE_WINDOW", request, None, observed, code, available)
        if stored != expected:
            raise ValueError("REFERENCE_V2_TERMINAL_MARK_MISMATCH")
    for kind, token in db.execute("SELECT kind,token FROM cohorts"):
        if window_counts[kind, token] != len(sample.WINDOWS if kind == sample.PROVISIONAL else WINDOWS):
            raise ValueError("REFERENCE_V2_MISSING_POINTS")
    return close_evidence(db, cutoff, campaign_start, liquidity_loss_verification=liquidity_loss_verification,
                          reject_bool=capture_market_originals)
