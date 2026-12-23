from contextlib import closing
from hashlib import sha256
import json
import sqlite3
from threading import Event

import pytest

from m3m3.campaign import discard_sample_v1 as sample, liquidity_loss_v1 as liquidity
from m3m3.campaign.outcome_reference_v2 import (
    WINDOWS, OutcomeReferenceV2, ReferenceLookupScheduleMismatch, _frontier, _live, _lookup_plan,
    plan_batch, point_valid, replay_scheduler,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, parse_utc
from m3m3.ingestion.gecko.shared_budget_v1 import GeckoSharedBudgetV1
from test_admission_market_and_reference_v1 import at


class Clock:
    seconds = 0

    def __call__(self):
        return at(self.seconds)

    def epoch(self):
        return parse_utc(self()).timestamp()


def collector(root, clock, fetch, *, budget=60, sampling=False, shared=None, **options):
    return OutcomeReferenceV2(
        root / "reference.sqlite3", root / "market.sqlite3", root / "bridge.sqlite3", root / "ledger.sqlite3",
        budget, campaign_start=at(0), clock=clock, fetch=fetch, shared_budget=shared,
        **options,
        **({"sample_register": root / "register.sqlite3", "sample_requests_per_hour": 12} if sampling else {}),
    )


def register(worker, db, token, *, kind="admitted", origin=0):
    worker.register(db, kind, token, token, at(origin), (token, "base", None, None, None, None))


def provider_prices(pools):
    return {p: {"assets": {"base": f"solana_{p}"}, "base_token_price_usd": 2.0,
                "reserve_in_usd": 20_000} for p in pools}


def zero_exit_prices(pools, now):
    prices = provider_prices(pools)
    if "loss" in prices and now >= 300:
        prices["loss"]["reserve_in_usd"] = 0
    return prices, None, None


def record_lookup(db, started, *, slot=None, token="fixture", code=None, observed=None):
    return db.execute("""
        INSERT INTO reference_liquidity_lookups_v1
            (slot_id,token,pool,kind,point,zero_request_id,started_at,observed_at,http_code)
        VALUES(?,?,?,'admitted','exit_300',1,?,?,?)
        """, (slot, token, token, at(started), at(started if observed is None else observed), code))


def test_v2_flag_off_matches_base_request_timeline_and_store_after_resume(tmp_path):
    clock = Clock()
    prices = []

    def fetch(pools):
        prices.append((clock.seconds, pools))
        clock.seconds += 0.1
        return zero_exit_prices(pools, clock.seconds)

    def worker():
        return collector(tmp_path, clock, fetch, budget=120, liquidity_loss_verification=False,
                         fetch_token_pools=lambda _: pytest.fail("disabled verification cannot look up pools"))

    first = worker()
    with closing(first._open()) as db:
        with db:
            for token in ("loss", *(f"pool-{i:02d}" for i in range(29))):
                register(first, db, token)
        for clock.seconds in (31, 301):
            first.tick(db)
    resumed = worker()
    with closing(resumed._open()) as db:
        for clock.seconds in (360, 375, 390):
            if clock.seconds == 375:
                with db:
                    for i in range(30):
                        register(resumed, db, f"new-{i:02d}", origin=345)
            resumed.tick(db)
        resumed.tick(db, final_at=at(450))
        assert not sample.table_exists(db, "reference_liquidity_lookups_v1")
        proof = replay_scheduler(db, at(450), at(0), 120, None)
    assert [started for started, _ in prices] == [31, 301, 375]
    # Frozen from the same clock, inputs and restart at 86ba3be.
    assert proof["input_output_digest"] == "50405d28c5291948206a3075720b630b24a39b6982832dcadb44f8765660c869"
    assert canonical_digest(proof) == "9e286b4aa4f11a25efe2928789584bdbcb9db555eb9672936ba2aef3c611e1b8"
    # SQLite writes its own version and page format into the physical store.
    if sqlite3.sqlite_version == "3.49.1":
        assert sha256(resumed.path.read_bytes()).hexdigest() == "2d3183d3b57fe8012ff1ac3e9ff2c41696bcd1c3e106ef03bdf97a979f7d48d5"


def test_worker_includes_lookups_in_hourly_budget_for_price_requests(tmp_path):
    clock = Clock()
    price_starts = []

    def fetch(pools):
        price_starts.append(clock.seconds)
        return provider_prices(pools), None, None

    worker = collector(tmp_path, clock, fetch, budget=2, liquidity_loss_verification=True)
    with closing(worker._open()) as db:
        with db:
            db.execute("INSERT INTO requests VALUES(1,?,'[]')", (at(2000),))
            slot = worker._record_slot(db, (at(1500), 0, 0, None), "WAIT_FOR_BATCH")
            record_lookup(db, 1500, slot=slot)
        for clock.seconds in (4200, 5100):
            with db:
                for i in range(30):
                    register(worker, db, f"pool-{clock.seconds}-{i}", origin=clock.seconds - 30)
            worker.tick(db)
    assert price_starts == [5100]  # The lookup ages out at the half-open boundary.


@pytest.mark.parametrize("lookup_count,primary_due,expected", [(3, None, ["loss"]), (4, None, []), (0, 385, [])])
def test_worker_caps_lookups_and_yields_to_an_imminent_primary(tmp_path, lookup_count, primary_due, expected):
    clock = Clock()
    calls = []

    def lookup(token):
        calls.append(token)
        return "{}", None, 200

    worker = collector(tmp_path, clock, lambda pools: zero_exit_prices(pools, clock.seconds),
                       budget=120, liquidity_loss_verification=True, fetch_token_pools=lookup)
    with closing(worker._open()) as db:
        with db:
            for i in range(lookup_count):
                slot = worker._record_slot(db, (at(-1000 + i * 30), 0, 0, None), "WAIT_FOR_BATCH")
                record_lookup(db, -1000 + i * 30, slot=slot, token=f"old-{i}")
            for token in ("loss", *(f"pool-{i}" for i in range(29))):
                register(worker, db, token)
        for clock.seconds in (31, 301):
            worker.tick(db)
        clock.seconds = 355
        if primary_due is not None:
            with db:
                register(worker, db, "new-primary", origin=primary_due - 30)
        clock.seconds = 360
        worker.tick(db)
        assert db.execute("SELECT COUNT(*) FROM requests").fetchone() == (2,)
    assert calls == expected


def test_point_lookup_preempts_full_non_imminent_batch_and_replays_its_witness(tmp_path):
    clock = Clock()
    price_starts, lookups = [], []

    def price(pools):
        price_starts.append(clock.seconds)
        return zero_exit_prices(pools, clock.seconds)

    def lookup(token):
        lookups.append((token, clock.seconds))
        return "{}", None, 200

    worker = collector(tmp_path, clock, price, budget=120, liquidity_loss_verification=True, fetch_token_pools=lookup)
    with closing(worker._open()) as db:
        with db:
            for token in ("loss", *(f"pool-{i}" for i in range(29))):
                register(worker, db, token)
        for clock.seconds in (31, 301):
            worker.tick(db)
        clock.seconds = 376  # Beyond the old 60-second skew, still inside exit_300.
        with db:
            for i in range(30):
                register(worker, db, f"fresh-{i}", origin=345)
        frontier = _frontier(db, "cohorts")
        rows = list(_live(db, clock(), frontier, 0))
        assert _lookup_plan(db, rows, clock(), 30, frontier, at(390), sample_slot=False) is None
        worker.tick(db)
        assert lookups == [("loss", 376)] and price_starts == [31, 301]
        clock.seconds = 407
        worker.tick(db)
        assert lookups == [("loss", 376)] and price_starts == [31, 301, 407]
        worker.tick(db, final_at=at(500))
        options = {"liquidity_loss_verification": True}
        replay_scheduler(db, at(500), at(0), 120, None, **options)
        with db:
            db.execute("UPDATE reference_liquidity_lookups_v1 SET zero_request_id=1")
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_LOOKUP_TARGET_MISMATCH"):
            replay_scheduler(db, at(500), at(0), 120, None, **options)


def test_prioritized_lookups_use_idle_price_time_and_replay_above_legacy_cap(tmp_path):
    clock = Clock()
    options = dict(liquidity_loss_verification=True, prioritize_reference_liquidity=True)
    calls = []

    def price(pools):
        values = provider_prices(pools)
        if clock.seconds >= 300:
            for pool in values:
                values[pool]["reserve_in_usd"] = 0
        return values, None, None

    def lookup(token):
        calls.append((clock.seconds, token))
        return "{}", None, 200

    worker = collector(tmp_path, clock, price, budget=120, fetch_token_pools=lookup, **options)
    with closing(worker._open()) as db:
        with db:
            for i in range(30):
                register(worker, db, f"pool-{i:02d}")
        for clock.seconds in (31, 301, 312, 313, 325, 337, 349, 361):
            worker.tick(db)
        assert [at for at, _ in calls] == [313, 325, 337, 349, 361]
        assert len({token for _, token in calls}) == 5
        assert db.execute("SELECT COUNT(*) FROM requests").fetchone() == (2,)
        clock.seconds = 399
        frontier = _frontier(db, "cohorts")
        rows = list(_live(db, clock(), frontier, 0))
        assert _lookup_plan(db, rows, clock(), 12, frontier, None, sample_slot=False, prioritized=True)
        with db:
            register(worker, db, "unobserved", origin=270)
        frontier = _frontier(db, "cohorts")
        rows = list(_live(db, clock(), frontier, 0))
        assert _lookup_plan(db, rows, clock(), 12, frontier, None, sample_slot=False, prioritized=True) is None
        worker.tick(db, final_at=at(500))
        replay_scheduler(db, at(500), at(0), 120, None, **options)
        with pytest.raises(ReferenceLookupScheduleMismatch, match="COMBINED_PACING"):
            replay_scheduler(db, at(500), at(0), 120, None, liquidity_loss_verification=True)


def test_prioritized_batch_waits_for_fixed_expiry_even_when_watches_fill_it():
    rows = [("admitted", "fixed", "entry", at(0), at(120), "fixed", "base", at(0))]
    rows += [("admitted", f"watch-{n}", "watch_300", at(0), at(38), f"watch-{n}", "base", at(0))
             for n in range(29)]
    assert plan_batch(rows, at(1), 30, sample_only_allowed=False) is not None
    assert plan_batch(rows, at(1), 30, sample_only_allowed=False, prioritize_reference_liquidity=True) is None
    assert plan_batch(rows[:1], at(80), 30, sample_only_allowed=False,
                      prioritize_reference_liquidity=True).pools == ("fixed",)


def test_prioritized_worker_caps_lookups_at_60_per_rolling_hour(tmp_path):
    clock = Clock()
    calls = []

    def price(pools):
        return zero_exit_prices(pools, clock.seconds - 3240)

    def lookup(token):
        calls.append((clock.seconds, token))
        return "{}", None, 200

    worker = collector(tmp_path, clock, price, budget=120, liquidity_loss_verification=True,
                       prioritize_reference_liquidity=True, fetch_token_pools=lookup)
    with closing(worker._open()) as db:
        with db:
            for i in range(60):
                started = 1 + 12 * i
                slot = worker._record_slot(db, (at(started), 0, 0, None), "WAIT_FOR_BATCH")
                record_lookup(db, started, slot=slot, token=f"old-{i}")
            for token in ("loss", *(f"pool-{i}" for i in range(29))):
                register(worker, db, token, origin=3240)
        for clock.seconds in (3271, 3541, 3600):
            worker.tick(db)
        assert calls == []
        clock.seconds = 3601  # Exactly one of the 60 reservations ages out.
        worker.tick(db)
        assert calls == [(3601, "loss")]
        assert db.execute("SELECT COUNT(*) FROM reference_liquidity_lookups_v1 WHERE started_at>?", (at(1),)).fetchone() == (60,)


@pytest.fixture
def zero_liquidity_exit(tmp_path):
    clock = Clock()
    lookups = []

    def lookup(token):
        lookups.append(token)
        return "{}", None, 200

    def open_worker(**options):
        return collector(tmp_path, clock, lambda pools: zero_exit_prices(pools, clock.seconds),
                         budget=120, liquidity_loss_verification=True, fetch_token_pools=lookup, **options)

    worker = open_worker()
    with closing(worker._open()) as db:
        with db:
            for token in ("loss", *(f"pool-{i}" for i in range(29))):
                register(worker, db, token)
        for clock.seconds in (31, 301):
            worker.tick(db)
        request, = db.execute(
            "SELECT request_id FROM attempts WHERE token='loss' AND point='exit_300' AND reason='ZERO_LIQUIDITY'"
        ).fetchone()
    clock.seconds = 360
    return open_worker, clock, lookups, request


@pytest.mark.parametrize("reserved,expected", [(4, ["loss"]), (5, [])])
def test_prioritized_lookup_takes_campaign_wide_permit(tmp_path, zero_liquidity_exit, reserved, expected):
    open_worker, clock, lookups, _ = zero_liquidity_exit
    budget_path = tmp_path / "gecko-budget.sqlite3"
    intake = GeckoSharedBudgetV1(budget_path, clock=clock.epoch)
    reference = GeckoSharedBudgetV1(budget_path, clock=clock.epoch)
    for _ in range(reserved):
        assert intake.reserve()
    worker = open_worker(shared=reference, prioritize_reference_liquidity=True)
    with closing(worker._open()) as db:
        worker.tick(db)
        assert lookups == expected
        assert db.execute("SELECT COUNT(*) FROM reference_liquidity_lookups_v1").fetchone() == (len(expected),)
    assert not intake.reserve()


def test_prioritized_lookup_excludes_zero_from_the_current_price_request(zero_liquidity_exit):
    open_worker, _, _, request = zero_liquidity_exit
    worker = open_worker()
    with closing(worker._open()) as db, db:
        now = at(301)
        rows = list(_live(db, now, _frontier(db, "cohorts"), 0))
        # A replay can see the zero attempt written by the very request it is validating.
        assert liquidity.lookup_target(db, rows, now, sample.PROVISIONAL, sample_allowed=False,
                                       cutoff=None)[:5] == ("admitted", "loss", "exit_300", request, "loss")
        assert liquidity.lookup_target(db, rows, now, sample.PROVISIONAL, sample_allowed=False,
                                       cutoff=None, finish_before=at(341)) is None
        assert liquidity.lookup_target(db, rows, at(301.000001), sample.PROVISIONAL, sample_allowed=False,
                                       cutoff=None, finish_before=at(341))[:5] == (
            "admitted", "loss", "exit_300", request, "loss",
        )


def test_offline_replay_rejects_price_request_that_bypassed_lookup_priority(zero_liquidity_exit):
    open_worker, clock, _, _ = zero_liquidity_exit
    worker = open_worker(prioritize_reference_liquidity=True)
    with closing(worker._open()) as db:
        with db:
            for i in range(30):
                register(worker, db, f"fresh-{i:02d}", origin=345)
        clock.seconds = 376
        # Write an otherwise replayable price response in a slot owed to a lookup.
        worker.liquidity_loss_verification = False
        worker.tick(db)
        assert db.execute("SELECT started_at FROM requests ORDER BY id DESC LIMIT 1").fetchone() == (at(376),)
        worker.tick(db, final_at=at(500))
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_LOOKUP_PRIORITY_MISMATCH"):
            replay_scheduler(db, at(500), at(0), 120, None, liquidity_loss_verification=True,
                             prioritize_reference_liquidity=True)


def test_offline_replay_rejects_price_spacing_below_30_seconds(tmp_path):
    clock = Clock()
    options = dict(liquidity_loss_verification=True, prioritize_reference_liquidity=True)
    worker = collector(tmp_path, clock, lambda pools: (provider_prices(pools), None, None), budget=120, **options)
    with closing(worker._open()) as db:
        with db:
            for origin in (0, 30):
                for i in range(30):
                    register(worker, db, f"pool-{origin}-{i:02d}", origin=origin)
        for clock.seconds in (31, 61):
            worker.tick(db)
        worker.tick(db, final_at=at(150))
        replay_scheduler(db, at(150), at(0), 120, None, **options)
        with db:
            # Combined pacing permits this interval. Price pacing is stricter.
            db.execute("UPDATE reference_slots_v2 SET selected_at=? WHERE request_id=2", (at(60.999999),))
            db.execute("UPDATE requests SET started_at=? WHERE id=2", (at(60.999999),))
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_PRICE_PACING_MISMATCH"):
            replay_scheduler(db, at(150), at(0), 120, None, **options)


@pytest.mark.parametrize("fault", ["digest", "pool", "side"])
def test_worker_does_not_reserve_lookup_without_valid_zero_evidence(zero_liquidity_exit, fault):
    open_worker, clock, lookups, request = zero_liquidity_exit
    worker = open_worker()
    with closing(worker._open()) as db:
        frontier = _frontier(db, "cohorts")
        rows = list(_live(db, clock(), frontier, 0))
        target = _lookup_plan(db, rows, clock(), worker.interval, frontier, None, sample_slot=False)
        assert target is not None
        assert target[:5] == ("admitted", "loss", "exit_300", request, "loss")
        raw, digest = db.execute("SELECT data_json,digest FROM responses WHERE request_id=?", (request,)).fetchone()
        if fault == "digest":
            digest = "0" * 64
        else:
            data = json.loads(raw)
            if fault == "pool":
                data["loss"]["address"] = "other-pool"
            else:
                data["loss"]["assets"] = {"quote": "solana_loss", "base": "solana_other"}
            raw = json.dumps(data)
            digest = sha256(raw.encode()).hexdigest()
        with db:
            db.execute("UPDATE responses SET data_json=?,digest=? WHERE request_id=?", (raw, digest, request))
        worker.tick(db)
        assert lookups == []
        assert db.execute("SELECT COUNT(*) FROM reference_liquidity_lookups_v1").fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM reference_slots_v2 WHERE decision='LIQUIDITY_LOOKUP'").fetchone() == (0,)


def test_worker_pacing_prevents_duplicate_lookup_on_same_timestamp_restart(zero_liquidity_exit):
    open_worker, clock, lookups, request = zero_liquidity_exit
    worker = open_worker()
    with closing(worker._open()) as db:
        worker.tick(db)
        assert lookups == ["loss"]

    restarted = open_worker()
    with closing(restarted._open()) as db:
        frontier = _frontier(db, "cohorts")
        rows = list(_live(db, clock(), frontier, 0))
        target = _lookup_plan(db, rows, clock(), restarted.interval, frontier, None, sample_slot=False)
        assert target is not None
        assert target[:5] == ("admitted", "loss", "exit_300", request, "loss")
        assert _lookup_plan(db, rows, at(360.000001), restarted.interval, frontier, None, sample_slot=False) is None

        restarted.tick(db)  # Same timestamp and a fresh worker, with only durable pacing state.
        assert lookups == ["loss"]
        assert db.execute("SELECT started_at,zero_request_id FROM reference_liquidity_lookups_v1").fetchall() == [
            (clock(), request),
        ]
        assert db.execute("SELECT COUNT(*) FROM reference_slots_v2 WHERE decision='LIQUIDITY_LOOKUP'").fetchone() == (1,)


def test_replay_rejects_a_fifth_lookup_in_the_rolling_hour(tmp_path):
    clock = Clock()
    worker = collector(tmp_path, clock, lambda _: pytest.fail("no provider calls"),
                       budget=300, liquidity_loss_verification=True)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "pool")
            for index in range(4):
                selected = 31 + 12 * index
                slot = worker._record_slot(db, (at(selected), 1, 0, None), "WAIT_FOR_BATCH")
                record_lookup(db, selected, slot=slot, token=f"lookup-{index}")
        worker.tick(db, final_at=at(150))
        options = {"liquidity_loss_verification": True}
        replay_scheduler(db, at(150), at(0), 300, None, **options)
        with db:
            slot = worker._record_slot(db, (at(79), 1, 0, None), "WAIT_FOR_BATCH")
            record_lookup(db, 79, slot=slot)
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_LOOKUP_ROLLING_BUDGET_MISMATCH"):
            replay_scheduler(db, at(150), at(0), 300, None, **options)


def test_replay_paces_slots_after_lookup_429(tmp_path):
    clock = Clock()
    worker = collector(tmp_path, clock, lambda _: pytest.fail("no provider calls"),
                       budget=300, liquidity_loss_verification=True)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "pool")
            slot = worker._record_slot(db, (at(31), 1, 0, None), "WAIT_FOR_BATCH")
            record_lookup(db, 31, slot=slot, code=429)
            next_slot = worker._record_slot(db, (at(91), 1, 0, None), "WAIT_FOR_BATCH")
        worker.tick(db, final_at=at(150))
        options = {"liquidity_loss_verification": True}
        replay_scheduler(db, at(150), at(0), 300, None, **options)
        with db:
            db.execute("UPDATE reference_slots_v2 SET selected_at=? WHERE id=?", (at(90.999999), next_slot))
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_COMBINED_PACING_MISMATCH"):
            replay_scheduler(db, at(150), at(0), 300, None, **options)


def test_replay_rejects_a_slot_while_a_lookup_is_still_in_flight(tmp_path):
    worker = collector(tmp_path, Clock(), lambda _: pytest.fail("no provider calls"),
                       budget=300, liquidity_loss_verification=True)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "pool")
            slot = worker._record_slot(db, (at(31), 1, 0, None), "WAIT_FOR_BATCH")
            record_lookup(db, 31, slot=slot, code=200, observed=45)
            next_slot = worker._record_slot(db, (at(45), 1, 0, None), "WAIT_FOR_BATCH")
        worker.tick(db, final_at=at(150))
        options = {"liquidity_loss_verification": True}
        replay_scheduler(db, at(150), at(0), 300, None, **options)
        with db:
            db.execute("UPDATE reference_slots_v2 SET selected_at=? WHERE id=?", (at(44.999999), next_slot))
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_COMBINED_PACING_MISMATCH"):
            replay_scheduler(db, at(150), at(0), 300, None, **options)


def test_replay_counts_lookup_reservations_in_combined_ceiling(tmp_path):
    clock = Clock()
    worker = collector(tmp_path, clock, lambda pools: (provider_prices(pools), None, None),
                       budget=2, liquidity_loss_verification=True)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "sample", kind=sample.PROVISIONAL)
            slot = worker._record_slot(db, (at(31), 1, 0, None), "SAMPLE_ONLY_BUDGET")
            record_lookup(db, 31, slot=slot)
        clock.seconds = 1831
        with db:
            register(worker, db, "later", origin=1800)
        worker.tick(db)
        assert db.execute("SELECT started_at FROM requests").fetchall() == [(at(1831),)]
        worker.tick(db, final_at=at(1950))
        options = {"liquidity_loss_verification": True}
        replay_scheduler(db, at(1950), at(0), 2, None, **options)
        with db:
            worker._record_slot(db, (at(1900), 2, 0, None), "WAIT_FOR_BATCH")
        with pytest.raises(ReferenceLookupScheduleMismatch, match="REFERENCE_V2_COMBINED_ROLLING_BUDGET_MISMATCH"):
            replay_scheduler(db, at(1950), at(0), 2, None, **options)


@pytest.mark.parametrize("boundary,delta,counts", [
    ("expiry", -0.000001, True), ("expiry", 0, False), ("expiry", 0.000001, False),
    ("cancellation", -0.000001, True), ("cancellation", 0, False), ("cancellation", 0.000001, False),
    ("close", -0.000001, True), ("close", 0, False), ("close", 0.000001, False),
])
def test_point_availability_has_exclusive_terminal_bounds(boundary, delta, counts):
    options = {"cancellation": {"cancelled_at": at(80)}, "close": {"cutoff": at(80)}}
    assert point_valid(at(30), at(80 if boundary == "expiry" else 150), at(70), at(80 + delta),
                       **options.get(boundary, {})) is counts
    assert not point_valid(at(30), at(150), at(30), at(40))
    assert not point_valid(at(30), at(150), at(45), at(40))


def test_priority_reserves_three_distinct_sample_pools_and_borrows_empty_slots():
    entries = [f"entry-{i}" for i in range(10)]
    exits = [f"exit-{i}" for i in range(21)]
    sample_pools = [f"sample-{i}" for i in range(6)]

    def row(kind, label, pool):
        return kind, pool, label, at(30), at(100), pool, "base", at(0)

    rows = ([row("admitted", "watch_300", "watch")] + [row("decided", "exit_300", p) for p in exits]
            + [row(sample.PROVISIONAL, "entry", p) for p in (entries[0], *sample_pools)]
            + [row("admitted", "entry", p) for p in entries])
    assert plan_batch(rows, at(30), 60, sample_only_allowed=True).pools == tuple(entries + exits[:17] + sample_pools[:3])
    assert plan_batch(rows, at(30), 60, sample_only_allowed=True, strict_sample_priority=True).pools == tuple(
        (entries + exits)[:30]
    )
    sample_rows = [r for r in rows if r[0] == sample.PROVISIONAL]
    assert plan_batch(sample_rows, at(30), 60, sample_only_allowed=True, strict_sample_priority=True,
                      primary_imminent=True) is None
    no_sample = [r for r in rows if r[0] != sample.PROVISIONAL]
    assert plan_batch(no_sample, at(30), 60, sample_only_allowed=True).pools == tuple((entries + exits)[:30])
    assert plan_batch([row("admitted", "entry", "new")], at(29.999999), 60, sample_only_allowed=True) is None
    assert plan_batch([row("admitted", "entry", "new")], at(30), 60, sample_only_allowed=True).pools == ("new",)
    assert sorted(point for point in WINDOWS if point.startswith("watch_")) == sorted(
        f"watch_{seconds}" for seconds in range(300, 3601, 300)
    )


@pytest.mark.parametrize("shared", [False, True])
def test_429_restart_pauses_from_start_and_respects_the_shared_pause(tmp_path, shared):
    clock = Clock()
    permits = tmp_path / "permits.sqlite3"
    discovery = GeckoSharedBudgetV1(permits, clock=clock.epoch)
    requests = []

    def fetch(pools):
        requests.append(clock.seconds)
        if len(requests) == 1:
            clock.seconds += 5
            return {}, "HTTP_ERROR", 429
        return {}, "TIMEOUT", None

    def worker():
        budget = GeckoSharedBudgetV1(permits, clock=clock.epoch) if shared else None
        return collector(tmp_path, clock, fetch, budget=240, shared=budget)

    first = worker()
    with closing(first._open()) as db:
        with db:
            for index in range(30):
                register(first, db, f"pool-{index}")
        clock.seconds = 30
        first.tick(db)
        assert db.execute("SELECT http_code FROM responses").fetchall() == [(429,)]
    if shared:
        assert not discovery.reserve()
        discovery.pause(70)
    restarted = worker()
    with closing(restarted._open()) as db:
        next_start = 105 if shared else 90
        before = (89, 90, 104.999999) if shared else (89, 89.999999)
        for seconds in (*before, next_start, next_start + 0.1, next_start + 14.999999):
            clock.seconds = seconds
            restarted.tick(db)
        assert requests == [30, next_start]
        clock.seconds = next_start + 15
        restarted.tick(db)
        assert requests == [30, next_start, next_start + 15]
        cutoff = at(160)
        restarted.tick(db, final_at=cutoff)
        proof = replay_scheduler(db, cutoff, at(0), 240, None)
        assert proof["http_429s"] == 1 and proof["requests_per_hour"] == [3]
        assert proof["batch_decisions"].get("SHARED_PERMIT_DEFERRED", 0) == (2 if shared else 0)


def test_429_cooldown_is_recovered_if_a_discovery_write_blocks_its_commit(tmp_path):
    clock = Clock()
    permits = tmp_path / "permits.sqlite3"
    shared = GeckoSharedBudgetV1(permits, clock=clock.epoch)
    with closing(sqlite3.connect(permits)) as peer:
        def fetch(pools):
            peer.execute("BEGIN IMMEDIATE")
            clock.seconds = 35
            return {}, "HTTP_ERROR", 429

        first = collector(tmp_path, clock, fetch, budget=240, shared=shared)
        with closing(first._open()) as db:
            with db:
                for index in range(30):
                    register(first, db, f"pool-{index}")
            clock.seconds = 30
            first.tick(db)
            assert first.busy_retries == 1
            assert db.execute("SELECT http_code FROM responses").fetchall() == [(429,)]
        peer.rollback()
    restarted = collector(tmp_path, clock, lambda _: pytest.fail("local backoff should still apply"),
                          budget=240, shared=shared)
    with closing(restarted._open()) as db:
        clock.seconds = 40
        restarted.tick(db)
    clock.seconds = 94.999999
    assert not shared.reserve()
    clock.seconds = 95
    assert shared.reserve()


def test_rolling_cap_and_spacing_allow_no_restart_catch_up(tmp_path):
    clock = Clock()
    attempts = []

    def fetch(pools):
        attempts.append(clock.seconds)
        return provider_prices(pools), None, None

    worker = collector(tmp_path, clock, fetch, budget=4)
    with closing(worker._open()) as db:
        for seconds, slot in ((45, 0), (945, 1), (1850, 2), (2750, 3), (3649, 4), (3650, 4), (3651, 4)):
            clock.seconds = seconds
            with db:
                for index in range(30):
                    register(worker, db, f"pool-{slot}-{index}", origin=seconds - 30)
            worker.tick(db)
        assert attempts == [45, 945, 1850, 2750, 3650]
        worker.tick(db, final_at=at(3700))
        result = replay_scheduler(db, at(3700), at(0), 4, None)
        assert result["requests_per_hour"] == [4, 1]
        assert result["peak_rolling_hour_requests"] == 4


def test_v2_and_discovery_enforce_one_shared_rolling_minute(tmp_path):
    clock = Clock()
    path = tmp_path / "permits.sqlite3"
    discovery = GeckoSharedBudgetV1(path, clock=clock.epoch)
    reference = GeckoSharedBudgetV1(path, clock=clock.epoch)
    requests = []

    def fetch(pools):
        requests.append(clock.seconds)
        return provider_prices(pools), None, None

    worker = collector(tmp_path, clock, fetch, budget=240, shared=reference)
    with closing(worker._open()) as db:
        with db:
            for index in range(30):
                register(worker, db, f"pool-{index}", origin=60)
        clock.seconds = 100
        assert all(discovery.reserve() for _ in range(5))
        worker.tick(db)
        clock.seconds = 159.999999
        worker.tick(db)
        assert not requests
        clock.seconds = 160
        worker.tick(db)
        assert requests == [160]
        assert sum(discovery.reserve() for _ in range(5)) == 4
        worker.tick(db, final_at=at(230))
        result = replay_scheduler(db, at(230), at(0), 240, None)
        assert result["batch_decisions"] == {"REQUEST": 1, "SHARED_PERMIT_DEFERRED": 2}


@pytest.mark.parametrize("available,expected", [
    (149.999999, "AVAILABLE"), (150, "RESPONSE_OUTSIDE_WINDOW"), (150.000001, "RESPONSE_OUTSIDE_WINDOW"),
])
def test_worker_and_replay_agree_at_expiry_after_http_observation(tmp_path, available, expected):
    original = Clock()
    response_times = iter(())

    def clock():
        return next(response_times, original())

    def fetch(pools):
        nonlocal response_times
        response_times = iter((at(149.9), at(available)))
        return provider_prices(pools), None, None

    worker = collector(tmp_path, clock, fetch)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "pool")
        original.seconds = 140
        worker.tick(db)
        worker.tick(db, final_at=at(450))
        assert db.execute("SELECT reason FROM marks WHERE point='entry'").fetchone() == (expected,)
        result = replay_scheduler(db, at(450), at(0), 60, None)
        assert result["coverage"][0]["pairs"] == 0
        with db:
            db.execute("UPDATE requests SET pools_json='[\"unplanned\"]'")
        with pytest.raises(ValueError, match="REFERENCE_V2_BATCH_MISMATCH"):
            replay_scheduler(db, at(450), at(0), 60, None)


def test_publication_during_http_cancels_the_sample_before_response_availability(tmp_path):
    clock = Clock()

    def fetch(pools):
        clock.seconds = 102
        with closing(sqlite3.connect(worker.bridge)) as source, source:
            source.execute("CREATE TABLE decision_intake_trigger_v1(trigger_json TEXT)")
            source.execute("INSERT INTO decision_intake_trigger_v1 VALUES (?)",
                           (json.dumps({"identity": {"token_address": "draw"}}),))
        return provider_prices(pools), None, None

    worker = collector(tmp_path, clock, fetch, sampling=True)
    with closing(sqlite3.connect(worker.sample_register)) as journal, journal:
        journal.executescript("""CREATE TABLE discard_sample_draws(event_sequence,token,event_id,decision_at,selected);
                                 CREATE TABLE candidate_events(sequence,pool,observation_id,snapshot_id,payload_json);""")
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "draw", kind=sample.PROVISIONAL)
        clock.seconds = 100
        worker.tick(db)
        worker.tick(db, final_at=at(480))
        assert db.execute("SELECT * FROM reference_cancellations_v2").fetchall() == [("draw", at(102))]
        assert db.execute("SELECT reason FROM attempts").fetchall() == [("RESPONSE_OUTSIDE_WINDOW",)]
        assert db.execute("SELECT COUNT(*) FROM sampled_non_admitted").fetchone() == (0,)
        result = replay_scheduler(db, at(480), at(0), 60, 12)
        assert all(row["eligible"] == 0 for row in result["coverage"])


def test_recovered_close_cannot_credit_availability_at_cutoff(tmp_path):
    clock = Clock()

    def fetch(pools):
        clock.seconds += 1
        return provider_prices(pools), None, None

    first = collector(tmp_path, clock, fetch)
    with closing(first._open()) as db:
        with db:
            register(first, db, "pool")
        clock.seconds = 100
        first.tick(db)
        assert db.execute("SELECT reason FROM marks").fetchone() == ("AVAILABLE",)
    # Recovery starts the worker only to finalize the persisted store.
    recovered = collector(tmp_path, clock, lambda _: pytest.fail("recovery must not make HTTP requests"))
    recovered.stop(at(101), 3, finalize=True)
    report = recovered.report()
    assert not report["worker_running"] and report["worker_error"] is None
    with closing(sample.immutable(recovered.path)) as db:
        assert db.execute("SELECT reason FROM marks WHERE point='entry'").fetchone() == ("RESPONSE_OUTSIDE_WINDOW",)
        assert replay_scheduler(db, at(101), at(0), 60, None) == report["scheduler_evidence"]


def test_in_flight_response_cannot_credit_a_point_when_close_wins(tmp_path):
    clock = Clock()
    requesting, release = Event(), Event()

    def fetch(pools):
        requesting.set()
        assert release.wait(5)
        return provider_prices(pools), None, None

    worker = collector(tmp_path, clock, fetch)
    with closing(worker._open()) as db, db:
        register(worker, db, "pool")
    clock.seconds = 100
    worker.start()
    try:
        assert requesting.wait(5)
        worker.close_cutoff = at(101)
        clock.seconds = 101
    finally:
        release.set()
        worker.stop(at(101), 3, finalize=True)
    report = worker.report()
    assert not report["worker_running"] and report["worker_error"] is None
    with closing(sample.immutable(worker.path)) as db:
        assert db.execute("SELECT reason FROM attempts").fetchall() == [("RESPONSE_OUTSIDE_WINDOW",)]
        assert replay_scheduler(db, at(101), at(0), 60, None) == report["scheduler_evidence"]


def test_close_counts_only_pairs_with_positive_prices_and_liquidity(tmp_path):
    clock = Clock()

    def fetch(pools):
        prices = provider_prices(pools)
        prices["no-liquidity"]["reserve_in_usd"] = "nan"
        return prices, None, None

    worker = collector(tmp_path, clock, fetch)
    with closing(worker._open()) as db:
        with db:
            register(worker, db, "valid-price")
            register(worker, db, "no-liquidity")
        clock.seconds = 32
        worker.tick(db)
        clock.seconds = 100
        worker.tick(db)
        clock.seconds = 352
        worker.tick(db)
        worker.tick(db, final_at=at(500))
        result = replay_scheduler(db, at(500), at(0), 60, None)
        admitted_5m = result["coverage"][0]
        assert (admitted_5m["eligible"], admitted_5m["pairs"], admitted_5m["coverage"]) == (2, 1, 0.5)
        assert {row["cause"] for row in result["skipped_by_cause"]} == {"INVALID_LIQUIDITY", "NOT_MATURED"}
        assert result["batch_decisions"] == {"REQUEST": 2, "WAIT_FOR_BATCH": 1}
