"""B8 (owner-approved 2026-11-14): the publication frontier closes a prefix.

Contract (``docs/architecture/V6_8_1A_DURABLE_RUNTIME_INTAKE_BRIDGE.md``): the
bridge closes, every cycle that is not paused and whose sources are
bootstrapped, the chronological prefix of durable triggers no pending row can
still enter.  With an empty backlog that prefix is every durable trigger (the
pre-B8 behaviour, byte for byte).
"""
from __future__ import annotations

from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path
import random

import pytest

from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1,
)
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.storage.decision_intake_bridge_state_v1 import (
    DecisionIntakeBridgeStateErrorV1,
)
from m3m3.storage.fused_v1 import open_fused_v1
from m3m3.data_contract.observation import ObservationValue
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.storage.fused_v1 import append_fused_snapshot
from tests.integration.test_crash_restart_lab_e6 import (
    TOKENS, insert_fused, ts,
)
from tests.unit.test_durable_decision_intake_bridge_v1 import HEAD, _risk_seed

MICRO = timedelta(microseconds=1)


def insert_fused_exact(path: Path, rows: list[tuple[str, str]]) -> None:
    """Fused rows whose fused_at_utc is the given string, verbatim (e.g. ``.000000Z``)."""
    connection = open_fused_v1(path)
    try:
        with connection:
            for token, observed in rows:
                def value(item, unit, source_path, observed=observed):
                    return ObservationValue.observed(
                        item, unit=unit, source_path=source_path, observed_at=observed,
                    )
                price = 1.0 + TOKENS.index(token) + len(observed) / 7.0 + hash(observed) % 97
                source = SourceObservation(
                    f"{observed}:{token}".encode().hex().ljust(64, "0")[:64],
                    "SOL", token, observed, TOKEN_INFO_SOURCE_IDENTIFIER,
                    {
                        "liquidity_usd": value(100_000.0 + price, "USD", "$.liquidity"),
                        "holder_count": value(100, "count", "$.holders"),
                        "price_usd": value(price, "USD", "$.price"),
                        "market_cap_usd": value(500_000.0, "USD", "$.market_cap"),
                        "volume_24h_usd": value(50_000.0, "USD", "$.volume"),
                    },
                )
                append_fused_snapshot(connection, fuse_observations((source,), fused_at_utc=observed))
    finally:
        connection.close()


def key(trigger):
    return (trigger.evaluated_at_utc, trigger.durable_order,
            trigger.trigger_kind.value, trigger.trigger_id)


class Lane:
    """One fused-snapshot source feeding one bridge, with invariant tracking."""

    def __init__(self, base: Path, *, batch: int, name: str = "lane"):
        self.base = Path(base) / name
        self.base.mkdir(parents=True)
        self.fused = self.base / "fused.sqlite3"
        open_fused_v1(self.fused).close()
        self.root = self.base / "bridge"
        self.batch = batch
        self.stack = ExitStack()
        self.bridge = self.open()
        self.cycle_index = 0
        self.clock = 0          # seconds after T0 of the last boundary
        self.horizon = 0        # newest event time added with track=True
        self.last_boundary: str | None = None
        self.used: set[tuple[str, int]] = set()
        self.generation_of: dict[str, int] = {}
        self.last_closed_through: str | None = None
        self.telemetry: list[dict] = []

    def open(self) -> DurableDecisionIntakeBridgeV1:
        bridge = DurableDecisionIntakeBridgeV1(
            root=self.root,
            sources=DurableDecisionIntakeSourcePathsV1(fused_snapshots=self.fused),
            chain="solana", network="mainnet", allow_test_root=True, code_head=HEAD,
            policy=DurableDecisionIntakePolicyV1(
                batch_per_source=self.batch, max_rows_per_cycle=self.batch,
                trigger_every_snapshot=True,
            ), risk_seed=_risk_seed(),
        )
        return self.stack.enter_context(bridge)

    def reopen(self) -> None:
        """Abandon the bridge without a clean close (what a kill leaves) and reopen."""
        self.bridge.close()
        self.stack.pop_all()
        self.stack = ExitStack()
        self.bridge = self.open()

    def add(self, *events: tuple[int, int], track: bool = True) -> None:
        """Insert fused rows given as (token index, event seconds after T0).

        ``track`` moves the horizon the next boundary is derived from, so a
        fresh row is never older than the previous boundary; late rows and rows
        meant to lie beyond the boundary pass their own times.
        """
        rows = []
        for token_index, seconds in events:
            assert (token_index, seconds) not in self.used
            self.used.add((token_index, seconds))
            rows.append((TOKENS[token_index], seconds))
            if track:
                self.horizon = max(self.horizon, seconds)
        insert_fused(self.fused, rows)

    def cycle(self, at: str | None = None) -> dict:
        self.cycle_index += 1
        if at is None:
            self.clock = max(self.clock + 1, self.horizon + 1)
            at = ts(self.clock)
        else:
            self.clock = max(self.clock, int(
                (parse_utc(at) - parse_utc(ts(0))).total_seconds()) + 1)
        self.last_boundary = at
        telemetry = self.bridge.process_cycle(evaluated_at_utc=at)
        self.telemetry.append(telemetry)
        self.check_invariants()
        return telemetry

    def drain(self, limit: int = 200) -> dict:
        for _ in range(limit):
            telemetry = self.cycle()
            if telemetry["backlog"] == 0:
                return telemetry
        raise AssertionError("bridge did not drain")

    # -- invariants -------------------------------------------------------
    def check_invariants(self) -> None:
        state = self.bridge.state
        frontier = state.publication_frontier()
        triggers = state.ordered_triggers()
        if frontier is None:
            return
        closed = set(frontier["trigger_ids"])
        through = frontier["closed_through_utc"]
        # closed set == the chronological prefix evaluated_at <= closed_through
        expected = {t.trigger_id for t in triggers if t.evaluated_at_utc <= through}
        assert closed == expected
        ordered = sorted(triggers, key=key)
        flags = [t.trigger_id in closed for t in ordered]
        assert flags == sorted(flags, reverse=True), "closed set is not a contiguous prefix"
        assert frontier["durable_trigger_count"] == len(closed)
        assert frontier["identity_digest"] == canonical_digest(
            {"identities": tuple(sorted(closed))})
        members = [t for t in ordered if t.trigger_id in closed]
        if members:
            last = key(members[-1])
            assert (frontier["max_evaluated_at_utc"], frontier["max_durable_order"],
                    frontier["max_trigger_kind"], frontier["max_trigger_id"]) == last
        else:
            assert frontier["max_trigger_id"] is None
        # closed_through never regresses; producer_closed is the boundary
        if self.last_closed_through is not None:
            assert through >= self.last_closed_through
        self.last_closed_through = through
        # each trigger is closed exactly once: its generation never changes
        rows = state._connection.execute(
            "SELECT trigger_id,generation FROM decision_intake_publication_closed_trigger_v1"
        ).fetchall()
        assert len(rows) == len(closed)
        for trigger_id, generation in rows:
            assert self.generation_of.setdefault(trigger_id, generation) == generation
            assert generation <= frontier["generation"]
        # no trigger above the cut is closed
        assert all(t.evaluated_at_utc > through for t in triggers
                   if t.trigger_id not in closed)


@pytest.fixture
def lane(tmp_path):
    made: list[Lane] = []

    def build(**kwargs) -> Lane:
        item = Lane(tmp_path, **kwargs)
        made.append(item)
        return item

    yield build
    for item in made:
        item.stack.close()


def bootstrap(lane_: Lane, *, rows: int = 2) -> None:
    """Drain a tiny history so every source is bootstrapped and a frontier exists."""
    lane_.add(*((0, 10 + index) for index in range(min(rows, lane_.batch))))
    telemetry = lane_.cycle()
    assert telemetry["backlog"] == 0 and telemetry["publication_frontier"]
    assert telemetry["frontier_cut_constrained"] is False


# --------------------------------------------------------------------- 1 / 2 / 3
def test_frontier_keeps_advancing_while_the_backlog_never_drains(lane):
    item = lane(batch=4)
    bootstrap(item)
    generations = [item.bridge.state.publication_frontier_meta()["generation"]]
    counts = [item.bridge.state.publication_frontier_meta()["durable_trigger_count"]]
    clock = 1_000
    for _ in range(14):
        # sustained arrival above max_rows_per_cycle: 3 tokens x 3 rows = 9 > 4
        item.add(*((token, clock + step * 10 + token) for step in range(3) for token in range(3)))
        clock += 100
        telemetry = item.cycle()
        assert telemetry["backlog"] > 0, "scenario must keep a standing backlog"
        meta = item.bridge.state.publication_frontier_meta()
        generations.append(meta["generation"])
        counts.append(meta["durable_trigger_count"])
        assert telemetry["frontier_cut_constrained"] is True
    assert generations == sorted(generations) and len(set(generations)) == len(generations)
    assert counts == sorted(counts) and len(set(counts)) == len(counts)
    # the downstream-visible frontier tracked the intake, not the (never drained) backlog
    stats = item.bridge.state.stats()
    assert counts[-1] > counts[0] and stats["trigger_count"] - counts[-1] <= 2 * item.batch


@pytest.mark.parametrize("seed", range(8))
def test_random_arrival_keeps_prefix_invariants_and_final_equals_old_rule(lane, seed):
    rng = random.Random(seed)
    item = lane(batch=rng.choice((2, 3, 5)), name=f"seed-{seed}")
    bootstrap(item, rows=rng.choice((1, 2)))
    clock = 2_000
    for _ in range(25):
        arrivals = []
        for _ in range(rng.randint(0, 9)):
            kind = rng.random()
            if kind < 0.2:  # late row: older than anything already consumed
                seconds = rng.randint(0, 900)
            else:           # fresh row
                clock += rng.randint(1, 30)
                seconds = clock
            token = rng.randrange(len(TOKENS))
            if (token, seconds) not in item.used and not any(
                    a == (token, seconds) for a in arrivals):
                arrivals.append((token, seconds))
        if arrivals:
            item.add(*arrivals)
        item.cycle()
        if rng.random() < 0.15:
            item.reopen()
    final = item.drain()
    assert final["frontier_cut_constrained"] is False
    assert final["durable_triggers_not_closed"] == 0
    # backlog 0: the frontier is exactly the pre-B8 one
    assert_old_rule_frontier(item.bridge, closed_through=item.last_boundary,
                             producer=item.last_boundary)


def assert_old_rule_frontier(bridge, *, closed_through: str, producer: str) -> None:
    """The persisted frontier equals what the pre-B8 code computed with an empty backlog."""
    triggers = bridge.state.ordered_triggers()
    ordered = sorted(triggers, key=key)
    frontier = bridge.state.publication_frontier()
    identities = tuple(sorted(t.trigger_id for t in triggers))
    assert tuple(frontier["trigger_ids"]) == identities
    assert frontier["durable_trigger_count"] == len(triggers)
    assert frontier["identity_digest"] == canonical_digest({"identities": identities})
    last = ordered[-1]
    assert (frontier["max_evaluated_at_utc"], frontier["max_durable_order"],
            frontier["max_trigger_kind"], frontier["max_trigger_id"]) == key(last)
    assert frontier["closed_through_utc"] == canonical_utc(closed_through)
    assert frontier["producer_closed_at_utc"] == canonical_utc(producer)




# ------------------------------------------------------------------------ 4
def test_empty_backlog_closes_every_trigger_including_one_at_the_boundary(lane):
    item = lane(batch=10)
    bootstrap(item, rows=3)
    first = item.bridge.state.publication_frontier()
    assert_old_rule_frontier(item.bridge, closed_through=item.last_boundary,
                             producer=item.last_boundary)
    # a late row (older than the watermark) is recorded AT the cycle boundary
    item.add((1, 5))
    telemetry = item.cycle()
    assert telemetry["backlog"] == 0 and telemetry["frontier_cut_constrained"] is False
    late = [t for t in item.bridge.state.ordered_triggers()
            if t.evaluated_at_utc == canonical_utc(item.last_boundary)]
    assert late, "a late row must produce triggers exactly at the boundary"
    frontier = item.bridge.state.publication_frontier()
    assert {t.trigger_id for t in late} <= set(frontier["trigger_ids"])
    assert_old_rule_frontier(item.bridge, closed_through=item.last_boundary,
                             producer=item.last_boundary)
    assert frontier["generation"] == first["generation"] + 1
    # idle cycle: nothing new, generation unchanged, same member set
    item.cycle()
    again = item.bridge.state.publication_frontier()
    assert again["generation"] == frontier["generation"]
    assert again["trigger_ids"] == frontier["trigger_ids"]


def test_rows_beyond_the_boundary_do_not_constrain_the_cut(lane):
    item = lane(batch=10)
    bootstrap(item)
    item.add((2, 150_000), track=False)  # after every boundary: pending, not backlog
    telemetry = item.cycle()
    assert telemetry["backlog"] == 0 and telemetry["frontier_cut_constrained"] is False
    assert_old_rule_frontier(item.bridge, closed_through=item.last_boundary,
                             producer=item.last_boundary)


# ------------------------------------------------------------------------ 5
def test_pending_row_exactly_at_the_cut_stays_outside_and_keeps_its_event_time(lane):
    item = lane(batch=2)
    bootstrap(item)
    # two rows consumed (t=500 and one of the two t=600 rows); the other t=600
    # row and t=700 stay pending, so the cut is strictly below t=600
    item.add((0, 500), (1, 600), (2, 600), (3, 700))
    telemetry = item.cycle()
    assert telemetry["rows_selected"] == 2 and telemetry["backlog"] == 2
    frontier = item.bridge.state.publication_frontier()
    cut = canonical_utc(ts(600))
    assert telemetry["frontier_cut_utc"] == cut and telemetry["frontier_cut_constrained"]
    assert frontier["closed_through_utc"] == canonical_utc(
        (parse_utc(cut) - MICRO).isoformat())
    triggers = item.bridge.state.ordered_triggers()
    closed = set(frontier["trigger_ids"])
    assert any(t.evaluated_at_utc == cut for t in triggers), "one t=600 row was consumed"
    assert all(t.evaluated_at_utc < cut for t in triggers if t.trigger_id in closed)
    assert all(t.evaluated_at_utc >= cut for t in triggers if t.trigger_id not in closed)
    consumed_at_cut = {t.trigger_id for t in triggers if t.evaluated_at_utc == cut}
    # the other t=600 row keeps its own event time (it is not shifted to a
    # boundary) and lands at the cut, outside the previously closed prefix
    item.cycle()
    later = [t for t in item.bridge.state.ordered_triggers()
             if t.evaluated_at_utc == cut and t.trigger_id not in consumed_at_cut]
    assert later
    item.drain()
    assert_old_rule_frontier(item.bridge, closed_through=item.last_boundary,
                             producer=item.last_boundary)


def test_equal_evaluated_at_with_different_durable_order_move_together(lane):
    item = lane(batch=1)
    bootstrap(item)
    item.add((0, 300), (1, 300), (2, 300), (3, 400))  # one instant, 2 kinds per row
    item.cycle()
    frontier = item.bridge.state.publication_frontier()
    at_300 = [t for t in item.bridge.state.ordered_triggers()
              if t.evaluated_at_utc == canonical_utc(ts(300))]
    assert len(at_300) == 2 and len({t.durable_order for t in at_300}) == 2
    # the t=300 rows are still pending (two of three), so none of that instant is closed
    assert all(t.trigger_id not in set(frontier["trigger_ids"]) for t in at_300)
    item.drain()
    closed = set(item.bridge.state.publication_frontier()["trigger_ids"])
    at_300 = [t for t in item.bridge.state.ordered_triggers()
              if t.evaluated_at_utc == canonical_utc(ts(300))]
    assert len(at_300) == 6 and {t.trigger_id for t in at_300} <= closed


def test_late_pending_rows_constrain_to_strictly_below_the_boundary(lane):
    item = lane(batch=2)
    bootstrap(item)  # watermark = t=11
    item.add((0, 1), (1, 2), (2, 3), (3, 4), (4, 5), track=False)  # five late rows
    telemetry = item.cycle()  # two late rows recorded AT this boundary, three pending
    first_boundary = canonical_utc(item.last_boundary)
    assert telemetry["rows_selected"] == 2 and telemetry["backlog"] == 3
    assert telemetry["frontier_cut_constrained"] is True
    assert telemetry["frontier_cut_utc"] == first_boundary
    at_boundary = [t for t in item.bridge.state.ordered_triggers()
                   if t.evaluated_at_utc == first_boundary]
    assert at_boundary
    closed = set(item.bridge.state.publication_frontier()["trigger_ids"])
    assert not closed & {t.trigger_id for t in at_boundary}
    item.cycle()  # next boundary: the earlier boundary triggers are inside the prefix
    closed = set(item.bridge.state.publication_frontier()["trigger_ids"])
    assert {t.trigger_id for t in at_boundary} <= closed
    item.drain()


# ------------------------------------------------------------------------ 6
def test_late_rows_after_a_constrained_close_land_at_the_boundary_outside_the_prefix(lane):
    item = lane(batch=2)
    bootstrap(item)
    item.add((0, 500), (1, 510), (2, 520), (3, 530), (4, 540))
    item.cycle()
    assert item.telemetry[-1]["frontier_cut_constrained"]
    through = item.bridge.state.publication_frontier()["closed_through_utc"]
    # rows that appear AFTER the close with event times at or below the watermark
    # or the new closed_through_utc: recorded at the next boundary, not at their
    # event time, so never inside the closed prefix
    item.add((0, 100), (1, 5), (2, 505), track=False)
    before = {t.trigger_id for t in item.bridge.state.ordered_triggers()}
    item.cycle()
    created = [t for t in item.bridge.state.ordered_triggers() if t.trigger_id not in before]
    assert created and all(t.evaluated_at_utc > through for t in created)
    late_times = {t.evaluated_at_utc for t in created}
    assert canonical_utc(item.last_boundary) in late_times
    item.drain()


# ------------------------------------------------------------------------ 7
def test_closed_through_never_regresses_with_a_very_old_pending_row(lane):
    item = lane(batch=2)
    bootstrap(item)
    item.add((0, 700), (1, 710), (2, 720))
    item.cycle()
    through = [item.bridge.state.publication_frontier()["closed_through_utc"]]
    item.add((3, 0), track=False)  # ancient row: late-type, pending behind the rest
    for _ in range(6):
        item.cycle()
        through.append(item.bridge.state.publication_frontier()["closed_through_utc"])
    assert through == sorted(through)
    item.drain()


def test_repeating_a_boundary_with_pending_late_rows_fails_closed(lane):
    item = lane(batch=2)
    bootstrap(item)  # closed through the boundary, inclusive
    repeated = item.last_boundary
    item.add((0, 1), (1, 2), (2, 3), track=False)  # late rows, one stays pending
    with pytest.raises(DecisionIntakeBridgeStateErrorV1, match="regressed"):
        item.cycle(at=repeated)


# ------------------------------------------------------------------------ 9
def test_final_freeze_closes_every_durable_trigger(lane):
    item = lane(batch=2)
    bootstrap(item)
    item.add((0, 1), (1, 2), (2, 3), (3, 4), (4, 5), track=False)  # late rows, pending
    item.cycle()  # two of them are recorded at the boundary and stay outside the cut
    state = item.bridge.state
    assert state.stats()["trigger_count"] > state.publication_frontier_meta()["durable_trigger_count"]
    final_boundary = ts(item.clock + 50)
    frozen = item.bridge.freeze_existing_publication_frontier(
        evaluated_at_utc=final_boundary)
    assert frozen["source_admissions"] == 0
    total = state.stats()["trigger_count"]
    assert frozen["after_count"] == total and frozen["before_count"] < total
    assert_old_rule_frontier(item.bridge, closed_through=final_boundary,
                             producer=final_boundary)
    # the drain contract derives its final frontier from every durable trigger
    from m3m3.campaign.prospective_decision_drain_v1 import build_final_trigger_frontier_v1
    final = build_final_trigger_frontier_v1(
        run_id="b8", intake_state_db=item.bridge.paths.state_db,
        producer_closed_at_utc=final_boundary,
    )
    frontier = state.publication_frontier()
    assert final.durable_trigger_count == frontier["durable_trigger_count"]
    assert final.identity_digest == frontier["identity_digest"]
    assert final.trigger_ids == tuple(frontier["trigger_ids"])


# ------------------------------------------------- exact mirror of _available_at
def test_canonical_event_strings_make_same_second_siblings_late_type(lane):
    """With microsecond-canonical event strings an equal-time pending row is late-type."""
    item = lane(batch=2)
    bootstrap(item)
    # fusion drops ".000000", so a canonical string needs a nonzero microsecond
    exact = lambda seconds: ts(seconds).replace("Z", ".000001Z")  # noqa: E731
    insert_fused_exact(item.fused, [
        (TOKENS[0], exact(500)), (TOKENS[1], exact(600)), (TOKENS[2], exact(600)),
        (TOKENS[3], exact(700)),
    ])
    item.horizon = 700
    telemetry = item.cycle()
    assert telemetry["rows_selected"] == 2 and telemetry["backlog"] == 2
    # the second t=600 row is <= the watermark (t=600): it will be recorded at a
    # later boundary, so only the t=700 row constrains the cut
    cut = canonical_utc(exact(700))
    assert telemetry["frontier_cut_utc"] == cut
    through = item.bridge.state.publication_frontier()["closed_through_utc"]
    assert through == canonical_utc((parse_utc(cut) - MICRO).isoformat())
    item.drain()


def test_event_string_without_microseconds_inside_the_previous_boundary_second(lane):
    """Raw ``...:12Z`` sorts after canonical ``...:12.5Z`` but is older: late by parsed time."""
    item = lane(batch=1)
    bootstrap(item)
    previous = canonical_utc(item.last_boundary)
    half = (parse_utc(previous) + timedelta(milliseconds=500)).isoformat().replace("+00:00", "Z")
    item.cycle(at=half)  # idle close at a fractional boundary
    seconds = int((parse_utc(previous) - parse_utc(ts(0))).total_seconds())
    # raw strings of the previous boundary's second, now older than closed_through
    item.add((1, seconds), (2, seconds - 1), track=False)
    telemetry = item.cycle(at=ts(seconds + 5))
    assert telemetry["rows_selected"] == 1 and telemetry["backlog"] == 1
    assert telemetry["frontier_cut_constrained"] is True
    assert telemetry["frontier_cut_utc"] == canonical_utc(ts(seconds + 5))
    item.drain()


# ------------------------------------------- the state refuses a late-created trigger
def test_state_refuses_a_trigger_created_below_the_previous_closed_through(lane):
    """Defence in depth: a trigger that lands inside an already closed prefix fails closed.

    The trigger below sorts AFTER the closed maximum (so the old maximum-key check
    alone would accept it) but lies strictly below ``closed_through_utc``.
    """
    from m3m3.decision.shadow_decision_runtime_contract_v1 import (
        ShadowDecisionTriggerKindV1, ShadowDecisionTriggerV1,
    )

    item = lane(batch=10)
    bootstrap(item)  # triggers at t=10/11, closed through the boundary (t=12)
    state = item.bridge.state
    before = state.publication_frontier()
    assert before["max_evaluated_at_utc"] < before["closed_through_utc"]
    intruder = ShadowDecisionTriggerV1.create(
        chain="solana", network="mainnet", token_address=TOKENS[0],
        trigger_kind=ShadowDecisionTriggerKindV1.MARKET_SNAPSHOT,
        trigger_identity="b8:intruder",
        evaluated_at_utc=ts(11).replace("Z", ".500000Z"),
        durable_order=1, source_digest=canonical_digest({"b8": "intruder"}),
    )
    state.record_source(
        source_name="FUSED_SNAPSHOTS", source_row_id="b8-intruder",
        source_digest=canonical_digest({"b8": "intruder"}),
        source_event_at_utc=ts(12), available_at_utc=ts(11).replace("Z", ".500000Z"),
        metadata={}, triggers=(intruder,), risk_records=(),
    )
    with pytest.raises(DecisionIntakeBridgeStateErrorV1, match="chronology regressed"):
        state.close_publication_frontier(
            closed_through_utc=ts(20), producer_closed_at_utc=ts(20), closed_prefix=True,
        )
    assert state.publication_frontier()["generation"] == before["generation"]
