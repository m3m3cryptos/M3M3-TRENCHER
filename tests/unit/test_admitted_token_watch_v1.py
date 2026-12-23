from contextlib import closing
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import http.client
from http.server import BaseHTTPRequestHandler
import json
import sqlite3

import pytest

from m3m3.decision.prospective_evidence_contract_v1 import ProspectiveCapturePolicyV1
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.market_watch.admitted_v1 import (
    COINGECKO_DEMO_PROVIDER, FIXTURE_PROVIDER, AdmittedTokenWatchPolicyV1, AdmittedWatchRateLimitedV1,
    WatchedPriceV1, WatchedTokenV1,
)
from m3m3.market_watch.admitted_runner_v1 import AdmittedTokenWatchV1
from m3m3.market_watch.coingecko_v1 import CoinGeckoDemoPriceProviderV1
from m3m3.storage.admitted_watch_price_v1 import AdmittedWatchPriceReaderV1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureStateStoreV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from tests.unit.test_prospective_evidence_capture_v1 import _at, _content


def test_frozen_fixture_budget_and_windows():
    policy = AdmittedTokenWatchPolicyV1(60, 10, 8, 3, 100, 60)
    assert policy.watcher_requests_per_minute == 5
    assert (policy.primary_window_seconds, policy.diagnostic_window_seconds) == (60, 120)
    assert AdmittedTokenWatchPolicyV1(**policy.to_dict()) == policy
    for change in (
        {"batch_size": 11}, {"shared_requests_per_minute": 11},
        {"discovery_reserved_per_minute": 9}, {"provider": "gecko"},
        {"cadence_seconds": True}, {"max_requests_total": 0},
    ):
        with pytest.raises(ValueError):
            replace(policy, **change)


def test_price_requires_canonical_address_source_time_and_decimal():
    token = WatchedTokenV1("robinhood", "mainnet", "0x" + "a" * 40)
    price = WatchedPriceV1(token, "2026-11-22T12:00:00+01:00", Decimal("1.21"), "a" * 64)
    assert price.source_observed_at_utc == "2026-11-22T11:00:00.000000Z"
    for identity in (
        ("solana", "mainnet", token.address), ("robinhood", "testnet", token.address),
        ("robinhood", "mainnet", "TOKEN"), ("robinhood", "mainnet", token.address.upper()),
    ):
        with pytest.raises(ValueError):
            WatchedTokenV1(*identity)
    for change in (
        {"token": None}, {"source_observed_at_utc": None}, {"price_usd": 1.21},
        {"price_usd": Decimal("NaN")}, {"source_digest": "missing"},
    ):
        with pytest.raises(ValueError):
            replace(price, **change)


def _address(index):
    return f"0x{index:040x}"


def _queue(root, count=1, *, offsets=(), closed=(), invalid=(), chain="robinhood"):
    path = root / "capture.sqlite3"
    policy = ProspectiveCapturePolicyV1(horizons_seconds=(300,))
    with closing(ProspectiveCaptureStateStoreV1(path, run_id="fixture", policy=policy)) as state, \
            ShadowDecisionLedgerStoreV1(root / "ledger.sqlite3") as ledger:
        for index in range(count):
            offset = offsets[index] if offsets else 0
            address = _address(index + 1) if chain == "robinhood" else "1" * 31 + "23456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"[index]
            entry = ledger.append(_content(index, token="MISSING" if index in invalid else address,
                                           offset=offset, chain=chain), created_at_utc=_at(offset))
            state.discover_entry(entry, policy=policy, now_utc=_at(offset))
        with state._connection:
            state._connection.executemany(
                "UPDATE prospective_capture_task_v1 SET state='OUTCOME_RECORDED' WHERE ledger_sequence=?",
                ((index + 1,) for index in closed),
            )
    return {chain: path}


class FixtureProvider:
    provider_id = FIXTURE_PROVIDER

    def __init__(self, clock):
        self.clock = clock
        self.calls = []
        self.response = self.prices

    def prices(self, tokens):
        return tuple(WatchedPriceV1(token, self.clock[0], Decimal("1"), "a" * 64) for token in tokens)

    def fetch_prices(self, *, tokens):
        self.calls.append(tokens)
        return self.response(tokens)


def _watch(db, queues, clock, provider, *, policy=None, queue_limit=10_000):
    return AdmittedTokenWatchV1(
        db, queues, policy=policy or AdmittedTokenWatchPolicyV1(60, 10, 10, 2, 100, 30),
        queue_limit=queue_limit, provider=provider, clock=lambda: clock[0], acquisition_open=lambda: True,
    )


def test_demo_batches_both_chains_and_preserves_evidence_provider_after_restart(tmp_path):
    queues = _queue(tmp_path / "evm", 31) | _queue(tmp_path / "sol", 31, chain="solana")
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    provider.provider_id = COINGECKO_DEMO_PROVIDER
    policy = AdmittedTokenWatchPolicyV1(60, 30, 2, 0, 4, 60, provider=COINGECKO_DEMO_PROVIDER)
    path = tmp_path / "watch.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        watch = _watch(db, queues, clock, provider, policy=policy)
        first = watch.cycle()
        assert first["requests_reserved_total"] == 2
        assert first["covered_horizons_60s"] == 60
        assert first["outstanding_tokens"] == 2
        assert [(len(batch), {token.chain for token in batch}) for batch in provider.calls] == [
            (30, {"robinhood"}), (30, {"solana"}),
        ]
    with closing(sqlite3.connect(path)) as db:
        watch = _watch(db, queues, clock, provider, policy=policy)
        clock[0] = _at(359)
        assert watch.cycle()["selection_blocked_by"] == "PACING"
        clock[0] = _at(360)
        followup = watch.cycle()
        assert followup["covered_horizons_60s"] == 62
        assert followup["requests_reserved_total"] == 4
        assert [(batch[0].chain, len(batch)) for batch in provider.calls[2:]] == [("robinhood", 1), ("solana", 1)]
        with pytest.raises(ValueError, match="PROVIDER_IDENTITY_MISMATCH"):
            _watch(db, queues, clock, FixtureProvider(clock))
    with AdmittedWatchPriceReaderV1(path) as reader:
        point = reader.first_at_or_after(
            chain="robinhood", network="mainnet", token_address=_address(1),
            at_utc=_at(300), tolerance_seconds=120, available_through_utc=_at(360),
        )
        assert point.source_version == COINGECKO_DEMO_PROVIDER


def test_demo_trade_identity_survives_repeated_reads_and_equal_price(tmp_path):
    from types import SimpleNamespace

    from m3m3.market_watch.coingecko_v1 import _decode_prices

    clock = [_at(315)]
    token = WatchedTokenV1("robinhood", "mainnet", _address(1))
    trade = [300]
    provider = FixtureProvider(clock)
    provider.provider_id = COINGECKO_DEMO_PROVIDER

    def prices(tokens):
        body = {"data": {"type": "simple_token_price", "attributes": {
            "token_prices": {token.address: "1"},
            "last_trade_timestamp": {token.address: int(parse_utc(_at(trade[0])).timestamp())},
        }}}
        return _decode_prices(json.dumps(body).encode(), tokens)

    provider.response = prices
    policy = AdmittedTokenWatchPolicyV1(60, 30, 2, 0, 5, 60, provider=COINGECKO_DEMO_PROVIDER)
    path = tmp_path / "watch.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        watch = _watch(db, {}, clock, provider, policy=policy)
        groups = {token: [SimpleNamespace(task_id="task", target_at=_at(300))]}
        for now, observed in ((315, 300), (330, 300), (350, 340)):
            clock[0], trade[0] = _at(now), observed
            watch._fetch((token,), {token: clock[0]}, groups, started=clock[0])
        assert db.execute("SELECT observed_at,available_at,request_id FROM admitted_watch_price_v1 ORDER BY observed_at").fetchall() == [
            (_at(300), _at(315), 1), (_at(340), _at(350), 3),
        ]
    with AdmittedWatchPriceReaderV1(path) as reader:
        window = dict(chain=token.chain, network=token.network, token_address=token.address,
                      at_utc=_at(300), tolerance_seconds=0)
        assert reader.first_at_or_after(**window, available_through_utc=_at(314)) is None
        first = reader.first_at_or_after(**window, available_through_utc=_at(350))
        second = reader.first_at_or_after(**{**window, "at_utc": _at(340)}, available_through_utc=_at(350))
        assert first.evidence_id != second.evidence_id
        assert first.price_usd == second.price_usd == 1


def test_demo_rate_limit_gates_the_other_chain_in_the_same_cycle(tmp_path):
    queues = _queue(tmp_path / "evm") | _queue(tmp_path / "sol", chain="solana")
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    provider.provider_id = COINGECKO_DEMO_PROVIDER
    policy = AdmittedTokenWatchPolicyV1(60, 30, 2, 0, 3, 60, provider=COINGECKO_DEMO_PROVIDER)

    def rate_limited(_tokens):
        raise AdmittedWatchRateLimitedV1(65)

    provider.response = rate_limited
    with closing(sqlite3.connect(tmp_path / "watch.sqlite3")) as db:
        watch = _watch(db, queues, clock, provider, policy=policy)
        first = watch.cycle()
        assert first["requests_reserved_total"] == 1 and first["selection_blocked_by"] == "COOLDOWN"
        assert first["retry_not_before_utc"] == _at(365)
        clock[0] = _at(364)
        assert watch.cycle()["requested_tokens"] == 0
        provider.response = provider.prices
        clock[0] = _at(365)
        assert watch.cycle()["requests_reserved_total"] == 3


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("failure", ["status-line", "chunk", "content-length", "utf8"])
def test_demo_transport_failure_records_failed_and_recovers(tmp_path, loopback_http_server, scheme, failure):
    clock = [_at(300)]
    address = _address(1)

    class Peer(BaseHTTPRequestHandler):
        def do_GET(self):
            if clock[0] == _at(300) and failure == "status-line":
                self.wfile.write(b"HTTP/1.")
                return
            body = json.dumps({"data": {"type": "simple_token_price", "attributes": {
                "token_prices": {address: "1"},
                "last_trade_timestamp": {address: int(parse_utc(clock[0]).timestamp())},
            }}}).encode()
            self.send_response_only(200)
            if clock[0] == _at(300) and failure == "chunk":
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                self.wfile.write(f"{len(body) + 10:x}\r\n".encode() + body)
                return
            if clock[0] == _at(300) and failure == "utf8":
                body = b'"\xe2\x82'
            missing = 10 if clock[0] == _at(300) and failure == "content-length" else 0
            self.send_header("Content-Length", str(len(body) + missing))
            self.end_headers()
            self.wfile.write(body)

    queues = _queue(tmp_path)
    policy = AdmittedTokenWatchPolicyV1(60, 30, 2, 0, 4, 60, provider=COINGECKO_DEMO_PROVIDER)
    with loopback_http_server(scheme, Peer) as server, closing(sqlite3.connect(tmp_path / "watch.db")) as db:
        connection = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
        provider = CoinGeckoDemoPriceProviderV1("CG-fixture", connection_factory=lambda _host, *, timeout:
                                               connection("127.0.0.1", server.server_port, timeout=timeout))
        watch = _watch(db, queues, clock, provider, policy=policy)
        first = watch.cycle()
        assert first["last_request"]["status"] == "FAILED"
        assert first["covered_horizons_60s"] == 0
        clock[0] = _at(360)
        recovered = watch.cycle()
        assert recovered["covered_horizons_60s"] == 1


def test_full_discovery_reservation_leaves_work_unserved(tmp_path):
    queues = _queue(tmp_path)
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    with closing(sqlite3.connect(tmp_path / "watch.sqlite3")) as db:
        report = _watch(db, queues, clock, provider, policy=AdmittedTokenWatchPolicyV1(60, 10, 8, 8, 100, 30)).cycle()
    assert report["selection_blocked_by"] == "DISCOVERY_RESERVATION"
    assert (report["budget_unserved_tokens"], report["budget_unserved_horizons"]) == (1, 1)
    assert report["requests_reserved_total"] == 0 and provider.calls == []


def test_only_pending_time_eligible_tasks_and_matching_identity_are_requested(tmp_path):
    queues = _queue(tmp_path, 5, offsets=(-150, 0, 4, 0, 0), closed=(1,), invalid=(3,))
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    with closing(sqlite3.connect(tmp_path / "watch.sqlite3")) as db:
        watch = _watch(db, queues, clock, provider)
        provider.response = lambda tokens: (
            WatchedPriceV1(replace(tokens[0], address=_address(999)), clock[0], Decimal("1"), "a" * 64),
        )
        report = watch.cycle()
        assert [[token.address for token in batch] for batch in provider.calls] == [[_address(5)]]
        assert report["invalid_identity_horizons"] == 1
        assert report["last_request"]["details"]["invalid_rows"] == 1
        assert report["last_request"]["details"]["tokens"][0]["status"] == "MISSING"
        assert report["covered_horizons_120s"] == 0
        assert db.execute("SELECT COUNT(*) FROM admitted_watch_price_v1").fetchone() == (0,)


def test_stale_cached_future_and_missing_prices_remain_unserved(tmp_path):
    queues = _queue(tmp_path)
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    with closing(sqlite3.connect(tmp_path / "watch.sqlite3")) as db:
        watch = _watch(db, queues, clock, provider, policy=AdmittedTokenWatchPolicyV1(10, 1, 10, 2, 4, 30))
        for now, source, expected in (
            (300, _at(299), "STALE"), (310, _at(311), "FUTURE_SOURCE_TIME"), (320, None, "MISSING"),
        ):
            clock[0] = _at(now)
            provider.response = lambda tokens: (() if source is None else (
                WatchedPriceV1(tokens[0], source, Decimal("1"), "a" * 64),
            ))
            result = watch.cycle()
            receipt = result["last_request"]["details"]["tokens"][0]
            assert receipt["status"] == expected
            assert receipt.get("observed_at_utc") == source
            assert receipt.get("provider_delay_seconds") == (1 if expected == "STALE" else None)
            assert result["outstanding_horizons"] == 1
            assert result["covered_horizons_120s"] == 0
        assert db.execute("SELECT COUNT(*) FROM admitted_watch_price_v1").fetchone() == (0,)


@pytest.mark.parametrize(("finish_seconds", "microseconds", "primary", "diagnostic"), [
    (60, -1, 1, 1), (60, 0, 1, 1), (60, 1, 0, 1),
    (120, -1, 0, 1), (120, 0, 0, 1), (120, 1, 0, 0),
])
def test_reports_exact_source_and_availability_around_windows(
    tmp_path, finish_seconds, microseconds, primary, diagnostic,
):
    queues = _queue(tmp_path)
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    source_time = _at(302)
    finish = canonical_utc((parse_utc(_at(300 + finish_seconds)) + timedelta(microseconds=microseconds)).isoformat())
    path = tmp_path / "watch.sqlite3"

    def response(tokens):
        clock[0] = finish
        return (WatchedPriceV1(tokens[0], source_time, Decimal("1.23"), "a" * 64),)

    provider.response = response
    with closing(sqlite3.connect(path)) as db:
        report = _watch(db, queues, clock, provider).cycle()
    assert report["covered_horizons_60s"] == primary
    assert report["covered_horizons_120s"] == diagnostic
    receipt = report["last_request"]["details"]["tokens"][0]
    assert receipt["provider_delay_seconds"] == finish_seconds - 2 + microseconds / 1_000_000
    with AdmittedWatchPriceReaderV1(path) as reader:
        query = dict(chain="robinhood", network="mainnet", token_address=_address(1), at_utc=_at(300))
        assert reader.first_at_or_after(**query, available_through_utc=_at(303), tolerance_seconds=120) is None
        for window in (60, 120):
            point = reader.first_at_or_after(**query, available_through_utc=finish, tolerance_seconds=window)
            assert (point is not None) == bool(diagnostic)
            if point:
                assert point.observed_at_utc == source_time and point.price_usd == Decimal("1.23")


def test_429_crash_and_restart_keep_shared_budget_and_do_not_repeat_covered_horizons(tmp_path):
    queues = _queue(tmp_path, 3)
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    path = tmp_path / "watch.sqlite3"
    policy = AdmittedTokenWatchPolicyV1(60, 1, 10, 4, 3, 30)

    def limited(tokens):
        raise AdmittedWatchRateLimitedV1(45)

    def crash(tokens):
        raise SystemExit(77)

    with closing(sqlite3.connect(path)) as db:
        watch = _watch(db, queues, clock, provider, policy=policy)
        provider.response = limited
        result = watch.cycle()
        assert result["last_429_at_utc"] == _at(300) and result["retry_not_before_utc"] == _at(345)
        clock[0] = _at(344)
        assert watch.cycle()["selection_blocked_by"] == "COOLDOWN"
        clock[0] = _at(345)
        provider.response = crash
        with pytest.raises(SystemExit):
            watch.cycle()
    with closing(sqlite3.connect(path)) as db:
        watch = _watch(db, queues, clock, provider, policy=policy)
        assert watch.cycle()["last_request"]["status"] == "INTERRUPTED"
        clock[0] = _at(374)
        assert watch.cycle()["selection_blocked_by"] == "COOLDOWN"
        clock[0] = _at(375)
        provider.response = provider.prices
        result = watch.cycle()
        assert result["last_429_at_utc"] == _at(300)
        assert result["requests_reserved_total"] == 3 and result["covered_horizons_120s"] == 1
        clock[0] = _at(400)
        result = watch.cycle()
        assert result["selection_blocked_by"] == "TOTAL_REQUEST_LIMIT"
        assert result["horizons_covered_awaiting_capture"] == 1
        assert result["budget_unserved_tokens"] == 2
        assert [batch[0].address for batch in provider.calls] == [_address(1), _address(2), _address(3)]
        assert db.execute("SELECT COUNT(*) FROM admitted_watch_price_v1").fetchone() == (1,)


@pytest.mark.parametrize(("count", "covered"), [(20, 20), (180, 110)])
def test_sustainable_and_saturated_load_with_bounded_indexed_work(tmp_path, monkeypatch, count, covered):
    historical = 2000
    queues = _queue(tmp_path, count + historical, closed=range(count, count + historical))
    clock = [_at(300)]
    provider = FixtureProvider(clock)
    connects = sqlite3.connect
    queue_steps = []

    def count_queue_work(*args, **kwargs):
        db = connects(*args, **kwargs)
        db.set_progress_handler(lambda: queue_steps.append(1) and 0, 100)
        return db

    with closing(connects(tmp_path / "watch.sqlite3")) as db:
        monkeypatch.setattr(sqlite3, "connect", count_queue_work)
        watch = _watch(db, queues, clock, provider, queue_limit=count,
                       policy=AdmittedTokenWatchPolicyV1(60, 10, 10, 5, 100, 30))
        initial = watch.cycle()
        assert initial["budget_unserved_tokens"] == count - 10
        for second in range(1, 122):
            clock[0] = _at(300 + second)
            report = watch.cycle()
            if second == 120:
                assert report["outstanding_tokens"] == max(0, count - covered)
                assert report["budget_unserved_tokens"] == max(0, count - covered)
        assert report["covered_horizons_120s"] == covered
        assert report["outstanding_horizons"] == 0 and not report["selection_truncated_chains"]
        calls = [token.address for batch in provider.calls for token in batch]
        assert calls == [_address(index + 1) for index in range(covered)]
        assert len(queue_steps) < count * 20 + 150
