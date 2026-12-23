"""V6.6.3 bounded shadow endurance, health, and divergence tests."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from unittest.mock import patch

import pytest

from m3m3.campaign.wallet_rpc_endurance_v1 import (
    DIVERGENCE_SCHEMA, ENDURANCE_SCHEMA, FINAL_REPORT_SCHEMA,
    TELEMETRY_SCHEMA, EnduranceConfigurationError, EndurancePathsV1,
    HealthMonitorV1, WalletRpcEnduranceRunnerV1, assert_endurance_safe,
    compare_semantic_categories, main, parse_duration, select_wallets,
)
from m3m3.campaign.wallet_rpc_shadow_v1 import (
    CapturingReadOnlyRpcV1, ShadowExecutionProhibitedError,
    default_pipeline_config,
)
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import SolanaTokenDeltaV1
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaSignatureInfoV1
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcAdmissionInvariantError,
)
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import ReplayQuotePolicyV1
from m3m3.storage.wallet_rpc_shadow_evidence_v1 import (
    WalletRpcShadowEvidenceStoreV1,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
START = datetime(2026, 10, 11, 12, 0, tzinfo=timezone.utc)
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
ACCOUNT1 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
ACCOUNT2 = "SysvarRent111111111111111111111111111111111"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def info(number):
    return SolanaSignatureInfoV1(
        b58(number), number, None, None, 1_797_000_000 + number,
        "confirmed", None)


def _delta(index, account, mint, wallet, change):
    pre = 1000 if change >= 0 else 1000 - change
    return SolanaTokenDeltaV1(
        index, account, mint, wallet, wallet, pre, pre + change, change, 6,
        "INCREASE" if change > 0 else "DECREASE", "PERSISTING",
        "CONSISTENT")


def evidence(number, *, wallet=A, mint=MINT):
    base = parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier=f"fixture:endurance:{number}")
    return replace(
        base, signature=b58(number), slot=number,
        block_time_utc="2026-10-11T12:00:00.000000Z",
        token_deltas=(
            _delta(1, ACCOUNT1, mint, wallet, 50),
            _delta(2, ACCOUNT2, USDC, wallet, -40),
        ), outer_instructions=(), inner_instructions=())


class FakeRpc:
    def __init__(self, histories, evidence_by_signature=None):
        self.histories = {key: tuple(value) for key, value in histories.items()}
        self.evidence = evidence_by_signature or {}
        self.attempts = 0
        self.retries_performed = self.rate_limits = self.timeouts = 0

    def get_signatures_for_address(self, wallet, **config):
        self.attempts += 1
        rows = list(self.histories[wallet])
        before = config.get("before")
        if before is not None:
            matches = [index for index, item in enumerate(rows)
                       if item.signature == before]
            rows = [] if not matches else rows[matches[0] + 1:]
        until = config.get("until")
        if until is not None:
            matches = [index for index, item in enumerate(rows)
                       if item.signature == until]
            if matches:
                rows = rows[:matches[0]]
        return tuple(rows[:config["limit"]])

    def get_transaction(self, signature, **_config):
        self.attempts += 1
        return self.evidence[signature]


class FakeClock:
    def __init__(self):
        self.seconds = 0.0

    def now(self):
        return START + timedelta(seconds=self.seconds)

    def monotonic(self):
        return self.seconds

    def sleep(self, seconds):
        self.seconds += seconds


def policies():
    return (
        SolanaTradeDetectionPolicyV1.create(
            spl_mints=(USDC,), require_wallet_signer=False),
        ReplayQuotePolicyV1((USDC,), False, False),
    )


def make_runner(root, clock, *, wallets=(A,), provider=None, duration=8,
                interval=1, drain=0):
    live, replay = policies()
    provider = provider or FakeRpc(
        {A: (info(3), info(2))}, {b58(3): evidence(3)})
    # Root validation has dedicated tests in test_wallet_rpc_shadow_v1.  These
    # behavioural tests intentionally retain pytest-managed external storage.
    validator = lambda value: Path(value).resolve()
    with patch(
            "m3m3.campaign.wallet_rpc_endurance_v1.validate_shadow_root",
            side_effect=validator), patch(
            "m3m3.campaign.wallet_rpc_shadow_v1.validate_shadow_root",
            side_effect=validator):
        return WalletRpcEnduranceRunnerV1(
            shadow_root=root, wallets=wallets, provider=provider,
            quote_policy=live, replay_quote_policy=replay,
            duration_seconds=duration, cycle_interval_seconds=interval,
            drain_duration_seconds=drain,
            config=default_pipeline_config(), now=clock.now,
            monotonic=clock.monotonic, sleep=clock.sleep)


def base_categories():
    return {
        "activity": [], "trades": [], "transfers": [],
        "lineage": {"lineages": [], "wallets": [], "balances": []},
        "market_watches": {"watches": [], "triggers": [], "attempts": []},
        "obligations": [], "receipts": [], "generations": [],
        "cursors_watermarks": {
            "cursors": [], "watermarks": [], "streams": []},
    }


def health_snapshot(*, progress=0, backlog=1, errors=0, rate=0, timeout=0,
                    age=0, missing=0, size=100, rss=100, duration=1.0,
                    status="IDLE"):
    return {
        "signatures_hydrated": progress,
        "obligations": {"done": progress},
        "effects_by_type": {}, "generations": {},
        "backlog": {"backlog_total": backlog},
        "oldest_pending_age_seconds": age,
        "rpc": {"errors": errors, "rate_limits": rate, "timeouts": timeout},
        "evidence": {"evidence_missing": missing},
        "database_sizes_bytes": {"archive.sqlite3": size},
        "resources": {"rss_current_bytes": rss},
        "last_cycle_duration_seconds": duration,
        "runtime_status": status,
    }


@pytest.fixture(scope="module")
def completed_run(tmp_path_factory):
    root = tmp_path_factory.mktemp("endurance-complete") / "shadow"
    clock = FakeClock()
    runner = make_runner(root, clock)
    report = runner.run()
    return root, report, clock


@pytest.fixture(scope="module")
def restarted_run(tmp_path_factory):
    root = tmp_path_factory.mktemp("endurance-restart") / "shadow"
    clock = FakeClock()
    provider = FakeRpc(
        {A: (info(3), info(2))}, {b58(3): evidence(3)})
    first = make_runner(root, clock, provider=provider)

    def request_stop(seconds):
        clock.sleep(seconds)
        first.paths.stop_request.write_text("stop\n", encoding="utf-8")

    first.sleep = request_stop
    paused = first.run()
    with sqlite3.connect(root / "evidence/archive.sqlite3") as connection:
        evidence_before = connection.execute(
            "SELECT COUNT(*) FROM shadow_evidence_transaction_v1").fetchone()[0]
    with sqlite3.connect(root / "state/activity.sqlite3") as connection:
        activity_before = connection.execute(
            "SELECT COUNT(*) FROM wallet_activity_observation").fetchone()[0]
    first.paths.stop_request.unlink()
    second = make_runner(root, clock, provider=provider)
    report = second.run()
    return root, paused, report, evidence_before, activity_before


def test_duration_parser_and_auto_stop(completed_run):
    _, report, clock = completed_run
    assert parse_duration("2h") == 7200
    assert clock.seconds == pytest.approx(8)
    assert report["clean_shutdown"] is True


def test_max_wallets_limit(tmp_path):
    cohort = tmp_path / "wallets.txt"
    cohort.write_text("\n".join(b58(i, 32) for i in range(1, 7)), encoding="utf-8")
    assert len(select_wallets(wallet_file=cohort, max_wallets=5)) == 5


def test_deterministic_wallet_selection(tmp_path):
    cohort = tmp_path / "wallets.json"
    cohort.write_text(json.dumps([B, A, B]), encoding="utf-8")
    assert select_wallets(wallet_file=cohort, max_wallets=5) == tuple(sorted((A, B)))


def test_registry_selection_is_read_only_and_deterministic(tmp_path):
    registry = tmp_path / "registry.sqlite3"
    with sqlite3.connect(registry) as connection:
        connection.execute("""
            CREATE TABLE wallet_candidate(
                chain TEXT,wallet_address TEXT,enabled INTEGER,
                last_seen_at_utc TEXT)
        """)
        connection.executemany(
            "INSERT INTO wallet_candidate VALUES('solana:mainnet',?,1,?)",
            ((A, "2026-01-01T00:00:00Z"),
             (B, "2026-01-02T00:00:00Z")))
    before = registry.read_bytes()
    assert select_wallets(wallet_registry=registry, max_wallets=1) == (B,)
    assert registry.read_bytes() == before


def test_zero_wallet_behavior(tmp_path):
    cohort = tmp_path / "empty.txt"
    cohort.write_text("", encoding="utf-8")
    with pytest.raises(EnduranceConfigurationError, match="no eligible"):
        select_wallets(wallet_file=cohort)


def test_missing_rpc_configuration_fails_before_root_creation(
        tmp_path, monkeypatch):
    cohort = tmp_path / "wallets.txt"
    cohort.write_text(A + "\n", encoding="utf-8")
    root = tmp_path / "shadow"
    monkeypatch.delenv("M3M3_TEST_RPC_URL", raising=False)
    assert main([
        "run", "--shadow-root", str(root), "--wallet-file", str(cohort),
        "--duration", "1s", "--quote-native",
        "--rpc-url-env", "M3M3_TEST_RPC_URL",
    ]) == 2
    assert not root.exists()


def test_product_path_rejection():
    with pytest.raises(ValueError, match="productive|validated"):
        EndurancePathsV1.create(ROOT / "data/prospective/endurance")


def test_static_execution_tripwire_rejects_sensitive_property():
    class Unsafe(FakeRpc):
        @property
        def private_key(self):
            raise AssertionError("sensitive descriptor must never be evaluated")

        def sendTransaction(self):
            raise AssertionError("execution must never be called")

    with pytest.raises(ShadowExecutionProhibitedError):
        assert_endurance_safe(Unsafe({A: ()}))


def test_dynamic_execution_tripwire_rejects_camelcase(tmp_path):
    with WalletRpcShadowEvidenceStoreV1(
            tmp_path / "archive.sqlite3", wallets=(A,)) as archive:
        rpc = CapturingReadOnlyRpcV1(FakeRpc({A: ()}), archive)
        with pytest.raises(ShadowExecutionProhibitedError):
            rpc.sendTransaction(b"payload")


def test_telemetry_persistence(completed_run):
    root, report, _ = completed_run
    rows = [json.loads(line) for line in (
        root / "telemetry/snapshots.jsonl").read_text().splitlines()]
    assert rows and all(row["schema_version"] == TELEMETRY_SCHEMA for row in rows)
    assert rows[-1]["cycles_completed"] == report["cycles"]


def test_telemetry_continues_after_restart(restarted_run):
    root, _, report, _, _ = restarted_run
    rows = [json.loads(line) for line in (
        root / "telemetry/snapshots.jsonl").read_text().splitlines()]
    assert {row["session_number"] for row in rows} == {1, 2}
    assert rows[-1]["cycles_completed"] == report["cycles"]


def test_no_progress_warning():
    monitor = HealthMonitorV1(repeat_cycles=3)
    codes = ()
    for _ in range(3):
        codes = monitor.evaluate(health_snapshot())
    assert "NO_PROGRESS_REPEATED" in codes


def test_growing_backlog_warning():
    monitor = HealthMonitorV1(repeat_cycles=3)
    for value in (1, 2):
        monitor.evaluate(health_snapshot(backlog=value))
    assert "BACKLOG_GROWING" in monitor.evaluate(health_snapshot(backlog=3))


def test_rpc_failure_streak_warning():
    monitor = HealthMonitorV1(repeat_cycles=3)
    for value in (1, 2):
        monitor.evaluate(health_snapshot(errors=value))
    assert "RPC_FAILURE_STREAK" in monitor.evaluate(health_snapshot(errors=3))


def test_repeated_429_warning():
    monitor = HealthMonitorV1(repeat_cycles=3)
    for value in (1, 2):
        monitor.evaluate(health_snapshot(rate=value))
    assert "RPC_429_REPEATED" in monitor.evaluate(health_snapshot(rate=3))


def test_repeated_timeout_warning():
    monitor = HealthMonitorV1(repeat_cycles=3)
    for value in (1, 2):
        monitor.evaluate(health_snapshot(timeout=value))
    assert "RPC_TIMEOUT_REPEATED" in monitor.evaluate(health_snapshot(timeout=3))


def test_admission_throttle_and_pause_warnings_are_structured():
    monitor = HealthMonitorV1()
    throttled = health_snapshot() | {
        "admission": {"wallets_throttled": 1, "wallets_paused": 0}}
    paused = health_snapshot() | {
        "admission": {"wallets_throttled": 0, "wallets_paused": 1}}
    assert monitor.evaluate(throttled) == ("ADMISSION_THROTTLED",)
    assert monitor.evaluate(paused) == ("ADMISSION_PAUSED",)


def test_divergence_match():
    value = base_categories()
    report = compare_semantic_categories(value, value)
    assert report["schema_version"] == DIVERGENCE_SCHEMA
    assert report["global_result"] == "MATCH"


def test_divergence_diverged():
    left, right = base_categories(), base_categories()
    left["obligations"] = [{"obligation_id": "o1", "state": "DONE"}]
    right["obligations"] = [{"obligation_id": "o1", "state": "BLOCKED"}]
    report = compare_semantic_categories(left, right)
    assert report["global_result"] == "DIVERGED"
    assert report["categories"]["obligations"]["status"] == "DIVERGED"


def test_divergence_not_comparable():
    left, right = base_categories(), base_categories()
    left["activity"] = [{"observation_id": "a1"}]
    report = compare_semantic_categories(left, right, comparable=False)
    assert report["global_result"] == "INCOMPLETE"
    assert report["categories"]["activity"]["status"] == "NOT_COMPARABLE"


def test_divergence_missing_input():
    left, right = base_categories(), base_categories()
    left["activity"] = [{"observation_id": "a1"}]
    report = compare_semantic_categories(left, right, missing_input=True)
    assert report["global_result"] == "INCOMPLETE"
    assert report["categories"]["activity"]["status"] == "MISSING_INPUT"


def test_unrelated_missing_input_does_not_mask_durable_trade_divergence():
    left, right = base_categories(), base_categories()
    complete = b58(90)
    missing = b58(91)
    shared_stream = "stream-shared"
    left["obligations"] = right["obligations"] = [{
        "obligation_id": "missing-obligation", "signature": missing,
        "stream_id": shared_stream, "state": "RETRY_WAIT",
    }]
    right["trades"] = [{
        "event_id": "trade-complete", "signature": complete,
        "source_evidence_id": f"solana:mainnet:{complete}:90",
        "stream_id": shared_stream,
    }]

    report = compare_semantic_categories(
        left, right, missing_input=True, missing_signatures=(missing,))

    assert report["categories"]["trades"]["status"] == "DIVERGED"
    assert report["global_result"] == "DIVERGED_WITH_MISSING_INPUT"


def test_equal_categories_with_incomplete_source_are_not_global_match():
    value = base_categories()
    report = compare_semantic_categories(
        value, value, missing_input=True, comparable=False)
    assert report["global_result"] == "INCOMPLETE"


def test_changed_identities_detail():
    left, right = base_categories(), base_categories()
    left["generations"] = [{"generation_id": "g1", "state": "SEALED"}]
    right["generations"] = [{"generation_id": "g1", "state": "COMMITTED"}]
    detail = compare_semantic_categories(left, right)["categories"]["generations"]
    assert detail["identities_changed"] == ["generations:generation_id:g1"]
    assert detail["first_useful_difference"]["identity"].endswith("g1")


def test_reporter_uses_stable_identity_not_row_order():
    left, right = base_categories(), base_categories()
    rows = [
        {"generation_id": "g1", "obligation_id": "o1", "state": "DONE"},
        {"generation_id": "g1", "obligation_id": "o2", "state": "PENDING"},
    ]
    left["obligations"] = rows
    right["obligations"] = list(reversed(rows))

    detail = compare_semantic_categories(left, right)["categories"]["obligations"]

    assert detail["status"] == "MATCH"
    assert detail["shadow_digest"] == detail["replay_digest"]


def test_restart_same_root_preserves_logical_run(restarted_run):
    root, paused, report, _, _ = restarted_run
    assert paused["status"] == "PAUSED"
    assert paused["run_id"] == report["run_id"]
    start = json.loads((root / "process/start.json").read_text())
    assert start["run_id"] == report["run_id"]


def test_evidence_survives_restart(restarted_run):
    root, _, _, before, _ = restarted_run
    with sqlite3.connect(root / "evidence/archive.sqlite3") as connection:
        after = connection.execute(
            "SELECT COUNT(*) FROM shadow_evidence_transaction_v1").fetchone()[0]
    assert before == after == 1


def test_no_duplicate_effects_after_restart(restarted_run):
    root, _, _, _, activity_before = restarted_run
    with sqlite3.connect(root / "state/activity.sqlite3") as connection:
        activity_after = connection.execute(
            "SELECT COUNT(*) FROM wallet_activity_observation").fetchone()[0]
    assert activity_before == activity_after == 1


def test_final_report(completed_run):
    root, report, _ = completed_run
    persisted = json.loads((root / "reports/final-report.json").read_text())
    assert persisted == report
    assert report["schema_version"] == FINAL_REPORT_SCHEMA
    assert report["clean_shutdown"] is True


def test_pid_metadata(completed_run):
    root, _, _ = completed_run
    value = json.loads((root / "process/pid.json").read_text())
    assert value["status"] == "STOPPED" and value["pid"] > 0


def test_start_metadata_has_no_secret_endpoint(completed_run):
    root, _, _ = completed_run
    value = json.loads((root / "process/start.json").read_text())
    assert value["schema_version"] == ENDURANCE_SCHEMA
    assert value["execution_enabled"] is False
    assert "endpoint" not in json.dumps(value).lower()


def test_expected_stop_metadata(completed_run):
    root, report, _ = completed_run
    value = json.loads((root / "process/expected-stop.json").read_text())
    assert value["expected_finish_at_utc"] == report["expected_finish_at_utc"]
    assert value["planned_duration_seconds"] == 8


def test_graceful_shutdown_metadata(completed_run):
    root, report, _ = completed_run
    sessions = [json.loads(line) for line in (
        root / "process/sessions.jsonl").read_text().splitlines()]
    assert sessions[-1]["event"] == "SESSION_STOPPED"
    assert sessions[-1]["clean_shutdown"] is report["clean_shutdown"] is True


def test_no_orphan_writer_lock(completed_run):
    root, _, _ = completed_run
    assert not (root / "state/campaign-state.json.writer.lock").exists()


@pytest.fixture(scope="module")
def multi_wallet_run(tmp_path_factory):
    root = tmp_path_factory.mktemp("endurance-multi") / "shadow"
    clock = FakeClock()
    provider = FakeRpc(
        {A: (info(3), info(2)), B: (info(13), info(12))},
        {b58(3): evidence(3, wallet=A),
         b58(13): evidence(13, wallet=B, mint=b58(9, 32))})
    runner = make_runner(
        root, clock, wallets=(B, A), provider=provider, duration=8)
    report = runner.run()
    return root, report


def test_multi_wallet_isolation(multi_wallet_run):
    root, report = multi_wallet_run
    assert report["wallet_count"] == 2
    with sqlite3.connect(root / "evidence/archive.sqlite3") as connection:
        rows = connection.execute("""
            SELECT wallet_address,COUNT(*)
              FROM shadow_evidence_wallet_signature_v1 GROUP BY wallet_address
        """).fetchall()
    assert dict(rows) == {A: 2, B: 2}
    with sqlite3.connect(root / "state/wallet-rpc-work.sqlite3") as connection:
        streams = dict(connection.execute("""
            SELECT wallet_address,COUNT(*)
              FROM wallet_rpc_discovery_stream_v1 GROUP BY wallet_address
        """))
        generations = dict(connection.execute("""
            SELECT stream.wallet_address,COUNT(*)
              FROM wallet_rpc_generation_v1 generation
              JOIN wallet_rpc_discovery_stream_v1 stream
                ON stream.stream_id=generation.stream_id
          GROUP BY stream.wallet_address
        """))
        obligations = dict(connection.execute("""
            SELECT wallet_address,COUNT(*)
              FROM wallet_rpc_obligation_v1 GROUP BY wallet_address
        """))
    assert set(streams) == set(generations) == set(obligations) == {A, B}
    assert all(value > 0 for value in (*streams.values(), *generations.values(),
                                      *obligations.values()))
    with sqlite3.connect(root / "state/lineage.sqlite3") as connection:
        assert connection.execute(
            "SELECT COUNT(*) FROM live_token_lineage").fetchone()[0] == 2
    with sqlite3.connect(root / "state/market-watches.sqlite3") as connection:
        assert connection.execute(
            "SELECT COUNT(*) FROM targeted_market_watch").fetchone()[0] == 2


def test_basic_wallet_fairness(multi_wallet_run):
    _, report = multi_wallet_run
    counts = report["signatures"]["per_wallet"]
    assert counts[A]["discovered"] == counts[B]["discovered"] == 1
    assert counts[A]["hydrated"] == counts[B]["hydrated"] == 1


def test_replay_checkpoint_export(completed_run):
    root, _, _ = completed_run
    assert (root / "replay/checkpoints/first-bundle.json").is_file()
    assert (root / "divergence/checkpoints/first.json").is_file()
    assert (root / "replay/checkpoints/midpoint-replay-report.json").is_file()


def test_final_shadow_replay_roundtrip(completed_run):
    root, report, _ = completed_run
    divergence = json.loads((root / "divergence/final.json").read_text())
    assert divergence["global_result"] == "MATCH"
    assert set(divergence["categories"]) == set(base_categories())
    assert set(report["divergence_by_category"].values()) == {"MATCH"}


def test_process_auto_stop_is_not_an_infinite_default(completed_run):
    root, report, clock = completed_run
    assert clock.seconds == 8
    assert json.loads((root / "process/pid.json").read_text())["status"] == "STOPPED"
    assert report["actual_duration_seconds"] == pytest.approx(8)


def test_execution_enabled_is_always_false(completed_run):
    root, report, _ = completed_run
    telemetry = [json.loads(line) for line in (
        root / "telemetry/snapshots.jsonl").read_text().splitlines()]
    assert report["execution_enabled"] is False
    assert all(item["execution_enabled"] is False for item in telemetry)


def test_old_pending_and_missing_evidence_warnings():
    codes = HealthMonitorV1(oldest_pending_seconds=5).evaluate(
        health_snapshot(age=5, missing=1))
    assert {"OLDEST_PENDING_ELEVATED", "EVIDENCE_MISSING"} <= set(codes)


def test_database_and_evidence_growth_warnings():
    monitor = HealthMonitorV1(growth_warning_bytes=10)
    monitor.evaluate(health_snapshot(size=100))
    codes = monitor.evaluate(health_snapshot(size=111))
    assert {"DATABASE_GROWTH_ANOMALOUS",
            "EVIDENCE_ARCHIVE_GROWTH_ANOMALOUS"} <= set(codes)


def test_snapshot_amplification_warning():
    snapshot = health_snapshot()
    snapshot["evidence"]["snapshot_amplification_ratio"] = 20.0
    assert "SNAPSHOT_AMPLIFICATION_HIGH" in HealthMonitorV1().evaluate(
        snapshot)


def test_snapshot_chain_length_and_verify_latency_warnings():
    snapshot = health_snapshot()
    snapshot["evidence"].update({
        "max_delta_chain_length": 64,
        "verify_ms": 500.0,
    })
    codes = HealthMonitorV1().evaluate(snapshot)
    assert {"SNAPSHOT_CHAIN_LONG", "SNAPSHOT_VERIFY_SLOW"} <= set(codes)


def test_bounded_drain_records_backlog_and_opens_no_new_generation(tmp_path):
    clock = FakeClock()
    provider = FakeRpc({A: (info(3), info(2))}, {})
    runner = make_runner(
        tmp_path / "shadow", clock, provider=provider,
        duration=1, interval=1, drain=2)
    runner._checkpoint = lambda *_args, **_kwargs: {
        "replay_status": "INCOMPLETE", "global_result": "INCOMPLETE",
        "categories": {},
    }

    report = runner.run()

    assert clock.seconds == pytest.approx(3)
    assert report["drain"] == {
        "drain_started_at": "2026-10-11T12:00:01.000000Z",
        "drain_finished_at": "2026-10-11T12:00:03.000000Z",
        "drain_duration_seconds": 2.0,
        "pending_before": 0,
        "pending_after": 0,
        "retry_wait_before": 2,
        "retry_wait_after": 2,
        "evidence_missing_before": 1,
        "evidence_missing_after": 1,
        "drain_stop_reason": "GRACE_EXPIRED",
    }
    with sqlite3.connect(
            tmp_path / "shadow/state/wallet-rpc-work.sqlite3") as connection:
        assert connection.execute(
            "SELECT MAX(generation_number) FROM wallet_rpc_generation_v1"
        ).fetchone()[0] == 1


def test_process_unhealthy_warning():
    assert "PROCESS_UNHEALTHY" in HealthMonitorV1().evaluate(
        health_snapshot(status="ERROR"))


def test_resource_growth_and_cycle_degradation_warnings():
    monitor = HealthMonitorV1(repeat_cycles=3, growth_warning_bytes=10)
    monitor.evaluate(health_snapshot(rss=100, duration=1.0))
    monitor.evaluate(health_snapshot(rss=106, duration=1.5))
    codes = monitor.evaluate(health_snapshot(rss=111, duration=2.1))
    assert {"RSS_GROWTH_ANOMALOUS",
            "CYCLE_DURATION_DEGRADING"} <= set(codes)


def test_persistent_warning_is_rate_limited_without_hiding_condition():
    monitor = HealthMonitorV1(warning_cooldown_cycles=4)
    emitted = [monitor.evaluate(health_snapshot(missing=1)) for _ in range(5)]
    assert "EVIDENCE_MISSING" in emitted[0]
    assert all("EVIDENCE_MISSING" not in codes for codes in emitted[1:4])
    assert "EVIDENCE_MISSING" in emitted[4]


def test_midpoint_checkpoint_value_error_is_recoverable_and_duration_holds(
        tmp_path):
    clock = FakeClock()
    runner = make_runner(
        tmp_path / "shadow", clock, duration=7200, interval=1800)
    original = runner._checkpoint
    calls = []

    def checkpoint(name, **kwargs):
        calls.append(name)
        if name == "midpoint":
            raise ValueError("replay boundary cannot be newer than history")
        return original(name, **kwargs)

    runner._checkpoint = checkpoint
    report = runner.run()
    assert clock.seconds == pytest.approx(7200)
    assert report["clean_shutdown"] is True
    assert "final" in calls
    failure = json.loads(
        runner._checkpoint_failure_path("midpoint").read_text())
    assert failure["recoverable"] is True
    assert failure["error"] == {
        "type": "ValueError",
        "stage": "MIDPOINT_CHECKPOINT",
        "message": "replay boundary cannot be newer than history",
    }
    telemetry = [json.loads(line) for line in
                 runner.paths.telemetry.read_text().splitlines()]
    assert telemetry[-1]["checkpoint_failures"] == [failure]


def test_impossible_admission_limit_is_fatal_without_cycle_error_storm(
        tmp_path):
    clock = FakeClock()
    runner = make_runner(
        tmp_path / "shadow", clock, duration=100, interval=1)
    calls = 0

    def fail_cycle():
        nonlocal calls
        calls += 1
        raise WalletRpcAdmissionInvariantError(
            "discovery admission produced an invalid provider page limit")

    runner.runtime.cycle = fail_cycle
    with pytest.raises(
            WalletRpcAdmissionInvariantError,
            match="invalid provider page limit"):
        runner.run()

    report = json.loads(runner.paths.final_report.read_text())
    assert calls == 1
    assert report["clean_shutdown"] is False
    assert report["errors"] == [{
        "type": "WalletRpcAdmissionInvariantError",
        "stage": "LIVE_CYCLE",
        "message": (
            "discovery admission produced an invalid provider page limit"),
    }]


def test_finalization_failure_reports_exact_stage_and_error(tmp_path):
    clock = FakeClock()
    runner = make_runner(tmp_path / "shadow", clock, duration=1, interval=1)

    def fail_export(_path):
        raise ValueError("fixture final export failed")

    runner.runtime.export_replay = fail_export
    with pytest.raises(ValueError, match="fixture final export failed"):
        runner.run()
    report = json.loads(runner.paths.final_report.read_text())
    assert report["clean_shutdown"] is False
    assert report["errors"][-1] == {
        "type": "ValueError",
        "stage": "FINAL_BUNDLE_EXPORT",
        "message": "fixture final export failed",
    }


def test_stale_writer_lock_warning_is_persisted(tmp_path):
    root = tmp_path / "shadow"
    lock = root / "state/campaign-state.json.writer.lock"
    lock.parent.mkdir(parents=True)
    lock.write_text("stale", encoding="utf-8")
    clock = FakeClock()
    runner = make_runner(root, clock)
    try:
        warnings = [json.loads(line) for line in
                    runner.paths.warnings.read_text().splitlines()]
        assert warnings[-1]["code"] == "STALE_WRITER_LOCK"
    finally:
        runner.runtime.close()


def test_process_files_have_predictable_paths(completed_run):
    root, _, _ = completed_run
    for relative in (
            "stdout.log", "stderr.log", "telemetry/snapshots.jsonl",
            "telemetry/health-warnings.jsonl", "replay/final-bundle.json",
            "divergence/final.json", "reports/final-report.json"):
        assert (root / relative).exists()
