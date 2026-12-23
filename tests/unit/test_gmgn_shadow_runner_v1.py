from __future__ import annotations

import json
from pathlib import Path

from m3m3.ingestion.gmgn.shadow_runner_v1 import (
    failure_backoff_seconds,
    is_rate_limited,
    rate_limit_wait_seconds,
    run_forever,
    run_shadow_cycle,
)
from m3m3.storage.shadow_v1 import open_shadow_v1, summarize_shadow_campaign


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


class DiscoveryClient:
    def __init__(self, payloads):
        self.payloads = payloads
        self.calls = []

    def run(self, args):
        chain = args[args.index("--chain") + 1]
        self.calls.append(chain)
        return type("Response", (), {"returncode": 0, "stderr": "", "payload": self.payloads[chain]})()


class FailingSolDiscoveryClient(DiscoveryClient):
    def run(self, args):
        chain = args[args.index("--chain") + 1]
        self.calls.append(chain)
        if chain == "sol":
            return type("Response", (), {"returncode": 429, "stderr": "rate limit (~22s remaining)", "payload": {}})()
        return type("Response", (), {"returncode": 0, "stderr": "", "payload": self.payloads[chain]})()


def _discovery_token(name: str):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def test_shadow_cycle_collects_both_chains_without_legacy_storage(tmp_path):
    sol = _discovery_token("gmgn_v1_sol_discovery.json")
    robinhood = _discovery_token("gmgn_v1_robinhood_adapter.json")["normalized"]
    robinhood = {
        "chain": robinhood["identity"]["chain"],
        "address": robinhood["identity"]["address"],
        "liquidity": 10,
        "holder_count": 2,
        "volume_24h": 50,
        "volume_1h": 5,
        "buys_24h": 3,
        "sells_24h": 1,
        "swaps_24h": 4,
        "price": 0.01,
        "market_cap": 1000,
    }
    client = DiscoveryClient({
        "sol": {"new_creation": [sol]},
        "robinhood": {"new_creation": [robinhood]},
    })
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        result = run_shadow_cycle(connection, client=client, request_delay_seconds=0)
        summary = summarize_shadow_campaign(connection)
    finally:
        connection.close()
    assert client.calls == ["sol", "robinhood"]
    assert result.persisted == 2
    assert result.errors == 0
    assert summary["total_observations"] == 2
    assert set(summary["by_chain"]) == {"sol", "robinhood"}


def test_backoff_uses_existing_bounded_policy_and_rate_hints():
    assert is_rate_limited("HTTP 429 RATE LIMIT")
    assert rate_limit_wait_seconds("resets at 12:00 (~22s remaining)") == 27
    assert rate_limit_wait_seconds("no reset hint") == 60
    assert failure_backoff_seconds(1) == 60
    assert failure_backoff_seconds(2) == 120
    assert failure_backoff_seconds(20) == 3600


def test_shadow_cycle_enforces_limit_across_provider_categories(tmp_path):
    sol = _discovery_token("gmgn_v1_sol_discovery.json")
    client = DiscoveryClient({
        "sol": {"new_creation": [sol, {**sol, "address": "SecondSolToken"}]},
        "robinhood": {"new_creation": []},
    })
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        result = run_shadow_cycle(connection, client=client, limit=1, request_delay_seconds=0)
        summary = summarize_shadow_campaign(connection)
    finally:
        connection.close()
    assert result.persisted == 1
    assert summary["total_observations"] == 1


def test_one_chain_failure_does_not_prevent_the_other_chain_from_persisting(tmp_path):
    robinhood = _discovery_token("gmgn_v1_sol_discovery.json")
    robinhood.update({"chain": "robinhood", "address": "0x1111111111111111111111111111111111111111"})
    client = FailingSolDiscoveryClient({"robinhood": {"new_creation": [robinhood]}})
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        result = run_shadow_cycle(connection, client=client, request_delay_seconds=0)
        summary = summarize_shadow_campaign(connection)
    finally:
        connection.close()
    assert client.calls == ["sol", "robinhood"]
    assert result.errors == 1
    assert result.rate_limited
    assert rate_limit_wait_seconds(result.rate_limit_message or "") == 27
    assert summary["total_observations"] == 1
    assert summary["by_chain"]["robinhood"]


def test_runner_closes_shadow_storage_cleanly_after_keyboard_interrupt(tmp_path):
    sol = _discovery_token("gmgn_v1_sol_discovery.json")
    client = DiscoveryClient({
        "sol": {"new_creation": [sol]},
        "robinhood": {"new_creation": []},
    })

    def interrupt_after_first_cycle(_seconds):
        raise KeyboardInterrupt

    db_path = tmp_path / "shadow.sqlite"
    assert run_forever(
        db_path=db_path,
        log_file=tmp_path / "shadow.log",
        client=client,
        request_delay_seconds=0,
        sleep=interrupt_after_first_cycle,
    ) == 0
    connection = open_shadow_v1(db_path)
    try:
        assert summarize_shadow_campaign(connection)["total_observations"] == 1
    finally:
        connection.close()


def test_runner_honors_cooperative_stop_file_before_a_new_cycle(tmp_path):
    stop_file = tmp_path / "stop.signal"
    stop_file.write_text("stop\n", encoding="utf-8")
    assert run_forever(
        db_path=tmp_path / "shadow.sqlite",
        log_file=tmp_path / "shadow.log",
        stop_file=stop_file,
    ) == 0
